"""Exact historical HMM candidate only; no broker/order or operating DB access."""
from contextlib import ExitStack,redirect_stdout,redirect_stderr
from datetime import date,datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType,SimpleNamespace
from typing import Any
from unittest.mock import patch
import ast
import io
import json
import logging
import os
import subprocess
import sys
import unittest

import sqlalchemy as sa

from scripts import kr_hmm_historical_preview_close as h

ACCOUNT="fixture-practice"
ORDER="fixture-original"
RAW=f"""[SELL_SUBMIT_START] owner=KR_STANDARD code={h.CODE} cycle=cycle run_id=r order_id={ORDER} client_key={h.KEY} duration=1
[ORDER_SENT] LIVE=True code={h.CODE} side=SELL qty=53 price=0 ord_dvsn=01
[NO_BLIND_RETRY] configured_attempts=5 effective_attempts=1 endpoint=order-cash
[NATIVE_HTTP_START] side=SELL code={h.CODE} tick_elapsed_s=1
[KR_KIS_HTTP][ATTEMPT] rid=abc method=POST endpoint=order-cash category=order
[KR_KIS_HTTP][NETWORK_ERROR] rid=abc endpoint=order-cash type=ConnectionError
[ORDER_SUBMIT_UNRESOLVED] code={h.CODE} side=SELL action=NO_RESUBMIT err=Read timed out
[SELL_SUBMIT_RETURN] owner=KR_STANDARD code={h.CODE} run_id=r order_id={ORDER} elapsed_s=9.978 ack_observed=0 exception_type=KisTemporaryError
[PB1][EXIT][UNRESOLVED_ACK] code=HMM({h.CODE}) key={h.KEY} action=KEEP_TP_PENDING_BLOCK_RESUBMIT
""".encode()


def pager_module():
    # Execute the exact product pagination functions, with fake native GET
    # only. Avoid importing unrelated production DB/API initialization.
    path=Path("trader/kr/runtime_integrity_20260929.py")
    names={"_daily_payload_base_authoritative","_daily_rows","_pagination_state","_daily_ccld_all_pages_for_date"}
    parsed=ast.parse(path.read_text())
    body=[n for n in parsed.body if isinstance(n,ast.FunctionDef) and n.name in names
          or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="_VALID_TR_CONT" for t in n.targets)]
    assert len(body)==5
    m=ModuleType("trader.kr.runtime_integrity_20260929");m.__dict__.update(Any=Any,date=date)
    exec(compile(ast.Module(body=body,type_ignores=[]),str(path),"exec"),m.__dict__)
    return m


class FakeKis:
    env="practice"
    def __init__(self,row):
        self.row=row;self.calls=[]
    def inquire_daily_ccld(self,*,start_date,end_date,ctx_area_fk100,ctx_area_nk100):
        self.calls.append((start_date,end_date,ctx_area_fk100,ctx_area_nk100))
        if len(self.calls)==1:
            return dict(rt_cd="0",output1=[],ctx_area_fk100="cursor",_response_meta={"tr_cont":"F"})
        if len(self.calls)==2:
            return dict(rt_cd="0",output1=self.row,_response_meta={"tr_cont":"D"})
        raise AssertionError("unexpected GET")


class HMMPreview(unittest.TestCase):
    def setUp(self):
        self.engine=sa.create_engine("sqlite://");md=sa.MetaData()
        def fields(names):return [sa.Column(n,sa.String) for n in names.split()]
        self.o=sa.Table("orders",md,*fields("order_id client_order_key env strategy code side stage status ord_type position_cycle_id portfolio_epoch_id trading_epoch_id kis_odno broker_order_id submitted_at acked_at created_at"),sa.Column("qty",sa.Integer),sa.Column("request_json",sa.JSON),sa.Column("response_json",sa.JSON))
        self.f=sa.Table("fills",md,*fields("env code side order_id position_cycle_id portfolio_epoch_id trading_epoch_id kis_odno"),sa.Column("qty",sa.Integer),sa.Column("fill_meta_json",sa.JSON))
        self.p=sa.Table("positions",md,*fields("env strategy code position_cycle_id portfolio_epoch_id trading_epoch_id status"),sa.Column("qty",sa.Integer))
        self.a=sa.Table("claims",md,*fields("action_key env market account_id trading_epoch_id strategy_owner lifecycle_id action trade_date action_state active_attempt_id"),sa.Column("target_qty",sa.Integer),sa.Column("claim_conflicts",sa.Integer),sa.Column("cumulative_filled_qty",sa.Integer),sa.Column("remaining_target_qty",sa.Integer))
        self.t=sa.Table("attempts",md,*fields("action_key attempt_id client_order_key attempt_state"),sa.Column("requested_qty",sa.Integer),sa.Column("cumulative_filled_qty",sa.Integer),sa.Column("authoritative",sa.Boolean))
        md.create_all(self.engine)
        self.schema=SimpleNamespace(orders=self.o,fills=self.f,positions=self.p,execution_claims=self.a,execution_attempts=self.t)
        common=dict(env="practice",strategy="pb1_pullback_close",code=h.CODE,position_cycle_id="cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch")
        self.old=common|dict(order_id=ORDER,client_order_key=h.KEY,side="SELL",stage=h.STAGE,status="UNRESOLVED_ACK",ord_type="MARKET",qty=53,
            created_at="2026-12-15T00:33:07.989+00:00",submitted_at="2026-12-15T00:33:21.235+00:00",
            request_json=dict(strategy_owner="PB1",semantic_action=h.ACTION,position_lifecycle_id="cycle",pre_order_holding_qty=107,
                pre_order_orderable_qty=107,requested_qty=53,submitted_qty=53,order_intent_ts="2026-12-15T00:33:07.49+00:00"),
            response_json=dict(broker_submit=True,reconcile_required=True,msg_cd="BROKER_SUBMIT_OUTCOME_UNKNOWN",msg1="Read timed out"))
        with self.engine.begin() as db:
            db.execute(self.o.insert(),self.old)
            db.execute(self.f.insert(),dict(env="practice",code=h.CODE,side="BUY",order_id="native-buy",position_cycle_id="cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",kis_odno="0000000001",qty=107,fill_meta_json={"evidence_kind":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
            db.execute(self.p.insert(),common|dict(status="OPEN",qty=54))
            db.execute(self.a.insert(),dict(action_key="key",env="practice",market="KR",account_id=sha256(ACCOUNT.encode()).hexdigest(),
                trading_epoch_id="epoch",strategy_owner="PB1",lifecycle_id="cycle",action=h.ACTION,trade_date=h.DAY.isoformat(),action_state="UNCERTAIN",active_attempt_id="attempt",target_qty=53,claim_conflicts=0))
            db.execute(self.t.insert(),dict(action_key="key",attempt_id="attempt",client_order_key=h.KEY,attempt_state="UNRESOLVED",requested_qty=53,authoritative=False))
        self.row=dict(pdno=h.CODE,ord_dt="20261215",ord_tmd="093310",sll_buy_dvsn_cd="01",ord_dvsn_cd="01",odno="0000000042",
            ord_qty="53",tot_ccld_qty="53",tot_ccld_amt="1189850",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0",cncl_yn="N")
        self.now=datetime(2026,12,30,15,20,tzinfo=h.KST)
        def module(name,**attrs):
            m=ModuleType(name);m.__dict__.update(attrs);return m
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.dict(sys.modules,{
            "trader.db.schema":module("trader.db.schema",schema_for_engine=lambda e:self.schema),
            "trader.account_state":module("trader.account_state",get_account_key=lambda **kw:ACCOUNT),
            "trader.db.trading_epoch":module("trader.db.trading_epoch",active_trading_epoch_id=lambda *a,**kw:"epoch"),
            "trader.kr.runtime_integrity_20260929":pager_module(),
        }))
        self.stack.enter_context(patch.object(h,"LOG_SHA",sha256(RAW).hexdigest()))
    def tearDown(self):self.engine.dispose()
    def run_preview(self,kis,**changes):
        return h.run_preview(**(dict(engine=self.engine,kis=kis,root=Path("."),now=self.now,source_reader=lambda root:RAW)|changes))
    def records(self):
        with self.engine.connect() as c:return [c.execute(sa.select(t)).mappings().all() for t in (self.o,self.f,self.p,self.a,self.t)]
    def test_actual_two_pages_single_full_candidate_no_identity_or_write(self):
        before=self.records();kis=FakeKis([self.row]);r=self.run_preview(kis)
        self.assertEqual("UNLINKED_NATIVE_FULL_FILL_CANDIDATE_ONLY",r["state"])
        self.assertEqual((2,1,53,1189850),(r["pages"],r["same_symbol_sell_count"],r["native_filled_qty"],r["native_notional_krw"]))
        self.assertEqual([("20261215","20261215","",""),("20261215","20261215","cursor","")],kis.calls)
        self.assertFalse(r["identity_link_proven"]);self.assertFalse(r["recovery_authorized"]);self.assertFalse(r["resend_authorized"])
        self.assertFalse(r["database_modified"]);self.assertFalse(r["actual_order_sent"])
        self.assertNotIn("preview_sha256",r);self.assertNotIn("0000000042",json.dumps(r));self.assertNotIn(ACCOUNT,json.dumps(r))
        self.assertEqual(r,self.run_preview(FakeKis([self.row])))
        self.assertNotEqual(r["candidate_evidence_sha256"],self.run_preview(FakeKis([self.row|{"odno":"0000000043"}]))["candidate_evidence_sha256"])
        self.assertEqual(before,self.records())
    def test_no_row_multiple_partial_correction_and_time_scope_remain_blocked(self):
        cases=[([], "NO_NATIVE_SELL_ROW_IDENTITY_UNKNOWN"),
            ([self.row,self.row|{"odno":"0000000043"}],"MULTIPLE_NATIVE_SELL_ROWS_AMBIGUOUS"),
            ([self.row|{"tot_ccld_qty":"20","rmn_qty":"33"}],"NATIVE_PARTIAL_OR_NONFULL_TERMINAL_UNPROVEN"),
            ([self.row|{"orgn_odno":"0000000041"}],"CORRECTION_CHAIN_UNPROVEN"),
            ([self.row|{"ord_tmd":"093322"}],"NATIVE_SELL_SCOPE_TIME_TYPE_MISMATCH"),
            ([self.row|{"ord_dvsn_cd":"00"}],"NATIVE_SELL_SCOPE_TIME_TYPE_MISMATCH"),
            ([self.row|{"ord_qty":"54"}],"NATIVE_SELL_SCOPE_TIME_TYPE_MISMATCH")]
        for rows,state in cases:
            with self.subTest(state=state,rows=len(rows)):
                r=self.run_preview(FakeKis(rows));self.assertEqual(state,r["state"])
                self.assertFalse(r["recovery_authorized"]);self.assertNotIn("candidate_evidence_sha256",r)
    def test_missing_page_and_wrong_scope_no_candidate(self):
        kis=FakeKis([self.row])
        with patch.object(kis,"inquire_daily_ccld",side_effect=[dict(rt_cd="0",output1=[],ctx_area_fk100="cursor",_response_meta={"tr_cont":"F"}),dict(rt_cd="-1")]):
            with self.assertRaisesRegex(ValueError,"ORIGINAL_HMM_BOOK_INCOMPLETE"):self.run_preview(kis)
        kis=FakeKis([self.row])
        with self.engine.begin() as c:c.execute(self.t.update().values(authoritative=True))
        with self.assertRaisesRegex(ValueError,"EXACT_HMM_ATTEMPT_UNPROVEN"):self.run_preview(kis)
        self.assertEqual([],kis.calls)
    def test_original_log_conflict_or_actual_ack_fence_never_queries(self):
        kis=FakeKis([self.row])
        altered=RAW.replace(b"ack_observed=0",b"ack_observed=1")
        with patch.object(h,"LOG_SHA",sha256(altered).hexdigest()):
            with self.assertRaisesRegex(ValueError,"ORIGINAL_HMM_SUBMIT_TRACE_UNPROVEN"):
                self.run_preview(kis,source_reader=lambda root:altered)
        with self.engine.begin() as c:c.execute(self.o.update().values(kis_odno="0000000042"))
        with self.assertRaisesRegex(ValueError,"EXACT_HMM_ORDER_UNPROVEN"):self.run_preview(kis)
        self.assertEqual([],kis.calls)
    def test_post_close_practice_and_no_approval_parameter(self):
        kis=FakeKis([self.row])
        with self.assertRaisesRegex(ValueError,"CLOSE_MAINTENANCE_WINDOW_REQUIRED"):self.run_preview(kis,now=self.now.replace(hour=10))
        kis.env="real"
        with self.assertRaisesRegex(ValueError,"PRACTICE_ONLY"):self.run_preview(kis)
        with self.assertRaises(TypeError):self.run_preview(kis,approved_preview_sha256="a"*64)
        self.assertEqual([],kis.calls)
    def test_main_quiet_report_only(self):
        out,err=io.StringIO(),io.StringIO()
        def worker():
            print("PRIVATE_SECRET");print("PRIVATE_ACCOUNT",file=sys.stderr);logging.critical("PRIVATE_ID")
            return h._result("BLOCKED_NO_UNPROVEN_RELEASE"),2
        with patch.object(h,"_worker",side_effect=worker),redirect_stdout(out),redirect_stderr(err):
            self.assertEqual(2,h.main())
        self.assertNotIn("PRIVATE_",out.getvalue()+err.getvalue());self.assertEqual(1,len(out.getvalue().splitlines()))
    def test_hook_preserves_exit_code_and_disables_orders(self):
        wrapper=Path("scripts/wsl/run-kr-close.sh").read_text()
        start=wrapper.index("  # HMM possible-submit evidence only")
        end=wrapper.index("  # One bounded read-only contract audit",start);hook=wrapper[start:end]
        for rc,env,expected in ((0,"practice",True),(124,"practice",False),(137,"practice",False),(0,"real",False)):
            script=f"set -euo pipefail\nrc={rc}\nKIS_ENV={env}\nSTRATEGY_ENV={env}\ntimeout() {{ echo \"FAKE $*\"; return 2; }}\n"+hook+"\necho ORIGINAL_RC=$rc"
            result=subprocess.run(["bash","-c",script],capture_output=True,text=True,check=True).stdout
            self.assertEqual(expected,"FAKE" in result);self.assertIn(f"ORIGINAL_RC={rc}",result)
            if expected:
                for k,v in h.REQUIRED.items():self.assertIn(f"{k}={v}",result)
if __name__=="__main__":unittest.main()
