"""Isolated post-close preview of exact no-send; no real KIS or DB writes."""
from contextlib import ExitStack, redirect_stdout, redirect_stderr
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from unittest.mock import patch
import sys
import io
import logging
import os
import subprocess
import unittest
import sqlalchemy as sa

from scripts import kr_nano_historical_preview_close as preview
from trader.kr.historical_pretrade_sell_repair import archive_pretrade_proof

LOG=f"""INFO:[KR_SELL_BASELINE][READBACK_OK] key={preview.KEY} pre_qty=9 submitted_qty=9
INFO:[EXIT][SUBMIT] code=fixture({preview.CODE}) qty=9 order_type=market reason=FULL_EXIT
WARNING:[PB1][PRETRADE][SKIP] code=fixture({preview.CODE}) reason=price_unavailable stage=FULL_EXIT
INFO:[EXIT][ORDER_SKIP] code=fixture({preview.CODE}) reasons=['pretrade_blocked']
INFO:[EXIT_PASS][HOLDING_DONE] code=fixture({preview.CODE}) exit_ok=1 orderable_qty=9 submitted=0 primary_reason=none
INFO:[EXIT][PRE_SUBMIT][RETRY_KEY] code=fixture({preview.CODE}) old_key={preview.KEY} new_key={preview.KEY}:retry2 prior_status=CREATED
INFO:[SELL_SUBMIT_START] owner=KR_STANDARD code={preview.CODE} cycle=former-cycle order_id=retry client_key={preview.KEY}:retry2 from_tick_start_s=127
"""


class NanoPreview(unittest.TestCase):
    def setUp(self):
        self.engine=sa.create_engine("sqlite://");md=sa.MetaData()
        def fields(names):return [sa.Column(n,sa.String) for n in names.split()]
        self.o=sa.Table("orders",md,*fields("order_id client_order_key env strategy code side stage status position_cycle_id portfolio_epoch_id trading_epoch_id kis_odno broker_order_id submitted_at acked_at created_at updated_at"),
          sa.Column("qty",sa.Integer),sa.Column("request_json",sa.JSON(none_as_null=True)),sa.Column("response_json",sa.JSON(none_as_null=True)))
        self.f=sa.Table("fills",md,*fields("env code side order_id position_cycle_id portfolio_epoch_id trading_epoch_id kis_odno broker_fill_id trade_id"),
          sa.Column("qty",sa.Integer),sa.Column("price",sa.Float),sa.Column("fill_meta_json",sa.JSON),sa.Column("raw_json",sa.JSON))
        self.p=sa.Table("positions",md,*fields("env strategy code position_cycle_id portfolio_epoch_id trading_epoch_id status closed_reason"),sa.Column("qty",sa.Integer),sa.Column("position_meta",sa.JSON))
        self.c=sa.Table("claims",md,*fields("action_key env market"));self.t=sa.Table("attempts",md,*fields("action_key attempt_id client_order_key"))
        md.create_all(self.engine)
        self.schema=SimpleNamespace(orders=self.o,fills=self.f,positions=self.p,execution_claims=self.c,execution_attempts=self.t)
        common=dict(env="practice",strategy="pb1_pullback_close",code=preview.CODE,side="SELL",stage="FULL_EXIT",position_cycle_id="former-cycle",
                    portfolio_epoch_id="portfolio",trading_epoch_id="epoch",qty=9,
                    request_json=dict(strategy_owner="PB1",position_lifecycle_id="former-cycle",semantic_action="SELL:HARD_STOP:FULL_EXIT"))
        self.old=common|dict(order_id="old",client_order_key=preview.KEY,status="EXPIRED",created_at="2026-12-08T00:03:14+00:00")
        retry=common|dict(order_id="retry",client_order_key=preview.KEY+":retry2",status="FILLED",created_at="2026-12-08T00:08:43+00:00",
            submitted_at="2026-12-08T00:08:48+00:00",acked_at="2026-12-08T00:08:51+00:00",kis_odno="0000000045",broker_order_id="0000000045",
            response_json=dict(confirmed_fill_qty=9,confirmed_fill_notional="633600",confirmed_fill_price="70400"))
        buy_key=f"KR_KIS_CUM:{sha256(b'fixture-account').hexdigest()}:20261209:0000000056:{preview.CODE}:BUY"
        new=common|dict(order_id="buy",client_order_key="new-buy",status="FILLED",side="BUY",qty=34,stage="PB1-ENTRY",position_cycle_id="new-cycle",
            created_at="2026-12-09T02:57:01+00:00",acked_at="2026-12-09T02:57:09+00:00",kis_odno="0000000056",broker_order_id="0000000056",
            request_json={"strategy_owner":"PB1"},response_json={"confirmed_fill_qty":34,"confirmed_fill_notional":"2386700",
               "confirmed_fill_price":float(2386700/34),"applied_broker_fill_ids":[buy_key],"broker_cumulative_evidence_type":"KIS_ORDER_CUMULATIVE_EXECUTION"})
        with self.engine.begin() as db:
            for row in (self.old,retry,new):db.execute(self.o.insert(),row)
            db.execute(self.f.insert(),dict(env="practice",code=preview.CODE,side="SELL",order_id="retry",position_cycle_id="former-cycle",
                portfolio_epoch_id="portfolio",trading_epoch_id="epoch",kis_odno="0000000045",qty=9,price=70400,
                fill_meta_json={"evidence_kind":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
            db.execute(self.f.insert(),dict(env="practice",code=preview.CODE,side="BUY",order_id="buy",position_cycle_id="new-cycle",
                portfolio_epoch_id="portfolio",trading_epoch_id="epoch",kis_odno="0000000056",qty=34,price=70197.1,
                fill_meta_json={"evidence_kind":"KIS_ORDER_CUMULATIVE_EXECUTION","fill_source":"daily_ccld_order_cumulative"},
                broker_fill_id=buy_key,trade_id=buy_key,raw_json={"kis_response":{"ord_dt":"20261209","odno":"0000000056","pdno":preview.CODE,
                    "sll_buy_dvsn_cd":"02","tot_ccld_qty":"34","tot_ccld_amt":"2386700","avg_prvs":"70197.05"}}))
            db.execute(self.p.insert(),dict(env="practice",strategy="pb1_pullback_close",code=preview.CODE,position_cycle_id="former-cycle",
                portfolio_epoch_id="portfolio",trading_epoch_id="epoch",status="CLOSED",closed_reason="FULL_SELL",qty=0,
                position_meta={"sell_execution_reconcile":{"retry":dict(confirmed_cumulative_qty=9,qty_accounted=9,pnl_accounted_qty=9,
                   fill_price="70400",pnl_accounted_notional="633600",realized_pnl_status="CONFIRMED")}}))
            db.execute(self.p.insert(),dict(env="practice",strategy="pb1_pullback_close",code=preview.CODE,position_cycle_id="new-cycle",
                portfolio_epoch_id="portfolio",trading_epoch_id="epoch",status="OPEN",qty=34))
        self.book=dict(rt_cd="0",_sep29_complete=True,_sep29_pages=1,output1=[dict(pdno=preview.CODE,ord_dt="20261208",sll_buy_dvsn_cd="01",odno="0000000045",
             ord_qty="9",tot_ccld_qty="9",tot_ccld_amt="633600",rmn_qty="0",rjct_qty="0",cncl_cfrm_qty="0",cncl_yn="N")])
        self.calls=[];self.tmp=TemporaryDirectory();self.root=Path(self.tmp.name)
        self.log=self.root/preview.MEMBER.removeprefix("./");self.log.parent.mkdir(parents=True);self.log.write_text(LOG)
        self.now=datetime(2026,12,30,16,tzinfo=preview.KST)
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        def module(name,**attrs):
            m=ModuleType(name)
            for k,v in attrs.items():setattr(m,k,v)
            return m
        def get_book(kis,day):
            self.calls.append(day);return self.book
        # Isolate original core's native/DB boundary; actual core, SELECT,
        # local proof, exact broker book predicates remain unmodified.
        self.stack.enter_context(patch.dict(sys.modules,{
            "trader.db.schema":module("trader.db.schema",schema_for_engine=lambda e:self.schema),
            "trader.account_state":module("trader.account_state",get_account_key=lambda **k:"fixture-account"),
            "trader.db.trading_epoch":module("trader.db.trading_epoch",active_trading_epoch_id=lambda *a,**k:"epoch"),
            "trader.kr.runtime_integrity_20260929":module("trader.kr.runtime_integrity_20260929",_daily_ccld_all_pages_for_date=get_book),
        }))
        self.stack.enter_context(patch.object(preview,"SKIP_SHA",archive_pretrade_proof(self.old,LOG)["positive_skip_sha256"]))
    def tearDown(self):self.engine.dispose();self.tmp.cleanup()
    def provider(self,root,old):
        return preview._private_source_archive(root,old,mail_archive=self.root/"missing.tar.gz")
    def run_preview(self,**kwargs):
        return preview.run_preview(**(dict(engine=self.engine,kis=SimpleNamespace(env="practice"),root=self.root,now=self.now,source_provider=self.provider)|kwargs))
    def records(self):
        with self.engine.connect() as db:return [db.execute(sa.select(t)).mappings().all() for t in (self.o,self.f,self.p,self.c,self.t)]
    def test_real_preview_exact_core_and_source_no_db_change(self):
        before=self.records();result=self.run_preview()
        self.assertEqual("PREVIEW_READY_NO_DB_CHANGE",result["state"])
        self.assertRegex(result["preview_sha256"],r"^[0-9a-f]{64}$")
        self.assertFalse(result["database_modified"]);self.assertFalse(result["actual_order_sent"])
        self.assertEqual([preview.DAY],self.calls);self.assertEqual(before,self.records())
    def test_close_child_finishing_before_market_close_can_preview_only(self):
        before=self.records()
        result=self.run_preview(now=self.now.replace(hour=15,minute=20))
        self.assertEqual("PREVIEW_READY_NO_DB_CHANGE",result["state"])
        self.assertFalse(result["database_modified"]);self.assertEqual(before,self.records())

    def test_incomplete_or_additional_broker_rows_never_preview(self):
        before=self.records()
        self.book["_sep29_complete"]=False
        with self.assertRaisesRegex(ValueError,"ORIGINAL_KIS_BOOK_INCOMPLETE"):self.run_preview()
        self.book["_sep29_complete"]=True
        self.book["output1"].append(dict(self.book["output1"][0],odno="0000000046"))
        with self.assertRaisesRegex(ValueError,"ORIGINAL_KIS_ADDITIONAL_OR_MISSING_SELL"):self.run_preview()
        self.assertEqual(before,self.records())
    def test_original_evidence_conflict_prevents_broker_get(self):
        self.log.write_text(LOG.replace("submitted=0","submitted=1"))
        with self.assertRaisesRegex(ValueError,"ORIGINAL_NO_SEND_COMPLETION_MISSING"):self.run_preview()
        self.assertEqual([],self.calls)
    def test_wrong_mode_preclose_duplicate_case_prevent_broker_get(self):
        with self.assertRaisesRegex(ValueError,"PRACTICE_ONLY"):self.run_preview(kis=SimpleNamespace(env="real"))
        with self.assertRaisesRegex(ValueError,"CLOSE_MAINTENANCE_WINDOW_REQUIRED"):self.run_preview(now=self.now.replace(hour=10))
        with self.engine.begin() as db:db.execute(self.o.insert(),self.old|{"order_id":"duplicate"})
        with self.assertRaisesRegex(ValueError,"EXACT_CASE_NOT_UNIQUE"):self.run_preview()
        self.assertEqual([],self.calls)
    def test_symlink_rejected(self):
        target=self.root/"outside";target.write_text(LOG);self.log.unlink();self.log.symlink_to(target)
        with self.assertRaises(OSError):self.run_preview()
        self.assertEqual([],self.calls)
    def test_mail_archive_wrong_hash_rejected(self):
        fake=self.root/"invalid.tar.gz";fake.write_bytes(b"bad archive")
        with self.assertRaisesRegex(ValueError,"ORIGINAL_ARCHIVE_HASH_MISMATCH"):
            with preview._private_source_archive(self.root,self.old,mail_archive=fake):pass
        self.assertEqual([],self.calls)
    def test_close_hook_preserves_original_exit_status_and_excludes_killed_or_real(self):
        wrapper=Path("scripts/wsl/run-kr-close.sh").read_text()
        start=wrapper.index("  # One exact incident preview")
        end=wrapper.index("  # One bounded read-only contract audit",start)
        hook=wrapper[start:end]
        for rc,env,expected in ((0,"practice",True),(7,"practice",True),(124,"practice",False),
                                (137,"practice",False),(0,"real",False)):
            script=f"set -euo pipefail\nrc={rc}\nKIS_ENV={env}\nSTRATEGY_ENV={env}\ntimeout() {{ echo 'FAKE_PREVIEW_CALL'; return 2; }}\n"+hook+"\necho ORIGINAL_RC=$rc"
            done=subprocess.run(["bash","-c",script],capture_output=True,text=True,check=True)
            self.assertEqual(expected,"FAKE_PREVIEW_CALL" in done.stdout)
            self.assertIn(f"ORIGINAL_RC={rc}",done.stdout)

    def test_hosted_postgres_readonly_transaction_option(self):
        url=os.getenv("PBCORE_TEST_POSTGRES_URL")
        if not url:return  # local unit tests; hosted parity CI supplies real loopback PG
        parsed=sa.engine.make_url(url)
        self.assertIn(parsed.host,("127.0.0.1","localhost"))
        self.assertEqual("kr_ci",parsed.database)
        engine=sa.create_engine(url)
        try:
            with engine.execution_options(postgresql_readonly=True).connect() as db:
                self.assertEqual("on",db.execute(sa.text("SHOW transaction_read_only")).scalar_one())
        finally:engine.dispose()

    def test_mailed_child_outputs_only_sanitized_whitelist(self):
        out=io.StringIO();err=io.StringIO()
        def dependency():
            print("PRIVATE_RAW_ACCOUNT_TEST")
            print("PRIVATE_RAW_URL_TEST",file=sys.stderr)
            logging.getLogger("fixture").critical("PRIVATE_RAW_LOG_TEST")
            return preview._result("BLOCKED_NO_UNPROVEN_RELEASE",reason="SOURCE_UNAVAILABLE"),2
        with patch.object(preview,"_run_worker",side_effect=dependency),redirect_stdout(out),redirect_stderr(err):
            self.assertEqual(2,preview.main())
        self.assertNotIn("PRIVATE_RAW",out.getvalue()+err.getvalue())
        self.assertEqual(1,len(out.getvalue().splitlines()))
        self.assertIn("BLOCKED_NO_UNPROVEN_RELEASE",out.getvalue())

    def test_partial_exchange_or_fail_open_environment_rejected(self):
        for key,value in (("KIS_CCLD_EXCG_ID_DVSN_CD","KRX"),("KIS_CCLD_FAIL_OPEN","1")):
            with patch.dict(os.environ,{**preview.REQUIRED,key:value},clear=True):
                res,rc=preview._run_worker()
                self.assertEqual(2,rc)
                self.assertEqual("PRACTICE_CLOSE_NO_TRADE_CONTRACT_REQUIRED",res["reason"])
        self.assertEqual([],self.calls)

    def test_unknown_uppercase_and_numeric_worker_exception_never_mailed(self):
        fake_settings=ModuleType("settings")
        fake_settings.API_BASE_URL="https://openapivts.koreainvestment.com:29443"
        fake_settings.KIS_ENV="practice"
        fake_db=ModuleType("trader.db.engine")
        fake_kis=ModuleType("trader.kis_wrapper")
        fake_kis.KisAPI=lambda **kwargs:None
        for message,expected in (("PRIVATE_RAW_TOKEN","SOURCE_UNAVAILABLE"),
                                 ("1234567890","SOURCE_UNAVAILABLE"),
                                 ("ORIGINAL_KIS_BOOK_INCOMPLETE","ORIGINAL_KIS_BOOK_INCOMPLETE"),
                                 ("CLOSE_MAINTENANCE_WINDOW_REQUIRED","CLOSE_MAINTENANCE_WINDOW_REQUIRED")):
            fake_db.get_engine=lambda:(_ for _ in ()).throw(ValueError(message))
            with patch.dict(os.environ,preview.REQUIRED,clear=True),patch.dict(sys.modules,{
                "settings":fake_settings,"trader.db.engine":fake_db,"trader.kis_wrapper":fake_kis}):
                result,rc=preview._run_worker()
            self.assertEqual(2,rc)
            self.assertEqual(expected,result["reason"])

    def test_caller_cannot_pass_approval_digest(self):
        with self.assertRaises(TypeError):self.run_preview(approved_preview_sha256="a"*64)
        self.assertEqual([],self.calls)

if __name__=="__main__":unittest.main()
