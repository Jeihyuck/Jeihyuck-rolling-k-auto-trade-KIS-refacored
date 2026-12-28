"""12/08 EXPIRED 9-share no-send -> distinct 34-share re-entry regression.

All DB changes are isolated SQLite fixtures; no actual KIS or operational DB.
"""
import io
import tarfile
import tempfile
from pathlib import Path
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch
import unittest
import sqlalchemy as sa
from trader.kr.historical_pretrade_sell_repair import (
    archive_pretrade_proof, _broker_proof, durable_no_send_proof_matches,
    recover_historical_pretrade_sell,
)
from trader.kr.us_profit_execution_router import has_unresolved_kr_sell_orders
from scripts.kr_close_settlement_audit import audit_sell_settlement

DAY="2026-12-08"
CODE="005930"
KEY=f"practice:pb1_pullback_close:{DAY}:{CODE}:EXIT:SELL:exit:close:1"
RETRY=KEY+":retry2"
MEMBER=f"./runtime/logs/kr/{DAY}/am/am-20261207T235516-435-25865.log"
LOG=f"""INFO:[KR_SELL_BASELINE][READBACK_OK] key={KEY} pre_qty=9 submitted_qty=9
INFO:[EXIT][SUBMIT] code=fixture({CODE}) qty=9 order_type=market reason=FULL_EXIT
WARNING:[PB1][PRETRADE][SKIP] code=fixture({CODE}) reason=price_unavailable stage=FULL_EXIT
INFO:[EXIT][ORDER_SKIP] code=fixture({CODE}) reasons=['pretrade_blocked']
INFO:[EXIT_PASS][HOLDING_DONE] code=fixture({CODE}) exit_ok=1 orderable_qty=9 submitted=0 primary_reason=none
INFO:[EXIT][PRE_SUBMIT][RETRY_KEY] code=fixture({CODE}) old_key={KEY} new_key={RETRY} prior_status=CREATED
INFO:[SELL_SUBMIT_START] owner=KR_STANDARD code={CODE} cycle=former-cycle order_id=retry client_key={RETRY} from_tick_start_s=127
"""


class HistoricalPretradeRepair(unittest.TestCase):
    def setUp(self):
        self.engine=sa.create_engine("sqlite://");md=sa.MetaData()
        def fields(names):return [sa.Column(n,sa.String) for n in names.split()]
        self.o=sa.Table("orders",md, *fields("order_id client_order_key env strategy code side stage status position_cycle_id portfolio_epoch_id trading_epoch_id kis_odno broker_order_id submitted_at acked_at created_at updated_at"),
            sa.Column("qty",sa.Integer),sa.Column("request_json",sa.JSON),sa.Column("response_json",sa.JSON))
        self.f=sa.Table("fills",md,*fields("env code side order_id position_cycle_id portfolio_epoch_id trading_epoch_id kis_odno"),
            sa.Column("qty",sa.Integer),sa.Column("price",sa.Numeric),sa.Column("fill_meta_json",sa.JSON))
        self.p=sa.Table("positions",md,*fields("env strategy code position_cycle_id portfolio_epoch_id trading_epoch_id status closed_reason"),
            sa.Column("qty",sa.Integer),sa.Column("position_meta",sa.JSON))
        self.c=sa.Table("execution_claims",md,*fields("action_key env market"))
        self.t=sa.Table("execution_attempts",md,*fields("action_key attempt_id client_order_key"))
        md.create_all(self.engine);self.schema=SimpleNamespace(orders=self.o,fills=self.f,positions=self.p,execution_claims=self.c,execution_attempts=self.t)
        common=dict(env="practice",strategy="pb1_pullback_close",code=CODE,side="SELL",stage="FULL_EXIT",
                    position_cycle_id="former-cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",qty=9,
                    request_json=dict(strategy_owner="PB1",position_lifecycle_id="former-cycle",semantic_action="SELL:HARD_STOP:FULL_EXIT"))
        self.old=common|dict(order_id="old",client_order_key=KEY,status="EXPIRED",created_at="2026-12-08T00:03:14+00:00")
        self.retry=common|dict(order_id="retry",client_order_key=RETRY,status="FILLED",created_at="2026-12-08T00:08:43+00:00",
            submitted_at="2026-12-08T00:08:48+00:00",acked_at="2026-12-08T00:08:51+00:00",kis_odno="0000000045",broker_order_id="0000000045",
            response_json=dict(confirmed_fill_qty=9,confirmed_fill_notional="633600",confirmed_fill_price="70400"))
        new=common|dict(order_id="buy",client_order_key="new-buy",status="FILLED",side="BUY",qty=34,stage="PB1-ENTRY",
            position_cycle_id="new-cycle",created_at="2026-12-09T02:57:01+00:00",acked_at="2026-12-09T02:57:09+00:00",
            kis_odno="0000000056",request_json={"strategy_owner":"PB1"})
        with self.engine.begin() as db:
            for row in (self.old,self.retry,new):db.execute(self.o.insert(),row)
            db.execute(self.f.insert(),dict(env="practice",code=CODE,side="SELL",order_id="retry",
                position_cycle_id="former-cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",
                kis_odno="0000000045",qty=9,price=70400,fill_meta_json={"evidence_kind":"KIS_ORDER_CUMULATIVE_EXECUTION"}))
            db.execute(self.p.insert(),dict(env="practice",strategy="pb1_pullback_close",code=CODE,
                position_cycle_id="former-cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",status="CLOSED",
                closed_reason="FULL_SELL",qty=0,position_meta={"sell_execution_reconcile":{"retry":dict(
                    confirmed_cumulative_qty=9,qty_accounted=9,pnl_accounted_qty=9,realized_pnl_status="CONFIRMED")}}))
            db.execute(self.p.insert(),dict(env="practice",strategy="pb1_pullback_close",code=CODE,
                position_cycle_id="new-cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",status="OPEN",qty=34))
        self.book=dict(rt_cd="0",_sep29_complete=True,_sep29_pages=1,output1=[dict(pdno=CODE,ord_dt="20261208",
            sll_buy_dvsn_cd="01",odno="0000000045",ord_qty="9",tot_ccld_qty="9",tot_ccld_amt="633600",
            rmn_qty="0",rjct_qty="0",cncl_cfrm_qty="0",cncl_yn="N")])
        self.tmp=tempfile.TemporaryDirectory();self.archive=Path(self.tmp.name)/"log.tar.gz"
        raw=LOG.encode()
        with tarfile.open(self.archive,"w:gz") as t:
            m=tarfile.TarInfo(MEMBER);m.size=len(raw);t.addfile(m,io.BytesIO(raw))
        self.now=datetime(2026,12,28,7,tzinfo=timezone.utc)
        for target,result in (
            ("trader.db.schema.schema_for_engine",self.schema),
            ("trader.account_state.get_account_key","fixture-account"),
            ("trader.db.trading_epoch.active_trading_epoch_id","epoch"),
            ("trader.kr.runtime_integrity_20260929._daily_ccld_all_pages_for_date",self.book),
        ):
            q=patch(target,return_value=result);q.start();self.addCleanup(q.stop)
    def tearDown(self):
        self.engine.dispose();self.tmp.cleanup()
    def run_repair(self,**changes):
        return recover_historical_pretrade_sell(**(dict(engine=self.engine,kis=SimpleNamespace(env="practice"),
            order_id="old",archive_path=self.archive,member=MEMBER,now=self.now)|changes))
    def blocked(self):
        return has_unresolved_kr_sell_orders(engine=self.engine,env="practice",code=CODE,trading_epoch_id="epoch")
    def row(self):
        with self.engine.connect() as db:return dict(db.execute(sa.select(self.o).where(self.o.c.order_id=="old")).mappings().one())
    def test_old_expired_is_not_ignored_until_reviewed_repair_and_readback(self):
        self.assertTrue(self.blocked())
        before=self.row();preview=self.run_repair()
        self.assertEqual("PREVIEW_READY_NO_DB_CHANGE",preview["state"]);self.assertEqual(before,self.row())
        with self.assertRaisesRegex(ValueError,"APPROVED_PREVIEW_CHANGED"):
            self.run_repair(approved_preview_sha256="a"*64)
        self.assertEqual(before,self.row())
        result=self.run_repair(approved_preview_sha256=preview["preview_sha256"])
        self.assertEqual("EXACT_HISTORICAL_NO_SEND_REPAIRED",result["state"])
        repaired=self.row();self.assertTrue(durable_no_send_proof_matches(repaired));self.assertFalse(self.blocked())
        with self.engine.connect() as db:
            self.assertEqual([0,34],sorted(db.execute(sa.select(self.p.c.qty)).scalars()))
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.f)).scalar_one())
        audited=audit_sell_settlement(orders=[repaired|{"historical_no_send_claim_exists":False}],fills=[],positions=[])
        self.assertEqual(1,audited["reviewed_historical_no_send_excluded"])
        self.assertEqual(0,audited["gap_count"])
        with self.engine.begin() as db:
            db.execute(self.f.insert().values(order_id="old",side="SELL",qty=1))
        self.assertTrue(self.blocked())
    def test_positive_archive_proof_only(self):
        self.assertEqual("retry",archive_pretrade_proof(self.old,LOG)["retry_order_id"])
        for bad in (LOG.replace("submitted=0","submitted=1"),LOG.replace("pretrade_blocked","other"),
                    LOG.replace("prior_status=CREATED","prior_status=ACKED"),
                    LOG+f"INFO:[SELL_SUBMIT_START] client_key={KEY}\n"):
            with self.assertRaises(ValueError):archive_pretrade_proof(self.old,bad)
        for row in (self.old|{"status":"UNRESOLVED_ACK"},self.old|{"submitted_at":"anything"},self.old|{"kis_odno":"broker"}):
            with self.assertRaises(ValueError):archive_pretrade_proof(row,LOG)
    def test_book_missing_or_second_sell_never_repaired(self):
        self.assertEqual(64,len(_broker_proof(self.book,self.old,self.retry)))
        for book in (self.book|{"_sep29_complete":False},
            self.book|{"output1":self.book["output1"]+[self.book["output1"][0]|{"odno":"0000000046"}]},
            self.book|{"output1":[self.book["output1"][0]|{"tot_ccld_qty":"8"}]}):
            with patch("trader.kr.runtime_integrity_20260929._daily_ccld_all_pages_for_date",return_value=book):
                with self.assertRaises(ValueError):self.run_repair()
            self.assertTrue(self.blocked());self.assertEqual("EXPIRED",self.row()["status"])
    def test_original_claim_or_changed_current_cycle_remains_blocked(self):
        with self.engine.begin() as db:
            db.execute(self.c.insert().values(action_key="oldaction",env="practice",market="KR"))
            db.execute(self.t.insert().values(action_key="oldaction",attempt_id="oldattempt",client_order_key=KEY))
        with self.assertRaisesRegex(ValueError,"ORIGINAL_EXECUTION_CLAIM_CONTRADICTION"):self.run_repair()
        self.assertTrue(self.blocked())
    def test_apply_only_after_close(self):
        preview=self.run_repair()
        with self.assertRaisesRegex(ValueError,"POST_CLOSE_ONLY"):
            self.run_repair(approved_preview_sha256=preview["preview_sha256"],
                            now=datetime(2026,12,28,1,tzinfo=timezone.utc))
        self.assertTrue(self.blocked())
