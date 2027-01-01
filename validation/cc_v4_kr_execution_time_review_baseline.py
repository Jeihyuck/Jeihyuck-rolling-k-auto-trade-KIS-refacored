"""#476 KR original timestamp review vs retained exact native V4 evidence.

Original native-shaped fixture raw order clock is NOT execution time. The
fixture proves local receive/drain and restart only; no operating raw KIS or
historical archive, no report/close/economic state change.
"""
import os,sys,json,copy
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from dataclasses import asdict,fields
from zoneinfo import ZoneInfo
from contextlib import contextmanager
from unittest.mock import patch
import unittest
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4.kr_receipt_runtime import IsolatedKRReceiptRuntime
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.order_activity_review import AttemptActivity,SideActivity
import test_kr_automatic_holding_admission as ordinary
import test_kr_infinite_protection as dedicated
from test_kr_session_gate import at
KST=ZoneInfo("Asia/Seoul")
def marker(m,x):print(m+" "+json.dumps(x,sort_keys=True,separators=(",",":"),default=str),flush=True)
@contextmanager
def observation():
    received={};close=[]
    funcs=(IsolatedKRReceiptRuntime.receive_buy,IsolatedKRReceiptRuntime.receive_sell)
    def wrap(fn,side):
        def actual(rt,**kw):
            book=kw["book"];assert len(book.rows)==1
            raw=copy.deepcopy(book.rows[0]);local=datetime.now(timezone.utc)
            v=fn(rt,**kw)
            item=dict(side=side,raw=raw,book_digest=book.rows_sha256,attempt=kw["attempt_id"],
                client=kw["client_key"],symbol=kw["symbol"],identity=kw["identity"],host_receive_observed=local)
            if v in received:
                old=received[v];assert old["raw"]==raw and old["identity"]==item["identity"]
            else:received[v]=item
            return v
        return actual
    origclose=IsolatedKRSessionRuntime.review_close
    def capture_close(rt,**kw):
        result=origclose(rt,**kw);close.append((copy.deepcopy(kw),result));return result
    with patch.object(IsolatedKRReceiptRuntime,"receive_buy",new=wrap(funcs[0],"BUY")),patch.object(IsolatedKRReceiptRuntime,"receive_sell",new=wrap(funcs[1],"SELL")),patch.object(IsolatedKRSessionRuntime,"review_close",new=capture_close):
        yield received,close

class Audit:
    def snap(self,db):
        tables=(self.g.receipts,self.g.ack_bindings,self.g.dispatch_journal,self.g.actions,self.g.attempts,
            self.g.custody,self.g.binding,self.g.reservations,self.buy.reserved,self.buy.cash,
            self.rt._sell.outcomes,self.rt._buy.outcomes,self.rt._inbox.events,applications,evidence)
        return tuple((t.name,tuple(sorted(repr(dict(r)) for r in db.execute(sa.select(t)).mappings()))) for t in tables)
    def read(self,received,expected_owner):
        rows=[]
        with self.engine.connect() as db:
            tx=db.begin()
            try:
                if self.engine.dialect.name=="postgresql":
                    db.execute(sa.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                    assert db.execute(sa.text("SHOW transaction_read_only")).scalar_one()=="on"
                before=self.snap(db)
                for digest,c in received.items():
                    r=db.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one()
                    j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==c["attempt"])).mappings().one()
                    a=db.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==c["attempt"])).mappings().one()
                    body=r["body"];obs=body["observation"];p=r["native_kr_book_proof"];data=p["data"];stable=data["stable"];raw=c["raw"]
                    ident=c["identity"]
                    self.assertEqual((self.account,"KR",c["symbol"],c["attempt"],"APPLIED"),
                        (r["account"],r["market"],r["symbol"],r["attempt_id"],r["state"]))
                    self.assertEqual((expected_owner,ident.lifecycle_id,c["side"],raw["odno"],int(raw["tot_ccld_qty"]),raw["tot_ccld_amt"]),
                        (body["identity"]["strategy_owner"],body["identity"]["lifecycle_id"],obs["side"],obs["broker_order_no"],obs["cumulative_qty"],str(obs["cumulative_notional"])))
                    self.assertEqual(raw_rows_digest((raw,)),c["book_digest"])
                    self.assertEqual(raw_rows_digest((raw,)),obs["evidence_digest"]);self.assertEqual(obs["evidence_digest"],stable["row_digest"])
                    self.assertEqual(raw_rows_digest(data),p["digest"])
                    self.assertEqual((c["side"],raw["odno"],c["client"],ident.trade_date),
                        (a["side"],a["broker_order_no"],a["client_key"],a["trade_date"]))
                    # Original fixture's native order time, distinct from
                    # local dispatch intent and ACK observations. Only infer
                    # order time while raw witness exists, never fill time.
                    input_order=datetime.strptime(raw["ord_dt"]+raw["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=KST)
                    submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
                    ack=datetime.fromisoformat(a["native_received_at"])
                    self.assertTrue(submitted.replace(microsecond=0)<=input_order<=ack)
                    has_raw="row" in data
                    self.assertEqual(c["side"]=="BUY" or expected_owner=="KR_INFINITE",has_raw)
                    if has_raw:self.assertEqual(raw,data["row"])
                    # The retained cumulative observation and native raw
                    # fixture have NO exact execution timestamp. DB evidence
                    # observation is not a native fill timestamp.
                    for key in ("filled_at","execution_at","execution_time","ccld_tmd","trade_timestamp"):
                        self.assertNotIn(key,raw);self.assertNotIn(key,obs)
                    e=db.execute(sa.select(evidence).where(evidence.c.market=="KR",evidence.c.account_scope==self.account,
                        evidence.c.trading_epoch_id==ident.trading_epoch_id,evidence.c.position_cycle_id==ident.lifecycle_id,
                        evidence.c.client_order_key==c["client"],evidence.c.side==c["side"],evidence.c.evidence_digest==obs["evidence_digest"])).mappings().one()
                    self.assertEqual((int(raw["tot_ccld_qty"]),None),(e["confirmed_cumulative_qty"],e["execution_qty"]))
                    self.assertIsNotNone(e["observed_at"])
                    rows.append(dict(side=c["side"],owner=expected_owner,attempt=c["attempt"],qty=obs["cumulative_qty"],
                        amount=str(obs["cumulative_notional"]),input_native_order_clock=input_order.isoformat(),
                        stored_native_order_clock=input_order.isoformat() if has_raw else None,
                        stored_raw=has_raw,raw_row_digest_matched=True,local_intent=submitted.isoformat(),local_ack_observed=ack.isoformat(),
                        host_receive_observed=c["host_receive_observed"].isoformat(),db_evidence_observed=e["observed_at"].isoformat(),
                        native_execution_timestamp=None,execution_time_quality="UNAVAILABLE_CUMULATIVE_ORIGINAL_ONLY",no_authority=True))
                self.assertEqual(before,self.snap(db))
            finally:tx.rollback()
        return rows

class Ordinary(Audit,ordinary.AutomaticKRBuyProtection):
    def exercise(self):
        # Execute exact original unchanged BUY→partial/full→cash/native
        # custody→SELL partial/full→restart→official Close control.
        with observation() as (seen,close):
            self.test_existing_worker_buy_to_protection_after_terminal_cash_and_restart()
        self.assertEqual(4,len(seen));self.assertEqual(1,len(close))
        self.assertEqual(["a","sell"],self.t.requests)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",close[0][1].state)
        rows=self.read(seen,"PB1")
        with self.engine.connect() as db:before=self.snap(db)
        act=self.rt.review_attempt_activity(attempt_ids=("a","sell"))
        self.assertEqual(("CONFIRMED_ORDER_ACTIVITY",2,2),(act.state,act.buy.filled_qty,act.sell.filled_qty))
        self.assertEqual(0,act.unknown)
        self.assertFalse(any("time" in f.name for f in fields(AttemptActivity)+fields(SideActivity)))
        reread=self.rt.review_close(**close[0][0]);self.assertEqual(close[0][1],reread)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",reread.state)
        with self.engine.connect() as db:
            self.assertEqual(before,self.snap(db))
            econ=sorted(tuple(r) for r in db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)))
            self.assertEqual([("BUY",2,Decimal(49)),("SELL",2,Decimal(39))],econ)
        marker("KR_TIME_V4_ORDINARY",dict(backend=self.engine.dialect.name,receipt_rows=rows,native_execution_timestamp_count=0,
            buy_order_clock_retained=2,sell_order_clock_retained=0,economics=[["BUY",2,"49"],["SELL",2,"39"]],
            activity=act.state,close=reread.state,read_only_unchanged=True,duplicate=0,network=0,actual_orders=0,
            raw_input_memory_only=True,authenticated_live=False))

class Dedicated(Audit,dedicated.KRInfiniteProtection):
    def exercise(self):
        self.now=at(12,57);w=self.input();out=self.decide(self.offer(58000,1),w,"inf")
        self.assertEqual(33,out.qty)
        arm=dict(identity=out.identity,symbol="122630",attempt_id="inf",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        f=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**arm),f,verified_fresh_quote=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="inf")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"505"}})
        bound=dict(identity=out.identity,symbol="122630",attempt_id="inf",client_key="client-inf")
        self.rt.receipts.bind_sell_ack(**bound,receipt=ack)
        # Exact original dedicated raw partial/full fixture row/qty/gross.
        raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="33",
            tot_ccld_qty="12",tot_ccld_amt="696000",avg_prvs="58000",odno="0000000505",ord_tmd="125700",market="J",rmn_qty="21",cncl_cfrm_qty="0",rjct_qty="0")
        with observation() as (seen,_):
            for r in (raw,raw|dict(tot_ccld_qty="33",tot_ccld_amt="1913999",rmn_qty="0")):
                book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    "native-fixture",1,(r,),raw_rows_digest((r,)))
                d=self.rt.receipts.receive_sell(**bound,broker_order_no="0000000505",book=book)
                self.restart();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.restart();self.assertEqual(2,len(seen));self.assertEqual(["inf"],f.requests)
        rows=self.read(seen,"KR_INFINITE")
        with self.engine.connect() as db:before=self.snap(db)
        act=self.rt.review_attempt_activity(attempt_ids=("inf",));self.assertEqual(("CONFIRMED_ORDER_ACTIVITY",33),(act.state,act.sell.filled_qty))
        with self.engine.connect() as db:
            self.assertEqual(before,self.snap(db))
            app=db.execute(sa.select(applications)).mappings().one();self.assertEqual((33,Decimal(1913999)),(app["applied_qty"],app["applied_notional"]))
        marker("KR_TIME_V4_DEDICATED",dict(backend=self.engine.dialect.name,receipt_rows=rows,native_execution_timestamp_count=0,
            sell_order_clock_retained=2,economics=[["SELL",33,"1913999"]],activity=act.state,read_only_unchanged=True,duplicate=0,
            network=0,actual_orders=0,authenticated_live=False))

class Baseline(unittest.TestCase):
    def test_ordinary(self):
        t=Ordinary();t.setUp()
        try:t.exercise()
        finally:t.tearDown();t.doCleanups()
    def test_dedicated(self):
        t=Dedicated();t.setUp()
        try:t.exercise()
        finally:t.tearDown();t.doCleanups()
if __name__=="__main__":unittest.main()
