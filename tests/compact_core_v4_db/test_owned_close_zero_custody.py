"""Actual scoped zero-only CLOSE successor to exact baseline; no live broker."""
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
from unittest.mock import patch
import sqlalchemy as sa

from trader.compact_core_v4.owned_close_zero_custody import refresh_owned_close_zero,_CloseZeroProof
from trader.compact_core_v4.recovery_sources import balance_rows_digest,order_rows_digest
import test_owned_close_late_receipt_baseline as baseline


class CloseZeroCandidate(baseline.LateNativeCloseBaseline):
    def drain(self,v):
        rt=v["rt"]
        drain=rt.receipts.drain if v["market"]=="US" else rt.receipts.drain_sell
        self.assertEqual(["APPLIED","APPLIED"],[drain(d) for d in v["digests"]])
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        v["set_clock"](v["cutoff"]+timedelta(seconds=3))

    def state(self,v):
        g=v["g"];c=g.custody
        with g.engine.connect() as db:
            return dict(db.execute(sa.select(c).where(c.c.market==v["market"],c.c.account==v["account"],
                c.c.symbol==v["sold"])).mappings().one())

    def run_close(self,v,*,change_account=lambda a:a,change_book=lambda b:b):
        counts=[0,0]
        def read_balance(scope):
            self.assertEqual(v["scope"],scope);counts[0]+=1
            return change_account(self.source(v)[0])
        def read_original(scope):
            self.assertEqual(v["scope"],scope);counts[1]+=1
            return change_book(self.source(v)[1])
        result=refresh_owned_close_zero(v["driver"],read_balance=read_balance,read_original=read_original)
        return result,counts

    def check_close(self,v):
        rt=v["rt"];scope=v["scope"];g=v["g"];buy=v["buy"]
        expected=frozenset(v["symbols"]);exits=frozenset({v["sold"]})
        self.assertEqual("STOPPED",v["driver"].health()["worker_state"])
        self.assertEqual((["PENDING","PENDING"],[]),self.states(v))
        dispatch=len(v["fake"].requests);self.drain(v)
        prior=self.state(v);self.assertEqual((0,0,True),(prior["holding"],prior["orderable"],prior["uncertain"]))
        out,counts=self.run_close(v)
        self.assertEqual([1,1],counts)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",out.source_status)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(out.outcomes)[v["sold"]],(out,self.state(v)))
        final=self.state(v)
        self.assertEqual((0,0,False,prior["revision"]+1),(final["holding"],final["orderable"],final["uncertain"],final["revision"]))
        self.assertEqual(out.source_token,final["account_source_proof"]["source_token"])
        self.assertEqual(1,len([s for s,_ in out.snapshots if s==v["sold"]]))
        # Repeated same-source request has no second zero mutation. Positive
        # holdings can still refresh via their existing independent route.
        again,again_counts=self.run_close(v)
        self.assertEqual([1,0],again_counts)
        self.assertEqual(final,self.state(v))
        self.assertEqual("BALANCE_OWNER_UNPROVEN",dict(again.outcomes)[v["sold"]])
        with g.engine.connect() as db:
            cash=db.execute(sa.select(buy.cash).where(buy.cash.c.market==scope.market,buy.cash.c.account==v["account"])).mappings().one()
        v["set_clock"](v["cutoff"]+timedelta(seconds=4))
        account,book,broker,orders=self.source(v)
        cash_status=rt.refresh_sell_cash(v["proof"](scope,cash["snapshot_id"],"close-zero-cash",cash["revision"],1,orders,broker))
        review=rt.review_close(expected_holdings=expected,day_exit_symbols=exits,broker_snapshot=broker,original_orders=orders)
        self.assertEqual("SELL_CASH_UNRESOLVED_RESERVATION" if v["unknown"] else "SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",cash_status)
        self.assertEqual("REVIEW_REQUIRED" if v["unknown"] else "ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",review.state)
        self.assertEqual(dispatch,len(v["fake"].requests))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        print("OWNED_CLOSE_ZERO",dict(market=v["market"],load=self.n,unknown=v["unknown"],
            prior_uncertain=True,close_zero_verified=True,source_account_reads=1,source_book_reads=1,revision_once=True,
            repeat_zero_writes=0,final=review.state,duplicates=0),flush=True)

    def negatives(self,v):
        self.drain(v);prior=self.state(v);g=v["g"];rt=v["rt"];symbol=v["sold"]
        base=v["cutoff"]+timedelta(seconds=3)
        def tick():v["set_clock"](v["clock"]()+timedelta(seconds=6))
        v["set_clock"](v["cutoff"]-timedelta(seconds=1))
        x,counts=self.run_close(v);self.assertEqual(("CLOSE_WINDOW_UNPROVEN",[0,0]),(x.source_status,counts))
        v["set_clock"](base)
        def denied(change_account=lambda a:a,change_book=lambda b:b):
            result,counts=self.run_close(v,change_account=change_account,change_book=change_book)
            self.assertEqual([1,1],counts)
            self.assertNotEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(result.outcomes).get(symbol))
            self.assertEqual(prior,self.state(v));tick()
        def missing(a):
            rows=tuple(r for r in a.rows if r.symbol!=symbol)
            return replace(a,rows=rows,rows_sha256=balance_rows_digest(rows))
        def mismatch(a):
            rows=tuple(replace(r,holding=1,orderable=1) if r.symbol==symbol else r for r in a.rows)
            return replace(a,rows=rows,rows_sha256=balance_rows_digest(rows))
        denied(change_account=missing)
        denied(change_account=mismatch)
        denied(change_account=lambda a:replace(a,complete=False))
        denied(change_book=lambda b:replace(b,complete=False))
        denied(change_book=lambda b:replace(b,account_scope="f"*64))
        def book_mismatch(b):
            rows=tuple(replace(r,notional=r.notional+1) for r in b.rows)
            return replace(b,rows=rows,rows_sha256=order_rows_digest(rows))
        denied(change_book=book_mismatch)
        # Actual missing ACK and source scope/identity not interpreted as a
        # cancellation or clearing authorization; restore only fixture row.
        with g.engine.begin() as db:
            ack=dict(db.execute(sa.select(g.ack_bindings).where(g.ack_bindings.c.attempt_id==v["attempt"])).mappings().one())
            db.execute(g.ack_bindings.delete().where(g.ack_bindings.c.attempt_id==v["attempt"]))
        try:denied()
        finally:
            with g.engine.begin() as db:db.execute(g.ack_bindings.insert().values(**ack))
        # Actual orphan APPLIED receipt for same physical symbol must not
        # disappear from the reservation-based book comparison.
        with g.engine.begin() as db:
            orphan=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==v["digests"][0])).mappings().one())
            orphan.update(digest=sha256(b"actual-close-orphan").hexdigest(),attempt_id="close-orphan")
            db.execute(g.receipts.insert().values(**orphan))
        try:denied()
        finally:
            with g.engine.begin() as db:db.execute(g.receipts.delete().where(g.receipts.c.digest==orphan["digest"]))
        # Same-clock newer complete source invalidates earlier captured token.
        old=rt._custody_refresh.refresh
        def superseded(**kw):
            if kw.get("_close_zero") is not None:
                newer=rt.poll_balance_source(read_balance=lambda scope:self.source(v)[0])
                self.assertEqual("BALANCE_SOURCE_VERIFIED",newer.status)
            return old(**kw)
        with patch.object(rt._custody_refresh,"refresh",side_effect=superseded):denied()
        # Force the actual third current() check after UPDATE to cross expiry;
        # no source/mutation bypass. Entire zero write must roll back.
        old_current=_CloseZeroProof.current;calls=[]
        def late(proof):
            calls.append(1)
            if len(calls)==3:v["set_clock"](v["clock"]()+timedelta(seconds=31))
            return old_current(proof)
        with patch.object(_CloseZeroProof,"current",late):denied()
        self.assertEqual(3,len(calls))
        result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(result.outcomes)[symbol])
        self.assertEqual((False,prior["revision"]+1),(self.state(v)["uncertain"],self.state(v)["revision"]))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        print("OWNED_CLOSE_ZERO_NEGATIVES",dict(market=v["market"],load=self.n,denied=10,late_rollback=True,
            source_superseded=True,fresh_once=True,duplicates=0),flush=True)

    def test_us_negative_original_and_stale(self):self.negatives(self.own_us(False))
    def test_kr_negative_original_and_stale(self):self.negatives(self.own_kr(False))
