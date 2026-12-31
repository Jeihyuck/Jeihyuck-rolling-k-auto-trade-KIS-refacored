"""Compose original native decisions, durable lanes and mandatory session fence."""
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation, SettlementConflict
from trader.settlement.schema import metadata as settlement_md, applications
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot, FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot, FinalOrder
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
import test_buy_cash_gate as cash_fixture
import test_us_verified_entry_policy as entry_fixture
import test_us_session_gate as session_fixture

at,plan=session_fixture.at,session_fixture.plan

def receipt(identity, client, broker, side, requested, total, price):
    return SettlementObservation("practice","US",identity.account_id,identity.trading_epoch_id,
        identity.strategy_owner,identity.lifecycle_id,client,identity.trade_date,"NASD",broker,
        side,requested,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"native-{side}-{total}","USD",Decimal(price))

def ack(runtime, identity, symbol, attempt, client, broker, side, authoritative=True):
    return runtime.receipts.bind_ack(side=side,identity=identity,symbol=symbol,attempt_id=attempt,
        client_key=client,broker_order_no=broker,exchange="NASD",proof_digest="original-"+broker,
        authoritative_ack=authoritative)


class MandatoryProtectionRuntime(unittest.TestCase):
    setUp=cash_fixture.BuyCashGateTest.setUp
    count=cash_fixture.BuyCashGateTest.count
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        if hasattr(self,"runtime"):self.runtime.metadata.drop_all(self.engine)
        cash_fixture.BuyCashGateTest.tearDown(self)
    def start(self,day=date(2026,12,24)):
        self.us=Scope("US",self.scope.account,day,self.scope.epoch)
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A").values(holding=10,orderable=10))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="cycle",symbol="A"))
            c.execute(self.g.custody.insert().values(market="US",account=self.account,symbol="TQQQ",snapshot_id="snap",holding=29,orderable=29,uncertain=False))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="TQQQ_INFINITE",lifecycle="tqqq-life",symbol="TQQQ"))
        self.work=DecisionWorkset(self.us,frozenset({"A"}),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.now=at(12,19,day=day)
        self.runtime=self.reopen()
        self.runtime.metadata.create_all(self.engine)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
    def reopen(self,owner="am"):
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,
            window=plan(self.us,owner,cutoff=at(15,40,day=self.us.trading_date) if owner=="afternoon" else None),
            workset=self.work,clock=lambda:self.now,writer_term=1)
    def put_hard(self):
        item,args=hard_fixture(self.us,93,symbol="A")
        # Original fixture has 10 ET observation; replay same signal at the
        # 12:55 tail with a fresh observation, no change in economics.
        e=replace(item.event,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(item.quote,event=e)))
        claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        args.pop("now")
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        res=dict(identity=ident,attempt_id="hard",client_order_key="hard-key",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)
        return claim,args,res
    def test_native_order_clock_audit_replay_and_conflict_not_fill(self):
        self.start();claim,args,r=self.put_hard();ident=r["identity"]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,"A","hard","hard-key","000091","SELL"))
        def retain(d,row,**kw):
            return self.runtime.receipts.retain_original_order_clock(**(dict(receipt_digest=d,source_account_scope=self.account,authoritative_source=True,row=row)|kw))
        row={"normalization_result":"normalized","broker_operation":"ORDER",
             "order_timestamp_source":"KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD",
             "order_timestamp_source_timezone":"Asia/Seoul",
             "order_timestamp_date_basis":"US_TRADE_SESSION_DATE_KST_CLOCK",
             "us_trade_date":"2026-12-24","symbol":"A","side":"SELL",
             "order_no":"91","canonical_order_no":"91","requested_qty":10,"filled_qty":1,
             "requested_qty_present":True,"filled_qty_present":True,
             "source_timestamp_date":"20261224","source_timestamp_time":"021900",
             "submitted_at_utc":"2026-12-24T17:19:00+00:00",
             "raw":{"pdno":"A","sll_buy_dvsn_cd":"01","ovrs_excg_cd":"NASD","odno":"000091",
                    "ft_ord_qty":"10","ft_ccld_qty":"1","ord_dt":"20261224","ord_tmd":"021900","dmst_ord_dt":"20261225"}}
        d=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
            observation=receipt(ident,"hard-key","000091","SELL",10,1,"93"),authoritative_fill=True)
        for change in ({"dmst_ord_dt":"20261224"},{"ord_tmd":"021901"},{"ODNO":"92"},{"ovrs_excg_cd":"NYSE"},
                       {"sll_buy_dvsn_cd":"02"},{"ft_ccld_qty":"2"},{"pdno":"OTHER"}):
            self.assertEqual("ORIGINAL_CLOCK_UNPROVEN",retain(d,row|{"raw":row["raw"]|change}).status)
        self.assertEqual("ORIGINAL_CLOCK_UNPROVEN",retain(d,row,authoritative_source=False).status)
        self.assertEqual("ORIGINAL_CLOCK_UNPROVEN",retain(d,row,source_account_scope="wrong").status)
        self.assertEqual("ORIGINAL_CLOCK_UNPROVEN",retain("f"*64,row).status)
        # Even a recomputed receipt digest cannot change the durable requested quantity.
        from trader.compact_core_v4.settlement_inbox import _digest
        with self.engine.begin() as c:
            saved=dict(c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==d)).mappings().one())
            badbody=saved["body"]|{"observation":saved["body"]["observation"]|{"requested_qty":11}}
            bad_digest=_digest(badbody)
            c.execute(self.g.receipts.insert().values(**(saved|{"digest":bad_digest,"body":badbody})))
        self.assertEqual("ORIGINAL_CLOCK_UNPROVEN",retain(bad_digest,row|{"requested_qty":11,
            "raw":row["raw"]|{"ft_ord_qty":"11"}}).status)
        with self.engine.begin() as c:
            c.execute(self.g.receipts.delete().where(self.g.receipts.c.digest==bad_digest))
        self.assertEqual(0,self.count(self.g.us_order_clocks))
        # A legacy second attempt with the same numeric original order ID
        # must not be silently hidden by an exact raw ACK match.
        with self.engine.begin() as c:
            primary=dict(c.execute(sa.select(self.g.ack_bindings)).mappings().one())
            c.execute(self.g.ack_bindings.insert().values(**(primary|{"attempt_id":"legacy-peer",
                "broker_order_no":"91","client_key":"peer-key"})))
        self.assertEqual("ORIGINAL_CLOCK_UNPROVEN",retain(d,row).status)
        self.assertEqual(0,self.count(self.g.us_order_clocks))
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.delete().where(self.g.ack_bindings.c.attempt_id=="legacy-peer"))
            # Same numeric order in a different exchange is independent.
            c.execute(self.g.ack_bindings.insert().values(**(primary|{"attempt_id":"other-exchange",
                "broker_order_no":"91","client_key":"peer-key","exchange":"NYSE"})))
        # PostgreSQL conflict handling must also be safe under concurrent
        # audit retries; SQLite tests use the same unique insert sequentially.
        if self.engine.dialect.name=="postgresql":
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=2) as pool:
                both=list(pool.map(lambda _:retain(d,row),range(2)))
            self.assertEqual(both[0],both[1])
            self.assertEqual(1,self.count(self.g.us_order_clocks))
        proof=retain(d,row)
        alias=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
            observation=receipt(ident,"hard-key","91","SELL",10,1,"93"),authoritative_fill=True)
        self.assertEqual(proof,retain(alias,row))
        self.assertEqual(("ORIGINAL_CLOCK_RETAINED","2026-12-24T17:19:00+00:00"),(proof.status,proof.broker_order_at))
        # A clock does not establish execution time or alter pending custody.
        self.assertEqual(0,self.count(applications))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        self.assertEqual(proof,retain(d,row))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        final=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
            observation=receipt(ident,"hard-key","000091","SELL",10,10,"93"),authoritative_fill=True)
        finalrow=row|{"filled_qty":10,"raw":row["raw"]|{"ft_ccld_qty":"10"}}
        conflict=retain(final,finalrow|{"source_timestamp_time":"021901","submitted_at_utc":"2026-12-24T17:19:01+00:00",
            "raw":finalrow["raw"]|{"ord_tmd":"021901"}})
        self.assertEqual("ORIGINAL_CLOCK_CONFLICT_RETAINED",conflict.status)
        self.assertEqual(proof.broker_order_at,conflict.broker_order_at)
        self.assertEqual(proof.source_digest,conflict.source_digest)
        self.assertEqual(proof,retain(final,finalrow))
        self.assertEqual(1,self.count(self.g.us_order_clocks))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(final))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(final))
        with self.engine.connect() as c:
            self.assertEqual((10,Decimal(930)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
        self.assertEqual(["hard"],fake.requests)

    def test_us_numeric_original_receipts_restart_mixed_aliases(self):
        self.start();claim,args,r=self.put_hard();ident=r["identity"]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,"A","hard","hard-key","000091","SELL"))
        def receive(obs, **kw):
            return self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",observation=obs,authoritative_fill=True,**kw)
        partial=receipt(ident,"hard-key","91","SELL",10,1,"93")
        final=receipt(ident,"hard-key","000091","SELL",10,10,"93")
        for invalid in (replace(partial,broker_order_no="92"),replace(partial,exchange="NYSE"),
                        replace(partial,requested_qty=11),replace(partial,account_scope="wrong"),
                        replace(partial,position_cycle_id="wrong")):
            with self.assertRaises(SettlementConflict):receive(invalid)
        p,f=receive(partial),receive(final)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        page=self.runtime.receipts.discover_pending()
        self.assertEqual("READY_FOR_REVALIDATION",page.attempts[0].status)
        self.assertEqual((p,f),tuple(x.digest for x in page.attempts[0].receipts))
        self.assertEqual("APPLIED",drain_pending_receipts(self.runtime.receipts).attempts[0].status)
        with self.engine.connect() as c:
            before=c.execute(sa.select(self.g.custody.c.revision).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one()
        # Same cumulative economics, different raw padding and new evidence.
        replay=receive(replace(final,broker_order_no="0000000091",evidence_digest="repeat-native-final"))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(replay))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(replay))
        with self.engine.connect() as c:
            self.assertEqual((0,before),tuple(c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.revision).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).one()))
            self.assertEqual((10,Decimal(930)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
            self.assertEqual("000091",c.execute(sa.select(self.g.ack_bindings.c.broker_order_no)).scalar_one())
            raw={row["digest"]:row["body"]["observation"]["broker_order_no"] for row in c.execute(sa.select(self.g.receipts)).mappings()}
            self.assertEqual({p:"91",f:"000091",replay:"0000000091"},raw)
        self.assertEqual(["hard"],fake.requests)

    def test_current_us_drain_preserves_separate_historical_and_invalid_debt(self):
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        from trader.compact_core_v4.settlement_inbox import _digest
        self.start();claim,args,r=self.put_hard();ident=r["identity"]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,"A","hard","hard-key","A-broker","SELL"))
        digest=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
            observation=receipt(ident,"hard-key","A-broker","SELL",10,10,"93"),authoritative_fill=True)
        r=self.g.receipts
        with self.engine.begin() as c:
            seed=dict(c.execute(sa.select(r).where(r.c.digest==digest)).mappings().one())
            old=seed["body"]|{"attempt_id":"01-old","identity":seed["body"]["identity"]|{"trading_epoch_id":"old-epoch"}}
            invalid={"attempt_id":"02-invalid"}
            for body in (old,invalid):
                c.execute(r.insert().values(**(seed|{"attempt_id":body["attempt_id"],"body":body,"digest":_digest(body)})))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        audit=self.runtime.receipts.discover_pending(attempt_limit=1)
        self.assertEqual("REVIEW_HISTORICAL_SCOPE",audit.attempts[0].status)
        page=drain_pending_receipts(self.runtime.receipts,attempt_limit=1,current_only=True)
        self.assertEqual(((digest,"APPLIED"),),page.attempts[0].results)
        self.assertEqual((),drain_pending_receipts(self.runtime.receipts,current_only=True).attempts)
        self.assertEqual(["REVIEW_HISTORICAL_SCOPE","REVIEW_INVALID_RECEIPT"],
                         [x.status for x in self.runtime.receipts.discover_pending().attempts])
        with self.engine.connect() as c:
            self.assertEqual((10,Decimal(930)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
        self.assertEqual(["hard"],fake.requests)

    def test_restart_discovers_pending_us_partial_final_without_digest_memory(self):
        self.start(); claim,args,r=self.put_hard()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        ident=r["identity"]
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,"A","hard","hard-key","A-broker","SELL"))
        digests={}
        for n in (10,1):
            obs=receipt(ident,"hard-key","A-broker","SELL",10,n,"93")
            digests[n]=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",observation=obs,authoritative_fill=True)
        self.engine.dispose(); self.g=IsolatedReservationGateway(self.engine); self.buy=IsolatedBuyCashGate(self.g); self.runtime=self.reopen()
        page=self.runtime.receipts.discover_pending()
        self.assertEqual("READY_FOR_REVALIDATION",page.attempts[0].status)
        self.assertEqual((digests[1],digests[10]),tuple(r.digest for r in page.attempts[0].receipts))
        from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
        # Historical, corrupt and conflicting attempts are not order authority.
        from trader.compact_core_v4.settlement_inbox import _digest
        with self.engine.begin() as c:
            raw=dict(c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digests[1])).mappings().one())
            historical=raw["body"]|{"attempt_id":"01-history","identity":raw["body"]["identity"]|{"trade_date":"2026-12-23"}}
            c.execute(self.g.receipts.insert().values(**(raw|{"attempt_id":"01-history","body":historical,"digest":_digest(historical)})))
            corrupt=raw["body"]|{"attempt_id":"02-bad"}
            c.execute(self.g.receipts.insert().values(**(raw|{"attempt_id":"02-bad","body":corrupt,"digest":"f"*64})))
            # Valid candidate shape but missing linked intent: native drain must fail closed.
            unlinked=raw["body"]|{"attempt_id":"03-unlinked"}
            c.execute(self.g.receipts.insert().values(**(raw|{"attempt_id":"03-unlinked","body":unlinked,"digest":_digest(unlinked)})))
        drained=drain_pending_receipts(self.runtime.receipts)
        self.assertEqual(["REVIEW_HISTORICAL_SCOPE","REVIEW_INVALID_RECEIPT","REVIEW_SETTLEMENT_CONFLICT","APPLIED"],
                         [a.status for a in drained.attempts])
        self.assertEqual(((digests[1],"APPLIED"),(digests[10],"APPLIED")),drained.attempts[3].results)
        self.assertEqual(3,len(self.runtime.receipts.discover_pending().attempts))
        with self.engine.connect() as c:
            self.assertEqual(0,c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one())
            self.assertEqual((10,Decimal(930)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
        self.assertEqual(["hard"],fake.requests)

    def test_two_protective_native_decisions_during_held_entry_and_restart(self):
        self.start(); e=DecisionEvent(self.us,"B",EventKind.MINUTE_COMPLETED,"bars","g",1,self.now,self.now)
        b=CompletedBar(e,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w=IncrementalBarWindow(self.us,"B","bars","g",session_open=b.start);w.add(b)
        self.assertEqual(("QUEUED",),self.runtime.offer_bars([(b,w.snapshot())]))
        entry=self.runtime.claim_next(Lane.ENTRY,term=1);self.assertEqual("CLAIMED",entry.status)
        self.now=at(12,55);self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual((),self.runtime.offer_bars([(b,w.snapshot())]))
        claim,args,r=self.put_hard()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        e=DecisionEvent(self.us,"TQQQ",EventKind.QUOTE,"ws","g",1,self.now,self.now)
        q=QuoteSnapshot(e,Decimal("53.245"),Decimal("53.24"),Decimal("53.25"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
        tq=self.runtime.claim_next(Lane.INFINITE_PROTECTION,term=1).claim
        native=dict(config=InfiniteConfig(),state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,
            core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"}),
            position=PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=53.245),authoritative_position=True,
            pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},
            trading_sessions=frozenset({self.us.trading_date}),entry_allowed=False,buy_multiplier=1.0,
            regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
        tid=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","tqqq-life","TAKE_PROFIT_TQQQ_INFINITE",self.us.trading_date)
        targs=dict(identity=tid,attempt_id="tq",client_order_key="tq-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        got=self.runtime.reserve_tqqq_tp(tq,native=native,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),**targs)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",got.status)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.reservations.c.attempt_id,self.g.reservations.c.requested)).all()
        self.assertEqual({"hard":10,"tq":20},dict(rows))
        fake=FakeTransport("lost_ack")
        for a,sym in ((r,"A"),(targs,"TQQQ")):
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,a["identity"],sym,a["attempt_id"],a["client_order_key"],sym+"-broker","SELL")
            p=self.runtime.arm_sell(identity=a["identity"],symbol=sym,attempt_id=a["attempt_id"],writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
            self.assertIsNotNone(p)
            self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(["hard","tq"],fake.requests)
        self.now=at(13,0);self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).status)
        # Lost ACK is not a fill; only an explicit original witness links it.
        for a,sym,qty,price in ((r,"A",10,"93"),(targs,"TQQQ",20,"53.24")):
            ident,attempt,client=a["identity"],a["attempt_id"],a["client_order_key"]
            broker=sym+"-broker"
            observation=receipt(ident,client,broker,"SELL",qty,1,price)
            with self.assertRaises(SettlementConflict):
                self.runtime.receipts.receive(identity=ident,symbol=sym,attempt_id=attempt,observation=observation,authoritative_fill=True)
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,ident,sym,attempt,client,broker,"SELL",False)
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,ident,sym,attempt,"different-client",broker,"SELL")
            with self.assertRaises(SettlementConflict):
                ack(self.runtime,ident,"B",attempt,client,broker,"SELL")
            self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,sym,attempt,client,broker,"SELL"))
            self.assertEqual("ACK_ALREADY_BOUND",ack(self.runtime,ident,sym,attempt,client,broker,"SELL"))
            # Pending partial then restart, exact replay, final cumulative.
            for n in (1,qty):
                obs=receipt(ident,client,broker,"SELL",qty,n,price)
                digest=self.runtime.receipts.receive(identity=ident,symbol=sym,attempt_id=attempt,observation=obs,authoritative_fill=True)
                self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
                self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
                self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
                self.assertEqual(digest,self.runtime.receipts.receive(identity=ident,symbol=sym,attempt_id=attempt,observation=obs,authoritative_fill=True))
        activity=self.runtime.review_attempt_activity(attempt_ids=("hard","tq"))
        self.assertEqual(("CONFIRMED_ORDER_ACTIVITY",2,2,30,0),
            (activity.state,activity.sell.acknowledged,activity.sell.filled_orders,
             activity.sell.filled_qty,activity.buy.acknowledged))
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol.in_(("A","TQQQ")))).all()
            self.assertEqual({"A":0,"TQQQ":9},dict(rows))
            self.assertCountEqual([(10,Decimal(930)),(20,Decimal("1064.8"))],c.execute(
                sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
        with self.engine.connect() as c:
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            # Four unique positive economic deltas; replay cannot increment.
            self.assertEqual(4,cash["revision"]);self.assertTrue(cash["uncertain"])
            self.assertEqual(100_000_000,cash["spendable_micros"])
        for sym,qty in (("A",0),("TQQQ",9)):
            args=dict(symbol=sym,expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="post-"+sym,
                      broker_holding=qty,broker_orderable=qty,verified_fresh_custody=True)
            self.assertEqual("STALE_REFRESH_REVISION",self.runtime.refresh_custody(**(args|{"expected_revision":1})))
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(**args))
        now=self.now
        broker=FinalBrokerSnapshot(self.us,now,"a"*64,True,True,"USD",Decimal("2094.8"),
            (FinalBrokerHolding("TQQQ",9,9),))
        orders=FinalOrderSnapshot(self.us,now,"b"*64,True,(
            FinalOrder("A","NASD","A-broker","SELL",10,10,0,0,Decimal(930)),
            FinalOrder("TQQQ","NASD","TQQQ-broker","SELL",20,20,0,0,Decimal("1064.8"))))
        result=self.runtime.review_close(expected_holdings=frozenset({"A","TQQQ"}),day_exit_symbols=frozenset(),
                                            broker_snapshot=broker,original_orders=orders)
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertIn("BUY_CASH_SNAPSHOT_UNVERIFIED",result.global_reasons)
        self.assertIn("FINAL_BROKER_CASH_MISMATCH",result.global_reasons)
        self.assertEqual((),result.symbols)  # Exact SELL order ledger/stock proof match.
        # Broker spendable is independently observed, not computed as
        # initial cash + gross receipts (0.70 difference in this fixture).
        broker=replace(broker,spendable=Decimal("2094.10"))
        proof=USSellCashProof(self.us,"cash","sell-cash",4,1,orders,broker)
        self.assertEqual("SELL_CASH_REVISION_STALE",self.runtime.refresh_sell_cash(replace(proof,revision=3)))
        self.assertEqual("SELL_CASH_PROOF_UNPROVEN",self.runtime.refresh_sell_cash(replace(proof,writer_term=2)))
        self.assertEqual("SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",self.runtime.refresh_sell_cash(
            replace(proof,broker_snapshot=replace(broker,spendable_before_local_reserves=False))))
        self.assertEqual("SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",self.runtime.refresh_sell_cash(
            replace(proof,broker_snapshot=replace(broker,observed_at=now-timedelta(seconds=1)))))
        self.assertEqual("SELL_CASH_ORIGINAL_ORDER_MISMATCH",self.runtime.refresh_sell_cash(
            replace(proof,original_orders=replace(orders,orders=orders.orders[:1]))))
        bad=replace(orders,orders=(orders.orders[0],replace(orders.orders[1],notional=Decimal("1064.79"))))
        self.assertEqual("SELL_CASH_ORIGINAL_ORDER_MISMATCH",self.runtime.refresh_sell_cash(replace(proof,original_orders=bad)))
        self.assertEqual("SELL_CASH_CUSTODY_MISMATCH",self.runtime.refresh_sell_cash(
            replace(proof,broker_snapshot=replace(broker,holdings=(FinalBrokerHolding("TQQQ",9,8),)))))
        # An unaccounted pending receipt blocks even a matching original book.
        with self.engine.begin() as c:
            c.execute(self.g.receipts.insert().values(digest="unverified",market="US",account=self.account,
                symbol="B",attempt_id="old",body={},state="PENDING"))
        self.assertEqual("SELL_CASH_PENDING_ACCOUNT_RECEIPT",self.runtime.refresh_sell_cash(proof))
        with self.engine.begin() as c:
            c.execute(self.g.receipts.delete().where(self.g.receipts.c.digest=="unverified"))
        def fail_cash(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_buy_cash SET snapshot_id="):
                raise RuntimeError("simulated post-journal write failure")
        sa.event.listen(self.engine,"before_cursor_execute",fail_cash)
        try:
            with self.assertRaises(RuntimeError):self.runtime.refresh_sell_cash(proof)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail_cash)
        self.assertEqual(0,self.count(self.buy.sell_cash_refreshes))
        with self.engine.connect() as c:
            self.assertEqual((4,True,100000000),tuple(c.execute(sa.select(self.buy.cash.c.revision,
                self.buy.cash.c.uncertain,self.buy.cash.c.spendable_micros).where(self.buy.cash.c.market=="US")).one()))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(proof))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.runtime.refresh_sell_cash(proof))
        with self.engine.connect() as c:
            self.assertEqual((5,False,2094100000),tuple(c.execute(sa.select(self.buy.cash.c.revision,
                self.buy.cash.c.uncertain,self.buy.cash.c.spendable_micros).where(self.buy.cash.c.market=="US")).one()))
            self.assertEqual(1,c.execute(sa.select(sa.func.count()).select_from(self.buy.sell_cash_refreshes)).scalar_one())
        final=self.runtime.review_close(expected_holdings=frozenset({"A","TQQQ"}),day_exit_symbols=frozenset({"A"}),
                                        broker_snapshot=broker,original_orders=orders)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",final.state)
        self.assertEqual("SELL_CASH_SNAPSHOT_REUSED_OR_STALE",self.runtime.refresh_sell_cash(
            replace(proof,broker_snapshot=replace(broker,spendable=Decimal("2094.80")))))

        self.assertEqual(["hard","tq"],fake.requests)

    def test_am_end_is_not_market_close(self):
        d=date(2026,12,23);self.start(d);self.now=at(13,0,day=d)
        broker=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal(100),
            (FinalBrokerHolding("A",10,10),FinalBrokerHolding("TQQQ",29,29)))
        orders=FinalOrderSnapshot(self.us,self.now,"b"*64,True,())
        kwargs=dict(expected_holdings=frozenset({"A","TQQQ"}),day_exit_symbols=frozenset(),
                    broker_snapshot=broker,original_orders=orders)
        result=self.runtime.review_close(**kwargs)
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertIn("FINAL_BROKER_SNAPSHOT_UNPROVEN",result.global_reasons)
        self.now=at(16,0,day=d)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.runtime.review_close(**(
            kwargs|dict(broker_snapshot=replace(broker,observed_at=self.now),
                        original_orders=replace(orders,observed_at=self.now)))).state)

    def test_sell_cash_and_economics_rollback_together(self):
        self.start();claim,args,r=self.put_hard()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        ident=r["identity"]
        p=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,
                               custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,"A","hard","hard-key","A-broker","SELL"))
        d=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
            observation=receipt(ident,"hard-key","A-broker","SELL",10,10,"93"),authoritative_fill=True)
        def fail(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_buy_cash SET uncertain="):
                raise RuntimeError("simulated cash invalidation failure")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaises(RuntimeError):self.runtime.receipts.drain(d)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        with self.engine.connect() as c:
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one())
            self.assertEqual(10,c.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one())
            self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==d)).scalar_one())
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as c:
            self.assertEqual((1,True),tuple(c.execute(sa.select(self.buy.cash.c.revision,self.buy.cash.c.uncertain).where(self.buy.cash.c.market=="US")).one()))
        self.assertEqual(["hard"],fake.requests)

    def test_close_during_semantic_reservation_rolls_back(self):
        self.start();self.now=at(12,55);claim,args,r=self.put_hard()
        original=self.g.reserve_sell
        def delay(*a,**kw):
            result=original(*a,**kw);self.now=at(13,0);return result
        with patch.object(self.g,"reserve_sell",side_effect=delay):
            self.assertEqual("US_SESSION_ADVISORY_FENCED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.runtime._sell.outcomes))
        with self.engine.connect() as c:self.assertEqual("CLAIMED",c.execute(sa.select(self.runtime._inbox.events.c.state)).scalar_one())

    def test_unlinked_reservation_cannot_use_runtime_fence(self):
        self.start();identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        r=self.g.reserve_sell(scope=self.us,identity=identity,symbol="A",attempt_id="raw",client_order_key="raw",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",r.status)
        self.assertIsNone(self.runtime.arm_sell(identity=identity,symbol="A",attempt_id="raw",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        with self.assertRaises(SettlementConflict):
            ack(self.runtime,identity,"A","raw","raw","raw-broker","SELL")
        self.assertEqual(0,self.count(self.g.ack_bindings))
        with self.assertRaises(SettlementConflict):self.runtime.receipts.drain("not-an-existing-receipt")

    def test_pm_retires_am_event_without_order_then_fresh_event(self):
        d=date(2026,12,23);self.start(d);self.now=at(12,55,day=d)
        e=DecisionEvent(self.us,"A",EventKind.QUOTE,"ws","g",1,self.now,self.now)
        q=QuoteSnapshot(e,Decimal(93),Decimal(93),Decimal("93.01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
        old=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",old.status)
        self.now=at(13,1,day=d);self.runtime=self.reopen("afternoon")
        self.assertFalse(self.runtime.takeover_lane(Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=False))
        self.assertTrue(self.runtime.takeover_lane(Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual("PRIOR_SESSION_EXPIRED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=2).status)
        self.assertFalse(self.runtime._inbox.finish(old.claim))
        with self.engine.connect() as c:self.assertEqual("SESSION_EXPIRED",c.execute(sa.select(self.runtime._inbox.events.c.state)).scalar_one())
        fresh=replace(q,event=replace(e,sequence=2,source_at=self.now,observed_at=self.now))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(fresh))
        self.assertEqual("CLAIMED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=2).status)
        self.assertEqual(0,self.count(self.g.actions))

class MandatoryEntryRuntime(unittest.TestCase):
    setUp=entry_fixture.VerifiedPolicyEntry.setUp
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        entry_fixture.VerifiedPolicyEntry.tearDown(self)
    make=entry_fixture.VerifiedPolicyEntry.make
    count=entry_fixture.VerifiedPolicyEntry.count
    def setup_runtime(self):
        self.make()
        work=DecisionWorkset(self.us,frozenset(),frozenset(),frozenset({self.symbol}),frozenset({self.symbol}))
        self.runtime=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.us),
            workset=work,clock=lambda:self.now,writer_term=1)
        self.runtime.metadata.create_all(self.engine)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        # Fixture created a claimed item; preserve exact replay, go through
        # the mandatory facade's claim route rather than use that claim.
        self.assertTrue(self.inbox.finish(self.claim,retry=True))
        self.claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.inbox=self.runtime._inbox
        from tests.compact_core_v4.test_us_entry_advisory import PREP,THRESHOLDS
        self.inputs=dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newAMGN","ENTRY",self.us.trading_date),
            attempt_id="a",client_order_key="a",qty=2,limit_price=self.quote.ask,fee_buffer=Decimal(1),currency="USD",writer_term=1,
            cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,quote=self.quote,style="ENTRY_PULLBACK",
            prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
    def test_native_policy_and_late_reservation_rollback(self):
        self.setup_runtime();original=self.buy.reserve_initial_buy
        self.assertEqual("US_RUNTIME_FENCED",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,now=self.now,**self.inputs).status)
        self.assertEqual("US_PREP_ATR_EVIDENCE_UNPROVEN",self.runtime.reserve_verified_entry(self.claim,policy=self.policy|{"atr_selection":None},**self.inputs).status)
        start=self.now
        def delay(*a,**kw):
            result=original(*a,**kw);self.now=at(12,20);return result
        with patch.object(self.buy,"reserve_initial_buy",side_effect=delay):
            self.assertEqual("US_SESSION_ADVISORY_FENCED",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs).status)
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.buy.slot_claims));self.assertEqual(0,self.count(self.g.actions))
        self.now=start
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs).status)
        self.assertEqual(1,self.count(self.buy.reserved))

        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,
            style=self.inputs["style"],now=self.now,final_qty=self.inputs["qty"],**self.policy)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,
                self.g.custody.c.revision,self.g.custody.c.holding,self.g.custody.c.orderable).where(
                self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=c.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        proof=BuyRiskPreIOProof(admission,rev,self.policy["holdings"],tuple(sorted(tuple(r) for r in rows)),
            2,_micros(self.inputs["limit_price"],"USD"),True,"fixture-final-policy",timedelta(seconds=15))
        args=dict(identity=self.inputs["identity"],symbol=self.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        self.assertIsNone(self.runtime.arm_buy(**args,risk_now=self.now))
        permit=self.runtime.arm_buy(**args);self.assertIsNotNone(permit)
        fake=FakeTransport()
        verified=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=proof)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(permit,fake,**verified))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,**verified))
        self.assertEqual(["a"],fake.requests)
        self.now=at(13,0)
        ident=self.inputs["identity"]
        with self.assertRaises(SettlementConflict):
            ack(self.runtime,ident,self.symbol,"a","a","000092","SELL")
        with self.assertRaises(SettlementConflict):
            ack(self.runtime,replace(ident,trade_date=date(2026,12,23)),self.symbol,"a","a","000092","BUY")
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,self.symbol,"a","a","000092","BUY"))
        self.assertEqual("BUY_ACK_ALREADY_BOUND",ack(self.runtime,ident,self.symbol,"a","a","000092","BUY"))
        for n in (1,2):
            obs=receipt(ident,"a","92" if n==1 else "000092","BUY",2,n,str(self.inputs["limit_price"]))
            d=self.runtime.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",observation=obs,authoritative_fill=True)
            from zoneinfo import ZoneInfo
            native_clock=self.quote.event.source_at.astimezone(ZoneInfo("Asia/Seoul")).replace(microsecond=0)
            native_day=ident.trade_date.strftime("%Y%m%d");wall_clock=native_clock.strftime("%H%M%S")
            row={"normalization_result":"normalized","broker_operation":"ORDER",
                 "order_timestamp_source":"KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD",
                 "order_timestamp_source_timezone":"Asia/Seoul",
                 "order_timestamp_date_basis":"US_TRADE_SESSION_DATE_KST_CLOCK",
                 "us_trade_date":ident.trade_date.isoformat(),"symbol":self.symbol,"side":"BUY",
                 "order_no":"92","canonical_order_no":"92","requested_qty":2,"filled_qty":n,
                 "requested_qty_present":True,"filled_qty_present":True,
                 "source_timestamp_date":native_day,"source_timestamp_time":wall_clock,
                 "submitted_at_utc":native_clock.isoformat(),
                 "raw":{"pdno":self.symbol,"sll_buy_dvsn_cd":"02","ovrs_excg_cd":"NASD","odno":"000092",
                        "ft_ord_qty":"2","ft_ccld_qty":str(n),"ord_dt":native_day,"ord_tmd":wall_clock,
                        "dmst_ord_dt":native_clock.strftime("%Y%m%d")}}
            clock=self.runtime.receipts.retain_original_order_clock(receipt_digest=d,source_account_scope=self.account,
                authoritative_source=True,row=row)
            self.assertEqual("ORIGINAL_CLOCK_RETAINED",clock.status)
            self.assertEqual(1,self.count(self.g.us_order_clocks))
            recovered=self.runtime.receipts.discover_pending().attempts
            self.assertEqual(1,len(recovered))
            self.assertEqual("READY_FOR_REVALIDATION",recovered[0].status)
            self.assertEqual((("BUY",d),),tuple((r.side,r.digest) for r in recovered[0].receipts))
            from trader.compact_core_v4.receipt_recovery import drain_pending_receipts
            self.assertEqual(((d,"APPLIED"),),drain_pending_receipts(self.runtime.receipts).attempts[0].results)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol==self.symbol)).mappings().one()
            self.assertEqual(2,row["holding"]);self.assertEqual(0,row["orderable"]);self.assertTrue(row["uncertain"])
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            self.assertTrue(cash["uncertain"])
        self.assertEqual(["a"],fake.requests)
        # The same facade now runs terminal BUY cash, custody and full close.
        cost=self.inputs["limit_price"]*2
        cashproof=TerminalBuyCashProof("cash","buy-cash2",2,1,"000092","NASD","USD",
            cost,Decimal("0.25"),Decimal(500)-cost-Decimal("0.25"),"original-cash-proof",True,True)
        refresh=dict(identity=ident,symbol=self.symbol,attempt_id="a",client_key="a")
        self.assertEqual("CASH_REFRESH_FULL_FILL_OR_DEBIT_UNPROVEN",self.runtime.refresh_buy_cash(
            **refresh,proof=replace(cashproof,debit=cost+1)))
        self.assertEqual("CASH_REFRESH_REVISION_STALE",self.runtime.refresh_buy_cash(
            **refresh,proof=replace(cashproof,revision=1)))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(
            **refresh,proof=cashproof))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",self.runtime.refresh_buy_cash(**refresh,proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(
            symbol=self.symbol,expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="buy-holding2",
            broker_holding=2,broker_orderable=1,verified_fresh_custody=True))
        broker=FinalBrokerSnapshot(self.us,self.now,"c"*64,True,True,"USD",cashproof.spendable,
            (FinalBrokerHolding(self.symbol,2,1),))
        orders=FinalOrderSnapshot(self.us,self.now,"d"*64,True,(
            FinalOrder(self.symbol,"NASD","000092","BUY",2,2,0,0,cost),))
        review=dict(expected_holdings=frozenset({self.symbol}),day_exit_symbols=frozenset(),
                    broker_snapshot=broker,original_orders=orders)
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.runtime.review_close(**review).state)
        bad=replace(orders,orders=(replace(orders.orders[0],notional=cost+1),))
        self.assertEqual("REVIEW_REQUIRED",self.runtime.review_close(**(review|{"original_orders":bad})).state)
        bad=replace(broker,holdings=(FinalBrokerHolding(self.symbol,2,2),))
        self.assertEqual("REVIEW_REQUIRED",self.runtime.review_close(**(review|{"broker_snapshot":bad})).state)
        self.assertEqual(["a"],fake.requests)
