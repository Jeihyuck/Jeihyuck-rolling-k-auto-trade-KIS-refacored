"""Native owned intraday SELL cash missing worker — exact composed source baseline only."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from time import sleep
import sqlalchemy as sa

from test_owned_terminal_cash_worker import OwnedTerminalCashWorker
from test_owned_native_balance_cadence import us
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from tests.compact_core_v4.test_us_soft_stop_protection import witness as soft_witness
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,CustodyRow,order_rows_digest,balance_rows_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.settlement.schema import applications


class IntradaySellCashBaseline(OwnedTerminalCashWorker):
    def cash_state(self):
        c=self.h.c
        with self.engine.connect() as db:
            cash=dict(db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one())
            journals=db.execute(sa.select(sa.func.count()).select_from(c.buy.sell_cash_refreshes)).scalar_one()
        return cash,journals

    def position_state(self,symbol):
        with self.engine.connect() as db:return tuple(db.execute(sa.select(self.g.custody.c.holding,
            self.g.custody.c.orderable,self.g.custody.c.uncertain).where(self.g.custody.c.market=="US",
            self.g.custody.c.account==self.account,self.g.custody.c.symbol==symbol)).one())

    def native_soft_sell(self,symbol):
        h=self.h;c=h.c;rt=self.rt
        original=h.evaluate
        result=[]
        def eval_(claim):
            if not (claim.item.event.symbol==symbol and claim.item.quote.bid==Decimal(96)):
                return original(claim)
            _,args=hard_fixture(c.us,96,qty=10,orderable=10,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=h.hp
            risk=soft_witness(c.us,args,2)
            identity=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+symbol,
                "SELL:SOFT_STOP_LOSS",c.us.trading_date)
            snap=self.cadence.snapshot_hint(symbol)
            outcome=rt.reserve_soft_stop(claim,**args,risk_witness=risk,identity=identity,attempt_id="sell-partial",
                client_order_key="sell-partial",writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
            if outcome.status!="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                result.append((outcome.status,None));return
            permit=rt.arm_sell(identity=identity,symbol=symbol,attempt_id="sell-partial",writer_term=1,
                custody_snapshot_id=snap,verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,h.fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit,h.fake,verified_fresh_quote=True))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(rt,identity,symbol,"sell-partial","sell-partial","299","SELL"))
            result.append((outcome.status,identity))
        h.evaluate=eval_
        h.push(symbol,96)
        self.until(lambda:bool(result))
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",result[0][0])
        identity=result[0][1];self.assertIsNotNone(identity)
        with self.engine.connect() as db:
            self.assertEqual((5,0,False),tuple(db.execute(sa.select(self.g.reservations.c.requested,
                self.g.reservations.c.filled,self.g.reservations.c.terminal).where(
                self.g.reservations.c.attempt_id=="sell-partial")).one()))
        return identity

    def receipt_partial_sell(self,identity,symbol,qty):
        before=self.cadence.health()["receipt_notice"]
        dg=self.rt.receipts.receive(identity=identity,symbol=symbol,attempt_id="sell-partial",
            observation=us.receipt(identity,"sell-partial","299","SELL",5,qty,"96.00"),authoritative_fill=True)
        def settled():
            with self.engine.connect() as db:return db.execute(sa.select(self.g.reservations.c.filled).where(
                self.g.reservations.c.attempt_id=="sell-partial")).scalar_one()==qty
        self.until(settled);self.until(lambda:self.cadence.health()["receipt_notice"]>before)
        self.assertEqual("APPLIED",self.rt.receipts.drain(dg))
        return dg

    def update_holdings(self,symbol):
        h=self.h;c=h.c
        hp=verify_holdings(scope=c.us,
            broker_rows=tuple(BrokerHolding(c.us,s,5 if s==symbol else 10,5 if s==symbol else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,5 if s==symbol else 10) for s in h.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(hp.account_proven);self.assertFalse(hp.blocked);h.hp=hp
        for held,(a,risk,runner) in h.witnesses.items():
            a["holdings"]=hp
            if held==symbol:a["position"].update(qty=5,orderable_qty=5)
        c.policy=c.policy|dict(holdings=hp,snapshot_at=c.now,
            projected_risk=c.policy["projected_risk"]|{"snapshot_at":c.now.isoformat()})
        return hp

    def original_cash_source(self,symbol,qty,broker_id,price):
        stamp=self.source_clock();c=self.h.c
        rows=tuple(CustodyRow(s,*p) for s,p in self.provider_rows.items())
        e=(OriginalOrder(symbol,"NASD",broker_id,"SELL",qty,qty,0,0,price*qty),)
        book=OriginalBook("US",self.account,self.scope.trading_date,stamp,"kis_authenticated_order_book",True,
            "intraday-native-sell-cash-book",2,True,True,True,True,True,e,order_rows_digest(e))
        from test_balance_poll import witness
        account=witness(self.scope,self.account,stamp,rows)
        spendable=Decimal("979.25") if qty==5 else Decimal("1429.75")
        digest=sha256((account.rows_sha256+"|USD|"+str(spendable)).encode()).hexdigest()
        broker=FinalBrokerSnapshot(self.scope,stamp,digest,True,True,"USD",spendable,
            tuple(FinalBrokerHolding(r.symbol,r.holding,r.orderable) for r in rows))
        orders=FinalOrderSnapshot(self.scope,stamp,book.rows_sha256,True,
            tuple(FinalOrder(r.symbol,r.exchange,r.order_no,r.side,r.requested,r.filled,r.cancelled,r.open_qty,r.notional) for r in e))
        self.assertTrue(book.verified(market="US",account_scope=self.account,query_date=self.scope.trading_date,started=stamp,ended=stamp))
        self.assertTrue(account.verified(market="US",account_scope=self.account,epoch=self.scope.epoch,trade_date=self.scope.trading_date,started=stamp,ended=stamp))
        cash,_=self.cash_state()
        return USSellCashProof(self.scope,cash["snapshot_id"],"intraday-native-sell-cash",cash["revision"],1,orders,broker)

    def test_partial_terminal_sell_cash_gap(self):
        self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;c=h.c;symbol=h.symbols[0]
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        identity=self.native_soft_sell(symbol)
        self.receipt_partial_sell(identity,symbol,2)
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.receipt_partial_sell(identity,symbol,5)
        with self.lock:self.provider_rows[symbol]=(5,5)
        self.advance(5);self.verified(2)
        self.assertEqual((5,5,False),self.position_state(symbol))
        hp=self.update_holdings(symbol)
        self.hold_wave(self.healthy)
        self.cash_clock[0]+=10
        self.until(lambda:self.cash_worker.health()["status"]=="NO_TERMINAL_BUY")
        self.assertEqual((0,0),(self.source_reads,self.account_reads))
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.assertEqual(1,len(h.fake.requests))
        # Fresh native candidate quote and complete frozen bar evidence under
        # the same actual owner; no policy relaxations before/after cash.
        h.socket.incoming.append(c.native_packet(c.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=lambda:h.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:quote() is not None);c.inputs["quote"]=quote()
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        old=c.reserve(self.rt,claim,c.policy)
        self.assertEqual("CASH_UNPROVEN",old)
        self.assertEqual(0,c.count(c.buy.reserved))
        # Manual direct existing account-wide proof is a positive control,
        # not an automatic worker or a current-order/strategy assertion.
        proof=self.original_cash_source(symbol,5,"299",Decimal("96.00"))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.rt.refresh_sell_cash(proof))
        fresh,j=self.cash_state()
        self.assertEqual((False,1,979250000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        c.inputs["cash_snapshot_id"]=fresh["snapshot_id"]
        # Actual original startup quantity still differs from the freshly
        # verified same-cycle quantity. The original failed positive-control
        # run is retained. Prove that ONLY the frozen expected projection
        # prevents the otherwise-current proof, without reserving/arming
        # anything under the diagnostic test-only substitution.
        self.assertEqual("US_PROTECTION_COVERAGE_UNPROVEN",c.reserve(self.rt,claim,c.policy))
        expected=self.rt.verified_workset
        old_members=tuple((p.symbol,p.owner,p.cycle_id,p.quantity) for p in expected.holding_proof.proven)
        new_members=tuple((p.symbol,p.owner,p.cycle_id,p.quantity) for p in hp.proven)
        self.assertEqual(tuple((a,b,d) for a,b,d,_ in old_members),tuple((a,b,d) for a,b,d,_ in new_members))
        self.assertEqual([symbol],[a[0] for a,b in zip(old_members,new_members) if a!=b])
        self.assertEqual((10,5),next((a[3],b[3]) for a,b in zip(old_members,new_members) if a!=b))
        from unittest.mock import patch
        with self.engine.begin() as db:
            self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
            self.assertIsNone(self.rt._prepared_protection.current(db,hp,1))
            with patch.object(self.rt,"_verified_workset",replace(expected,holding_proof=hp)):
                self.assertIsNotNone(self.rt._prepared_protection.current(db,hp,1))
        self.assertEqual(expected,self.rt.verified_workset)
        self.assertEqual(0,c.count(c.buy.reserved))
        self.assertEqual(1,len(h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_INTRADAY_SELL_CASH_BASELINE",dict(load=self.n,partial_full_receipts=True,remaining=5,
            native_custody=True,owned_terminal_buy_worker_source_GETs=0,owned_sell_cash_journal0=True,
            valid_entry_before=old,manual_native_cash_once=True,post_cash_entry="US_PROTECTION_COVERAGE_UNPROVEN",
            frozen_quantity_only=True,diagnostic_substitution_read_only=True,new_buy_reservations=0,duplicates=0,periodic_GETs=len(self.calls)),flush=True)

    def test_full_terminal_sell_zero_custody_separate_gap(self):
        self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;c=h.c;symbol=h.symbols[0]
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        self.send(symbol,True)
        self.receipt(symbol,4);self.receipt(symbol,10)
        with self.lock:self.provider_rows[symbol]=(0,0)
        self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.source_status()=="BALANCE_SOURCE_VERIFIED"
            and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual((0,0,True),self.position_state(symbol))
        self.assertIsNone(self.cadence.snapshot_hint(symbol))
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        proof=self.original_cash_source(symbol,10,"200",Decimal("93.00"))
        self.assertEqual("SELL_CASH_CUSTODY_UNVERIFIED",self.rt.refresh_sell_cash(proof))
        self.assertEqual((cash,j),self.cash_state())
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_INTRADAY_SELL_ZERO_GAP",dict(load=self.n,original_zero_returned=True,local_zero_uncertain=True,
            exact_cash_proof_denied=True,periodic_GETs=len(self.calls),additional_orders=0,duplicates=0),flush=True)
