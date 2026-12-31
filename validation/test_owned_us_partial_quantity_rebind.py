"""Same actual owned original partial SELL and exact manual cash, no roster mutation."""
from dataclasses import replace
from decimal import Decimal
from time import perf_counter
from statistics import mean,median
from math import ceil
from copy import deepcopy
from unittest.mock import patch
import sqlalchemy as sa
from test_owned_intraday_sell_cash_baseline import IntradaySellCashBaseline
from test_owned_native_balance_cadence import us
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from datetime import timedelta

class QuantityRebindCandidate(IntradaySellCashBaseline):
    def test_partial_terminal_sell_quantity_rebind(self):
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

        original=self.rt.verified_workset
        self.assertEqual(10,next(p.quantity for p in original.holding_proof.proven if p.symbol==symbol))
        self.assertEqual(5,next(p.quantity for p in hp.proven if p.symbol==symbol))
        def current(db,holding=hp):return self.rt._prepared_protection.current(db,holding,1)
        g=self.g;events=self.rt._inbox.events
        with self.engine.begin() as db:
            g._locked(db,g.writer,dict(market="US",account=self.account),"term")
            self.assertIsNotNone(current(db))
            prior=db.execute(sa.select(events).where(events.c.symbol==symbol,events.c.state=="NO_ORDER",
                events.c.coverage_proof["holding"].as_integer()==10).order_by(events.c.id.desc()).limit(1)).mappings().one()
            oldproof=dict(prior["coverage_proof"]);sell_journal=db.execute(sa.select(g.dispatch_journal).where(
                g.dispatch_journal.c.attempt_id=="sell-partial")).mappings().one()
            self.assertEqual(oldproof["snapshot"],sell_journal["snapshot_id"])
            from trader.compact_core_v4.us_prepared_protection import _digest
            bad=dict(oldproof,holding=9)
            def denied(action):
                with db.begin_nested() as sp:
                    action()
                    self.assertIsNone(current(db))
                    sp.rollback()
                self.assertIsNotNone(current(db))
            denied(lambda:db.execute(events.update().where(events.c.id==prior["id"]).values(coverage_proof=bad,coverage_digest=_digest(bad))))
            denied(lambda:db.execute(g.dispatch_journal.update().where(g.dispatch_journal.c.attempt_id=="sell-partial").values(snapshot_id="account-balance-wrong")))
            denied(lambda:db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="sell-partial").values(authoritative=False)))
            from trader.settlement.schema import applications
            denied(lambda:db.execute(applications.update().where(applications.c.client_order_key=="sell-partial").values(applied_notional=Decimal(481))))
            denied(lambda:db.execute(g.local_no_send.insert().values(attempt_id="sell-partial",market="US",account=self.account,
                symbol=symbol,epoch=self.scope.epoch,lifecycle=identity.lifecycle_id,action_key=identity.action_key,
                client_key="sell-partial",trade_date=self.scope.trading_date,writer_term=1,requested=5,reason="contradictory",
                broker_submit=False,order_http_attempted=False)))
            # Receipt body/scope remains mandatory; this is a distinct actual
            # local contradiction, not simply a missing native source.
            partial=db.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id=="sell-partial").limit(1)).mappings().one()
            denied(lambda:db.execute(g.receipts.insert().values(**(dict(partial)|{"digest":"e"*64,"symbol":"OTHER"}))))
            from trader.compact_core_v4 import us_prepared_quantity_rebind as current_lineage
            from trader.compact_core_v4._quantity_rebind_prior_lineage import verify_reduction as prior_lineage
            def old_false_new_deny(action):
                with db.begin_nested() as sp:
                    action()
                    with patch.object(current_lineage,"verify_reduction",prior_lineage):
                        self.assertIsNotNone(current(db))
                    self.assertIsNone(current(db))
                    sp.rollback()
                self.assertIsNotNone(current(db))
            old_false_new_deny(lambda:db.execute(g.reservations.update().where(g.reservations.c.attempt_id=="sell-partial").values(native_economics_mode="KR_WRONG_MODE")))
            from trader.settlement.schema import evidence
            old_false_new_deny(lambda:db.execute(evidence.update().where(evidence.c.client_order_key=="sell-partial").values(execution_qty=5)))
            old_false_new_deny(lambda:db.execute(g.ack_bindings.insert().values(attempt_id="orphan-current-sell-ack",market="US",
                account=self.account,symbol=symbol,side="SELL",trade_date=self.scope.trading_date,exchange="NASD",
                broker_order_no="orphan-current-other",client_key="orphan-current-client",proof_digest="f"*64)))
            original_out=dict(db.execute(sa.select(self.rt._sell.outcomes).where(self.rt._sell.outcomes.c.attempt_id=="sell-partial")).mappings().one())
            cross_buy=dict(identity=original_out["identity"],digest=original_out["digest"],action_key=identity.action_key,
                attempt_id="sell-partial",client_key="sell-partial",qty=5,price_micros=96_000_000,
                fee_micros=1_000_000,currency="USD",native_evidence="b"*64)
            old_false_new_deny(lambda:db.execute(self.rt._buy.outcomes.insert().values(**cross_buy)))
            other_event=db.execute(sa.select(events).where(events.c.symbol==h.symbols[1],events.c.state=="NO_ORDER").order_by(events.c.id.desc()).limit(1)).mappings().one()
            orphan=dict(identity=other_event["identity"],digest=other_event["digest"],action_key="b"*64,
                attempt_id="orphan-sell",client_key="sell-partial",qty=5)
            old_false_new_deny(lambda:db.execute(self.rt._sell.outcomes.insert().values(**orphan)))
            print("V4_QUANTITY_REBIND_STORED_CONTRADICTIONS",dict(load=self.n,prior_wrong_admission=5,new_denied=5,restored=True),flush=True)
            wrong_qty=replace(hp,proven=tuple(replace(p,quantity=6,orderable=6) if p.symbol==symbol else p for p in hp.proven))
            wrong_cycle=replace(hp,proven=tuple(replace(p,cycle_id="other-cycle") if p.symbol==symbol else p for p in hp.proven))
            extra=replace(hp,proven=hp.proven+(replace(hp.proven[0],symbol="EXTRA"),))
            self.assertIsNone(current(db,wrong_qty));self.assertIsNone(current(db,wrong_cycle));self.assertIsNone(current(db,extra))
            self.assertEqual(0,c.count(c.buy.reserved))
            # Diagnostic baseline is the prior unchanged protection kernel
            # with TEST-ONLY expected-quantity substitution from proved RCA;
            # strictly read-only, never arm/reserve under replacement.
            from trader.compact_core_v4._quantity_rebind_prior import IsolatedPreparedUSProtectionGate as PriorGate
            oldgate=PriorGate(self.rt);cost=[[],[]]
            for index in range(11):
                for new in ((False,True) if index%2==0 else (True,False)):
                    t=perf_counter()
                    if new:self.assertIsNotNone(current(db))
                    else:
                        self.assertIsNone(oldgate.current(db,hp,1))
                    elapsed=(perf_counter()-t)*1000
                    if index:cost[int(new)].append(elapsed)
            stat=lambda xs:dict(mean=mean(xs),p50=median(xs),p95=sorted(xs)[ceil(.95*len(xs))-1],max=max(xs))
            print("V4_QUANTITY_REBIND_GATE_COST",dict(load=self.n,old_denial=stat(cost[0]),new_exact=stat(cost[1]),pairs=10,
                different_proof_depth=True,negative_cases=14),flush=True)
        self.assertEqual(original,self.rt.verified_workset)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
        risk=BuyRiskPreIOProof(admission,fresh["revision"],hp,tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=ident,symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=fresh["snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual(["a"],transport.requests)
        self.assertEqual(1,len(h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_QUANTITY_REBIND_FIXED",dict(load=self.n,partial_full_receipts=True,remaining=5,
            native_custody=True,owned_terminal_buy_worker_source_GETs=0,owned_sell_cash_journal0=True,
            valid_entry_before=old,manual_native_cash_once=True,prior_canonical_snapshot_exact=True,old_workset_unchanged=True,valid_buy_fake_once=True,duplicates=0,periodic_GETs=len(self.calls)),flush=True)


