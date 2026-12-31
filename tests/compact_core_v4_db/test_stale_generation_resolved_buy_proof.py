"""Actual settled native BUY history narrow proof prototype after exact #853 lineage reuse.

This is a branch-only proof prototype, not acceptance or new authority.
"""
from datetime import timedelta
import os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
import test_owned_terminal_cash as terminal


class ResolvedBuyHistoryGap(terminal.NativeUSTerminalCash):
    def test_exact_native_terminal_buy_history_can_retire_old_unstarted(self):
        terminal.NativeUSTerminalCash.test_exact_native_terminal_cash_no_synthetic_or_stale_release(self)
        c=self.h.c;h=self.h;symbol=c.symbol
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        c.restart(c.holdings(True),c.expected)
        rt=c.runtime;self.rt=rt
        hp=c.holdings(True)
        # Re-read original complete account rows through the actual current
        # source, never reuse the old balance timestamp or synthesize custody.
        def refresh():
            value=rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(
                scope,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp.proven)))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",value.source_status)
            self.assertIn(symbol,dict(value.snapshots))
            return dict(value.snapshots)
        c.now+=timedelta(seconds=1);h.now=c.now
        snaps=refresh()
        marker=c.buy.native_us_terminal_cash
        with c.engine.connect() as db:
            m=db.execute(sa.select(marker).where(marker.c.attempt_id=="a")).mappings().one()
            self.assertEqual(1,c.count(c.buy.cash_refreshes))
        roster=dict(identity=c.inputs["identity"],symbol=symbol,attempt_id="a",client_key="a",
            receipt_digest=m["receipt_digest"],custody_snapshot_id=snaps[symbol],
            capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",rt.activate_settled_pb1_holding(**roster))
        subs=[NativeSubscription(s,"NASDAQ") for s in c.held+(symbol,)]
        h.wire_start(rt,subs,term=2,cap=4)
        events=rt._inbox.events
        for _ in range(4):
            self.assertEqual(1,h.receive(h.packet(symbol,100)).queued)
            self.assertEqual("QUEUED",h.bridge.dispatch_one(symbol))
        self.assertTrue(h.s.stop())
        c.now+=timedelta(seconds=1);h.now=c.now
        h.wire_start(rt,subs,term=3,cap=4)
        # Establish current original full custody and an exact native quote.
        snaps=refresh()
        self.assertEqual(1,h.receive(h.packet(symbol,100)).queued)
        # Exact retained native terminal cash proof cannot be replaced
        # by a valid partial receipt from the same attempt.
        with c.engine.begin() as db:
            partial=next(r for r in db.execute(sa.select(c.g.receipts).where(
                c.g.receipts.c.attempt_id=="a")).mappings() if r["body"]["observation"]["cumulative_qty"]==1)
            db.execute(marker.update().where(marker.c.attempt_id=="a").values(receipt_digest=partial["digest"]))
        self.assertEqual("SYMBOL_BACKPRESSURE",h.bridge.dispatch_one(symbol))
        with c.engine.begin() as db:
            db.execute(marker.update().where(marker.c.attempt_id=="a").values(receipt_digest=m["receipt_digest"]))
        # A historical physical binding with unproved action state is not
        # released just because the current cycle has a valid full BUY.
        from trader.execution_state import SemanticActionIdentity
        old=SemanticActionIdentity("practice",c.account,"US","old-epoch-fixture","US_STANDARD","old-cycle-unknown","SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        with c.engine.begin() as db:
            before=db.execute(sa.select(c.g.actions).where(c.g.actions.c.action_key==c.inputs["identity"].action_key)).mappings().one()
            db.execute(c.g.binding.insert().values(market="US",account=c.account,symbol=symbol,epoch=old.trading_epoch_id,
                owner="US_STANDARD",lifecycle=old.lifecycle_id))
            db.execute(c.g.actions.insert().values(**(dict(before)|dict(action_key=old.action_key,action=old.action,lifecycle_id=old.lifecycle_id,trading_epoch_id=old.trading_epoch_id,
                action_state="UNCERTAIN",active_attempt_id=None,cumulative_filled_qty=0,remaining_target_qty=2))))
        self.assertEqual("SYMBOL_BACKPRESSURE",h.bridge.dispatch_one(symbol))
        with c.engine.begin() as db:
            db.execute(c.g.actions.delete().where(c.g.actions.c.action_key==old.action_key))
            db.execute(c.g.binding.delete().where(c.g.binding.c.symbol==symbol,c.g.binding.c.lifecycle==old.lifecycle_id))
        # Additional coherent orphan lineage and actual active boundary
        # physical read must all retain the four untouched stale advisories.
        from trader.settlement.schema import evidence
        buyout=rt._buy.outcomes;cash=c.buy
        with c.engine.begin() as db:
            out=db.execute(sa.select(buyout).where(buyout.c.attempt_id=="a")).mappings().one()
            original_event=db.execute(sa.select(events).where(events.c.identity==out["identity"])).mappings().one()
            ec=db.execute(sa.select(evidence).where(evidence.c.client_order_key=="a",
                evidence.c.confirmed_cumulative_qty==2)).mappings().one()
            journal=db.execute(sa.select(cash.cash_refreshes).where(cash.cash_refreshes.c.attempt_id=="a")).mappings().one()
        def retained():
            self.assertEqual("SYMBOL_BACKPRESSURE",h.bridge.dispatch_one(symbol))
            with c.engine.connect() as db:
                self.assertEqual(4,db.execute(sa.select(sa.func.count()).select_from(events).where(
                    events.c.symbol==symbol,events.c.state=="PENDING")).scalar_one())
        with c.engine.begin() as db:
            db.execute(marker.insert().values(**(dict(m)|dict(attempt_id="orphan-native-marker",snapshot_id="orphan-native-marker-snapshot"))))
        retained()
        with c.engine.begin() as db:
            db.execute(marker.delete().where(marker.c.attempt_id=="orphan-native-marker"))
            db.execute(events.delete().where(events.c.identity==out["identity"]))
        retained()
        with c.engine.begin() as db:
            db.execute(events.insert().values(**dict(original_event)))
            db.execute(buyout.insert().values(**(dict(out)|dict(identity="e"*64,attempt_id="orphan-buy-outcome"))))
        retained()
        with c.engine.begin() as db:
            db.execute(buyout.delete().where(buyout.c.attempt_id=="orphan-buy-outcome"))
            db.execute(evidence.insert().values(**(dict(ec)|dict(evidence_id="d"*64,position_cycle_id="foreign-cycle-same-client"))))
        retained()
        with c.engine.begin() as db:
            db.execute(evidence.delete().where(evidence.c.evidence_id=="d"*64))
            db.execute(cash.cash_refreshes.insert().values(**(dict(journal)|dict(attempt_id="orphan-journal",snapshot_id="orphan-journal-snapshot"))))
        retained()
        with c.engine.begin() as db:
            db.execute(cash.cash_refreshes.delete().where(cash.cash_refreshes.c.attempt_id=="orphan-journal"))
            db.execute(cash.slot_claims.insert().values(attempt_id="orphan-slot",market="US",account=c.account,
                epoch=c.us.epoch,digest="c"*64))
        retained()
        with c.engine.begin() as db:
            db.execute(cash.slot_claims.delete().where(cash.slot_claims.c.attempt_id=="orphan-slot"))
        # Actual physical callback uses same arbiter as periodic custody.
        from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
        from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
        from threading import Event
        from concurrent.futures import ThreadPoolExecutor
        from time import monotonic
        entered=Event();release=Event()
        def physical_read():
            entered.set();self.assertTrue(release.wait(5));return None
        poll=IsolatedBalancePoll(c.g,lambda:c.now)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(poll.run_boundary_balance,scope=c.us,writer_term=1,
                budget=BoundaryRecoveryBudget(monotonic()+5),read=physical_read)
            try:
                self.assertTrue(entered.wait(3));retained()
            finally:release.set()
            self.assertEqual(("BALANCE_PHYSICAL_READ_RETURNED",None),future.result(timeout=5))
        # Same exact known BUY action/attempt in the SELL outcome table is
        # contradictory, not an unrelated history.
        sellout=rt._sell.outcomes
        with c.engine.begin() as db:
            db.execute(sellout.insert().values(identity="f"*64,digest=out["digest"],action_key=out["action_key"],
                attempt_id="a",client_key=out["client_key"],qty=out["qty"]))
        retained()
        with c.engine.begin() as db:db.execute(sellout.delete().where(sellout.c.identity=="f"*64))
        # Isolated cross-account structural control: exact foreign scope,
        # same client key, a fully bound action/reservation/dispatch lineage.
        # First insert only the valid-looking foreign event+orphan outcome;
        # it must not be inferred unrelated. Then bind all actual rows.
        from dataclasses import replace
        from hashlib import sha256
        import json
        from trader.compact_core_v4.decision_payload import _dump,decode,event_identity
        foreign_scope=replace(c.us,account="foreign-fixture-account")
        foreign_account=sha256(foreign_scope.account.encode()).hexdigest()
        foreign_ident=SemanticActionIdentity("practice",foreign_account,"US",foreign_scope.epoch,
            "US_STANDARD","foreign-fixture-cycle","ENTRY",foreign_scope.trading_date)
        foreign_attempt="foreign-fixture-attempt"
        raw=json.loads(original_event["payload"])
        def scope_event(e):
            e[0][1]=foreign_scope.account
        scope_event(raw["event"]);scope_event(raw["bar"][0])
        for rows in raw["window"][:2]:
            for b in rows:scope_event(b[0])
        payload=_dump(raw);digest=sha256(payload.encode()).hexdigest()
        item=decode(payload,digest);foreign_event_id=event_identity(item)
        rt._inbox.initialize(foreign_scope,Lane.ENTRY,capacity=8,term=1)
        foreign_lane=rt._inbox.key(foreign_scope,Lane.ENTRY)
        with c.engine.begin() as db:
            er=dict(original_event);er.pop("id")
            db.execute(events.insert().values(**(er|dict(lane_key=foreign_lane,identity=foreign_event_id,payload=payload,digest=digest))))
            db.execute(buyout.insert().values(**(dict(out)|dict(identity=foreign_event_id,digest=digest,
                action_key=foreign_ident.action_key,attempt_id=foreign_attempt))))
        retained()
        with c.engine.begin() as db:
            a0=db.execute(sa.select(c.g.actions).where(c.g.actions.c.action_key==out["action_key"])).mappings().one()
            t0=db.execute(sa.select(c.g.attempts).where(c.g.attempts.c.attempt_id=="a")).mappings().one()
            r0=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
            j0=db.execute(sa.select(c.g.dispatch_journal).where(c.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
            db.execute(c.g.binding.insert().values(market="US",account=foreign_account,epoch=foreign_scope.epoch,
                owner="US_STANDARD",lifecycle=foreign_ident.lifecycle_id,symbol=symbol))
            db.execute(c.g.actions.insert().values(**(dict(a0)|dict(action_key=foreign_ident.action_key,
                account_id=foreign_account,lifecycle_id=foreign_ident.lifecycle_id))))
            db.execute(c.g.attempts.insert().values(**(dict(t0)|dict(action_key=foreign_ident.action_key,attempt_id=foreign_attempt))))
            db.execute(c.buy.reserved.insert().values(**(dict(r0)|dict(account=foreign_account,
                action_key=foreign_ident.action_key,attempt_id=foreign_attempt))))
            db.execute(c.g.dispatch_journal.insert().values(**(dict(j0)|dict(action_key=foreign_ident.action_key,
                attempt_id=foreign_attempt,token_digest="b"*64))))
        with c.engine.connect() as db:
            foreign_before=tuple(db.execute(sa.select(table).where(table.c.attempt_id==foreign_attempt)).mappings().one()
                for table in (buyout,c.buy.reserved,c.g.attempts,c.g.dispatch_journal))
        # Actual current durable native source + verified single BUY
        # historical lineage, no SELL/uncertain/orphan authority.
        from time import perf_counter
        started=perf_counter();status=h.bridge.dispatch_one(symbol);retire_elapsed_ms=(perf_counter()-started)*1000
        self.assertEqual("QUEUED",status)
        with c.engine.begin() as db:
            foreign_after=tuple(db.execute(sa.select(table).where(table.c.attempt_id==foreign_attempt)).mappings().one()
                for table in (buyout,c.buy.reserved,c.g.attempts,c.g.dispatch_journal))
            self.assertEqual(foreign_before,foreign_after)
            for table in (buyout,c.buy.reserved,c.g.dispatch_journal,c.g.attempts):
                db.execute(table.delete().where(table.c.attempt_id==foreign_attempt))
            db.execute(c.g.actions.delete().where(c.g.actions.c.action_key==foreign_ident.action_key))
            db.execute(c.g.binding.delete().where(c.g.binding.c.account==foreign_account))
            db.execute(events.delete().where(events.c.identity==foreign_event_id))
        claimed=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",symbol),(claimed.status,claimed.claim.item.event.symbol))
        from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
        _,a=hard_fixture(c.us,100,symbol=symbol,cycle="newAMGN",qty=2,orderable=2)
        a.pop("now");a["holdings"]=hp
        a["position"]["entry_price"]=float(c.inputs["limit_price"]);a["evidence"]["verified_entry_price"]=float(c.inputs["limit_price"])
        risk=dict(scope=c.us,symbol=symbol,contract_sha=a["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
        runner=a["evidence"]|dict(verified_high=max(100.,a["position"]["entry_price"]),high_verified=True,
            trend_state="HEALTHY",trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(claimed.claim,**a,
            risk_witness=risk,runner_evidence=runner,custody_snapshot_id=snaps[symbol]))
        with c.engine.connect() as db:
            rows=db.execute(sa.select(events.c.state,events.c.no_order_reason).where(events.c.symbol==symbol,
                events.c.state=="QUOTE_EXPIRED")).all()
            self.assertEqual(4,len(rows));self.assertTrue(all(x[1]=="US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED" for x in rows))
            terminal_row=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
            self.assertEqual((True,2),(terminal_row["terminal"],terminal_row["filled_qty"]))
            self.assertEqual(1,c.count(c.g.dispatch_journal));self.assertEqual(1,c.count(c.buy.native_us_terminal_cash))
            self.assertEqual(0,c.count(c.g.reservations))
        h.wire_end()
        print("NATIVE_RESOLVED_BUY_STALE_GENERATION_PROOF",dict(load=self.n,
            native_terminal_buy=1,current_full_custody=True,current_generation=True,
            partial_marker_denied=True,foreign_cycle_denied=True,orphan_marker_event_outcome_economic_journal_slot_denied=True,physical_read_denied=True,cross_side_denied=True,foreign_orphan_denied=True,foreign_bound_untouched=True,current_hold=True,explicit_retired=4,retire_elapsed_ms=retire_elapsed_ms,
            original_fake_buy=1,new_sells=0,duplicates=0),flush=True)


for _name in dir(terminal.NativeUSTerminalCash):
    if _name.startswith("test_"):setattr(ResolvedBuyHistoryGap,_name,None)
