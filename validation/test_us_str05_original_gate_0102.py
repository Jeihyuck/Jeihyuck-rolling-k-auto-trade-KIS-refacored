"""Actual d232 original isolated US held-minute and lower collision diagnostics.

No STR05 policy, reserve authorization or send is created. Synthetic native
source is passed through original adapter and genuine native quote fixture.
Two distinct old generic reservation identities are tested within residual
physical quantity; original active-sibling arbitration is preserved. This is
not proof of simultaneous valid strategy signals.
"""
import os
from datetime import timedelta
from decimal import Decimal
from time import perf_counter
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane,ClockSource,route_event
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
from test_us_standard_tp1_generic_baseline_0102 import GenericUSStandardTP1Gap

class OriginalSTR05RiskGate(GenericUSStandardTP1Gap):
    def source_minute(self,symbol,px):
        scope=self.rt._scope;window=self.rt._gate.window
        end=self.now.replace(second=0,microsecond=0);start=end-timedelta(minutes=1)
        row=dict(time_et=start.isoformat(),open=str(px),high=str(px+Decimal(".01")),
                 low=str(px-Decimal(".01")),close=str(px),volume=100,turnover=str(px*100))
        bar=adapt_verified_bar(row,scope=scope,symbol=symbol,source="KIS_OVERSEAS_1M",
            generation="fixture-original-minute",local_sequence=1,observed_at=self.now,
            session_open=window.start,session_close=window.market_close,verified_native_scope=True)
        self.assertIsNotNone(bar)
        self.assertEqual((scope,symbol,ClockSource.NATIVE_EXCHANGE,end,self.now,px),
                        (bar.event.scope,bar.event.symbol,bar.event.clock_source,bar.event.source_at,bar.event.observed_at,bar.close))
        w=IncrementalBarWindow(scope,symbol,"KIS_OVERSEAS_1M","fixture-original-minute",session_open=window.start)
        self.assertEqual("ADDED",w.add(bar))
        return bar,w.snapshot()

    def count_rows(self,tab):
        with self.engine.connect() as db:return db.execute(sa.select(sa.func.count()).select_from(tab)).scalar_one()

    def test_actual_held_completed_minute_no_protection_route(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);self.start(n)
        try:
            self.assertIn(self.sym,self.work.pb1_holdings);self.assertNotIn(self.sym,self.work.entry_candidates)
            self.assertNotIn("ENTRY",self.work.pb1_holdings);self.assertIn("ENTRY",self.work.entry_candidates)
            held=self.source_minute(self.sym,Decimal("100.5"))
            entry=self.source_minute("ENTRY",Decimal("100.5"))
            self.assertEqual((),route_event(held[0].event,self.work))
            self.assertEqual((),bind_completed_bar(*held,self.work))
            sibling=bind_completed_bar(*entry,self.work)
            self.assertEqual((Lane.ENTRY,),tuple(i.lane for i in sibling))
            events=self.rt._inbox.events
            before=self.count_rows(events)
            self.assertEqual((),self.rt.offer_bars((held,)))
            self.assertEqual(before,self.count_rows(events))
            self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.PB1_PROTECTION,term=1).status)
            self.assertEqual(("QUEUED",),self.rt.offer_bars((entry,)))
            result=self.rt.claim_next(Lane.ENTRY,term=1)
            self.assertEqual("CLAIMED",result.status);self.assertEqual(entry[0],result.claim.item.bar)
            self.assertEqual(0,self.count_rows(self.g.reservations));self.assertEqual(0,self.count_rows(self.g.dispatch_journal))
            self.assertFalse(hasattr(self.rt,"reserve_native_str05"))
            print("US_STR05_ORIGINAL_HELD_MINUTE_GAP",dict(load=n,original_verified_bar=True,
                held_protection_wakeup=0,entry_sibling_wakeup=1,source_native_exchange=True,
                authenticated_external_source=False,original_native_str05_route=False,orders=0),flush=True)
        finally:self.end()

    def test_old_generic_distinct_tp1_str05_overlap_after_actual_restart(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);self.start(n)
        try:
            scope=self.rt._scope;pos=self.inputs["position"];cycle=pos["position_cycle_id"]
            self.assertEqual((10,100.0),(pos["qty"],pos["entry_price"]))
            account=dict(market="US",account=self.account)
            physical=dict(**account,symbol=self.sym)
            snaps=dict(self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(
              s,self.account,self.now,tuple(CustodyRow(x,10,10) for x in self.symbols))).snapshots)
            self.assertEqual(n,len(snaps));snapshot=snaps[self.sym]
            def get(tab,key):
                with self.engine.connect() as db:return dict(db.execute(sa.select(tab).where(self.g._where(tab,key))).mappings().one())
            first=self._native_claim("103.50")
            intents=self._original_intents(first,pos)
            self.assertEqual([("TAKE_PROFIT_TP1",2)],[(i["reason"],i["qty"]) for i in intents])
            def identity(action):
                return SemanticActionIdentity("practice",self.account,"US",scope.epoch,"US_STANDARD",cycle,action,scope.trading_date)
            tp1=identity("SELL:TAKE_PROFIT_TP1");str05=identity("SELL:STR05_B")
            self.assertNotEqual(tp1.action_key,str05.action_key)
            def linked(c,ident,aid,key,qty):
                common=dict(writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,
                    _native_quote_deadline=min(c.item.event.source_at,c.item.event.observed_at)+timedelta(seconds=5))
                return self.rt._sell.reserve_then_complete(c,identity=ident,attempt_id=aid,client_order_key=key,qty=qty,**common)
            start=perf_counter()
            a=linked(first,tp1,"orig-tp1","orig-tp1-client",2)
            elapsed1=(perf_counter()-start)*1000
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",a.status)
            before=get(self.g.reservations,dict(attempt_id="orig-tp1"))
            first_action=get(self.g.actions,dict(action_key=tp1.action_key))
            first_attempt=get(self.g.attempts,dict(attempt_id="orig-tp1"))
            custody=get(self.g.custody,physical)
            self.assertEqual((2,0,False),(before["requested"],before["filled"],before["terminal"]))
            self.assertEqual((10,10,False,snapshot),(custody["holding"],custody["orderable"],custody["uncertain"],custody["snapshot_id"]))
            self.assertEqual(1,self.count_rows(self.rt._sell.outcomes));self.assertEqual(0,self.count_rows(self.g.dispatch_journal))
            # Exact original in-process runtime reopened on same isolated DB,
            # authenticated synthetic surviving native fixture gate. No
            # fabricated writer/owner or new scope; old reserve persists.
            old=self.rt;self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=old._gate.window,
                workset=self.work,clock=lambda:self.now,writer_term=1)
            self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.rt,capacity_per_symbol=4)
            self.assertEqual(before,get(self.g.reservations,dict(attempt_id="orig-tp1")))
            self.assertEqual(first_action,get(self.g.actions,dict(action_key=tp1.action_key)))
            self.assertEqual(first_attempt,get(self.g.attempts,dict(attempt_id="orig-tp1")))
            from trader.compact_core_v4.balance_custody_evidence import account_balance_current
            self.now+=timedelta(seconds=1)
            self.assertTrue(account_balance_current(custody,scope,str05,1,lambda:self.now))
            second=self._native_claim("100.50")
            self.assertEqual([],self._original_intents(second,pos))
            # No cumulative STR05 proof exists. A caller-supplied generic
            # label + qty is intentionally used ONLY to test lower-layer
            # independent active-reservation acceptance on the SAME cycle.
            start=perf_counter()
            b=linked(second,str05,"orig-str05","orig-str05-client",5)
            elapsed2=(perf_counter()-start)*1000
            with self.engine.connect() as db:
                reserves=db.execute(sa.select(self.g.reservations).order_by(self.g.reservations.c.attempt_id)).mappings().all()
                acts=db.execute(sa.select(self.g.actions)).mappings().all()
                attempts=db.execute(sa.select(self.g.attempts)).mappings().all()
                outcomes=db.execute(sa.select(self.rt._sell.outcomes)).mappings().all()
                self.assertEqual(before,dict(next(r for r in reserves if r["attempt_id"]=="orig-tp1")))
                after_first_action=dict(next(r for r in acts if r["action_key"]==tp1.action_key))
                if b.status=="SEMANTIC_CLAIM_BLOCKED":
                    self.assertEqual(first_action["claim_conflicts"]+1,after_first_action["claim_conflicts"])
                    self.assertNotEqual(first_action["updated_at"],after_first_action["updated_at"])
                    self.assertEqual({k:v for k,v in first_action.items() if k not in ("claim_conflicts","updated_at")},
                                     {k:v for k,v in after_first_action.items() if k not in ("claim_conflicts","updated_at")})
                else:self.assertEqual(first_action,after_first_action)
                self.assertEqual(first_attempt,dict(next(r for r in attempts if r["attempt_id"]=="orig-tp1")))
            self.assertEqual(custody,get(self.g.custody,physical))
            if b.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                self.assertEqual((2,2,2,2),(len(reserves),len(acts),len(attempts),len(outcomes)))
                self.assertEqual({("orig-tp1",tp1.action_key,2),("orig-str05",str05.action_key,5)},
                    {(r["attempt_id"],r["action_key"],r["requested"]) for r in reserves})
                self.assertTrue(all(all(r[k]==v for k,v in physical.items()) and r["writer_term"]==1
                       and r["terminal"] is False and r["filled"]==0 for r in reserves))
                self.assertEqual(7,sum(r["requested"]-r["filled"] for r in reserves))
            else:
                self.assertEqual((1,1,1,1),(len(reserves),len(acts),len(attempts),len(outcomes)),
                    "original denial must not leave additional state")
            self.assertEqual(0,self.count_rows(self.g.dispatch_journal));self.assertEqual(0,self.count_rows(self.g.receipts))
            # No original arm, fake send or order; overlapping state is
            # retained until scratch schema teardown (no invented release).
            print("US_STR05_ORIGINAL_LOWER_CONFLICT",dict(load=n,original_tp1_signal=2,
                 str05_cumulative_proof=False,str05_actual_route=False,same_physical=True,reopened_runtime=True,
                 current_account_source=True,str05_lower_status=b.status,active_reservations=len(reserves),
                 original_claim_conflict_delta=after_first_action["claim_conflicts"]-first_action["claim_conflicts"],
                 reserved_total=sum(r["requested"]-r["filled"] for r in reserves),holding=10,
                 fake_or_real_orders=0,first_reserve_ms=elapsed1,second_reserve_ms=elapsed2),flush=True)
        finally:self.end()
