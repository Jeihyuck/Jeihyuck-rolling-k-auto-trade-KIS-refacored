"""Original isolated TP1 generic lower -> one fake native partial/cancel -> STR05-label lower.

No candidate strategy, operating source authentication, actual broker order or
cancel POST. Existing legacy-held position is never enrolled or upgraded.
The second lower probe has no STR05 cumulative proof/authority.
"""
import os
from datetime import timedelta
from decimal import Decimal
from dataclasses import replace
from time import perf_counter
import sqlalchemy as sa

from test_us_str05_original_gate_0102 import OriginalSTR05RiskGate
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence,CancellationCustodyWitness
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.balance_custody_evidence import account_balance_current
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import applications,evidence
from test_balance_poll import witness
from us_tp1_native_cancel_fixture import raw_order,read_fake_book,exact_original,exact_terminal_cancel,verify_book,dg,dump
from tp1_common_orderless_continuation import NativeCancelSourceFixture,generic_cancel_row_is_source_proof
from us_str05_debt_gate_0102 import read_debt_locked

class OriginalSTR05TerminalDebtGate(OriginalSTR05RiskGate):
    def test_actual_original_partial_cancel_residual_lower_collision(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);self.start(n)
        try:
            scope=self.rt._scope;pos=self.inputs["position"];cycle=pos["position_cycle_id"];g=self.g
            self.assertEqual((10,100.0),(pos["qty"],pos["entry_price"]))
            physical=dict(market="US",account=self.account,symbol=self.sym)
            def get(db,tab,key):return dict(db.execute(sa.select(tab).where(g._where(tab,key))).mappings().one())
            def fresh(q):
                result=self.rt.refresh_pb1_balance_source(read_balance=lambda s:witness(s,self.account,self.now,
                    tuple(CustodyRow(x,q if x==self.sym else 10,q if x==self.sym else 10) for x in self.symbols)))
                self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
                return dict(result.snapshots)[self.sym]
            snap=fresh(10)
            def ia(action):
                return SemanticActionIdentity("practice",self.account,"US",scope.epoch,"US_STANDARD",cycle,action,scope.trading_date)
            tp=ia("SELL:TAKE_PROFIT_TP1");str05=ia("SELL:STR05_B")
            c=self._native_claim("103.50")
            self.assertEqual([("TAKE_PROFIT_TP1",2)],[(x["reason"],x["qty"]) for x in self._original_intents(c,pos)])
            def lower(c,ident,aid,key,qty,snapshot):
                return self.rt._sell.reserve_then_complete(c,identity=ident,attempt_id=aid,client_order_key=key,qty=qty,
                    writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,
                    _native_quote_deadline=min(c.item.event.source_at,c.item.event.observed_at)+timedelta(seconds=5))
            aid,key="orig-tp1-partial","orig-tp1-partial-client"
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",lower(c,tp,aid,key,2,snap).status)
            with self.engine.begin() as db:
                active=read_debt_locked(db,self.rt,str05,self.sym,term=1,snapshot=snap)
                self.assertEqual("STR05_ACTIVE_LIFECYCLE_DEBT",active.status);self.assertFalse(active.order_authorized)
            permit=self.rt.arm_sell(identity=tp,symbol=self.sym,attempt_id=aid,writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
            self.assertIsNotNone(permit);fake=FakeTransport()
            # One actual original fake transport only; no external egress.
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual([aid],fake.requests)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            submitted=self.now.replace(microsecond=0);self.now+=timedelta(seconds=2);price=Decimal("103.50")
            raw=raw_order(scope,symbol=self.sym,order_no="93",submitted_at=submitted,qty=2,filled=1,
                          open_qty=1,price=price,status="PARTIALLY_FILLED")
            book=read_fake_book(scope,now=self.now,pages=([raw],))
            native=exact_original(book,symbol=self.sym,broker_order_no="93",requested=2,filled=1,open_qty=1,
                                  price=price,submitted_at=submitted,status="PARTIALLY_FILLED")
            self.assertIsNotNone(native)
            ack_digest=dg(dict(kind="ORIGINAL_STR05_BASELINE_FAKE_ACK",book=book.raw_pages_digest,
                 row=native["raw"],attempt_id=aid,client_key=key))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_ack(side="SELL",identity=tp,symbol=self.sym,
                attempt_id=aid,client_key=key,broker_order_no="93",exchange="NASD",proof_digest=ack_digest,authoritative_ack=True))
            obs=SettlementObservation("practice","US",tp.account_id,tp.trading_epoch_id,tp.strategy_owner,tp.lifecycle_id,key,
                tp.trade_date,"NASD","93","SELL",2,1,"KIS_ORDER_CUMULATIVE_ACTUAL",
                dg(dict(kind="ORIGINAL_STR05_BASELINE_FAKE_PARTIAL",book=book.raw_pages_digest,row=native["raw"],attempt_id=aid,client_key=key)),"USD",price)
            rec=self.rt.receipts.receive(identity=tp,symbol=self.sym,attempt_id=aid,observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.rt.receipts.drain(rec))
            def audit():
                with self.engine.connect() as db:
                    return dict(action=get(db,g.actions,dict(action_key=tp.action_key)),attempt=get(db,g.attempts,dict(attempt_id=aid)),
                        reserve=get(db,g.reservations,dict(attempt_id=aid)),custody=get(db,g.custody,physical),
                        apps=[dict(r) for r in db.execute(sa.select(applications)).mappings().all()],
                        ev=[dict(r) for r in db.execute(sa.select(evidence)).mappings().all()],
                        cash=[dict(r) for r in db.execute(sa.select(self.buy.cash)).mappings().all()],
                        receipt=get(db,g.receipts,dict(digest=rec)),ack=get(db,g.ack_bindings,dict(attempt_id=aid)))
            partial=audit()
            with self.engine.begin() as db:
                uncertain=read_debt_locked(db,self.rt,str05,self.sym,term=1,snapshot=snap)
                self.assertEqual("STR05_CURRENT_SCOPE_UNPROVEN",uncertain.status);self.assertFalse(uncertain.order_authorized)
            self.assertEqual(partial,audit())
            self.assertEqual("APPLIED",self.rt.receipts.drain(rec));self.assertEqual(partial,audit())
            a=partial["action"];r=partial["reserve"];v=partial["custody"];t=partial["attempt"]
            self.assertEqual(("PARTIALLY_SATISFIED",2,1,1,aid),(a["action_state"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"]))
            self.assertEqual(("PARTIALLY_FILLED",2,1,False),(t["attempt_state"],r["requested"],r["filled"],r["terminal"]))
            self.assertEqual((9,9,True),(v["holding"],v["orderable"],v["uncertain"]))
            self.assertEqual([("SELL",1,price,"PARTIALLY_SETTLED")],
                  [(x["side"],x["applied_qty"],x["applied_notional"],x["settlement_status"]) for x in partial["apps"]])
            # Actual original fake KIS complete native-shaped terminal book;
            # no cancellation POST. Separate parent/child on two pages.
            self.now+=timedelta(seconds=3);cancel_at=self.now-timedelta(seconds=1)
            parent=raw_order(scope,symbol=self.sym,order_no="93",submitted_at=submitted,qty=2,filled=1,
                            open_qty=0,price=price,status="CANCELLED")
            child=raw_order(scope,symbol=self.sym,order_no="94",submitted_at=cancel_at,qty=1,filled=0,
                           open_qty=0,price=Decimal(0),status="CANCELLED",original_order_no="93")
            terminal=read_fake_book(scope,now=self.now,pages=([parent],[child]))
            self.assertEqual(2,terminal.pages)
            self.assertIsNotNone(exact_terminal_cancel(terminal,symbol=self.sym,broker_order_no="93",cancel_order_no="94",
                 requested=2,filled=1,cancelled=1,price=price,submitted_at=submitted))
            self.assertIsNone(exact_terminal_cancel(terminal,symbol=self.sym,broker_order_no="93",cancel_order_no="95",
                 requested=2,filled=1,cancelled=1,price=price,submitted_at=submitted))
            source=NativeCancelSourceFixture("US",tp.account_id,self.sym,tp.trading_epoch_id,tp.lifecycle_id,tp.action_key,
                aid,key,tp.trade_date,"NASD","93","94",2,1,1,0,self.now,terminal.query_id,terminal.pages,
                terminal.raw_pages_json,terminal.raw_pages_digest,ack_digest,rec,price,v["snapshot_id"],v["revision"])
            self.assertTrue(source.valid())
            proof=TerminalCancellationEvidence("93","94",key,tp.trade_date,"NASD",2,1,1,0,source.sha256,True,
                    CancellationCustodyWitness(1,v["revision"],v["snapshot_id"],9,price,ack_digest))
            self.assertTrue(proof.valid());canceller=IsolatedCancelRecovery(g)
            bad=replace(proof,custody_witness=replace(proof.custody_witness,ack_proof_digest="f"*64))
            self.assertEqual("CANCEL_STALE_ORIGINAL_ACK_WITNESS",canceller.apply(identity=tp,symbol=self.sym,attempt_id=aid,proof=bad))
            self.assertEqual(partial,audit())
            self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",canceller.apply(identity=tp,symbol=self.sym,attempt_id=aid,proof=proof))
            canceled=audit();a=canceled["action"];r=canceled["reserve"]
            self.assertEqual(("PARTIALLY_SATISFIED",2,1,1,None),(a["action_state"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"]))
            self.assertEqual(("CANCELLED_PARTIAL_FILL",2,1,True),(canceled["attempt"]["attempt_state"],r["requested"],r["filled"],r["terminal"]))
            for name in ("apps","ev","cash","receipt","ack"):self.assertEqual(partial[name],canceled[name])
            self.assertEqual("CANCEL_STALE_CUSTODY_WITNESS",canceller.apply(identity=tp,symbol=self.sym,attempt_id=aid,proof=proof))
            self.assertEqual(canceled,audit())
            with self.engine.connect() as db:
                row=get(db,g.cancel_proofs,dict(attempt_id=aid))
                self.assertTrue(generic_cancel_row_is_source_proof(row=row,source=source))
            self.now+=timedelta(seconds=1);snap2=fresh(9)
            fresh_state=audit();self.assertEqual((9,9,False,snap2),
                tuple(fresh_state["custody"][k] for k in ("holding","orderable","uncertain","snapshot_id")))
            for name in ("action","attempt","reserve","apps","ev","cash","receipt","ack"):self.assertEqual(canceled[name],fresh_state[name])
            # Reconstruct same actual original runtime with surviving
            # synthetic native owner; no durable cold authority is inferred.
            old=self.rt;self.rt=IsolatedUSSessionRuntime(gateway=g,cash_gate=self.buy,window=old._gate.window,
                workset=self.work,clock=lambda:self.now,writer_term=1)
            self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.rt,capacity_per_symbol=4)
            self.assertEqual(fresh_state,audit())
            with self.engine.begin() as db:
                candidate=read_debt_locked(db,self.rt,str05,self.sym,term=1,snapshot=snap2)
                self.assertEqual(("STR05_UNPAID_SIBLING_TARGET",1,False),(candidate.status,candidate.target_remaining,candidate.order_authorized))
                wrong=read_debt_locked(db,self.rt,str05,self.sym,term=1,snapshot="wrong-source")
                self.assertEqual("STR05_CURRENT_SCOPE_UNPROVEN",wrong.status)
            self.assertEqual(fresh_state,audit())
            self.now+=timedelta(seconds=1)
            self.assertTrue(account_balance_current(fresh_state["custody"],scope,str05,1,lambda:self.now))
            fresh_claim=self._native_claim("100.50")
            pos9=pos|{"qty":9,"orderable_qty":9}
            self.assertEqual([],self._original_intents(fresh_claim,pos9))
            # No STR05 policy proof; ask old lower only, same physical
            # lifecycle with terminal TP1 still owing one unit of target.
            start=perf_counter()
            second=lower(fresh_claim,str05,"orig-str05-after-cancel","orig-str05-after-cancel-client",4,snap2)
            lower_ms=(perf_counter()-start)*1000
            after=audit()
            if second.status=="SEMANTIC_CLAIM_BLOCKED":
                self.assertEqual(fresh_state["action"]["claim_conflicts"]+1,after["action"]["claim_conflicts"])
                self.assertNotEqual(fresh_state["action"]["updated_at"],after["action"]["updated_at"])
                self.assertEqual({k:v for k,v in fresh_state["action"].items() if k not in ("claim_conflicts","updated_at")},
                                 {k:v for k,v in after["action"].items() if k not in ("claim_conflicts","updated_at")})
            else:self.assertEqual(fresh_state["action"],after["action"])
            for name in ("attempt","reserve","apps","ev","cash","receipt","ack","custody"):self.assertEqual(fresh_state[name],after[name])
            with self.engine.connect() as db:
                reserves=db.execute(sa.select(g.reservations)).mappings().all()
                actions=db.execute(sa.select(g.actions)).mappings().all()
                attempts=db.execute(sa.select(g.attempts)).mappings().all()
                out=db.execute(sa.select(self.rt._sell.outcomes)).mappings().all()
            if second.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                self.assertEqual((2,2,2,2),(len(reserves),len(actions),len(attempts),len(out)))
                new=next(r for r in reserves if r["attempt_id"]=="orig-str05-after-cancel")
                self.assertEqual((str05.action_key,4,0,False),(new["action_key"],new["requested"],new["filled"],new["terminal"]))
                self.assertTrue(all(new[k]==v for k,v in physical.items()))
            else:self.assertEqual((1,1,1,1),(len(reserves),len(actions),len(attempts),len(out)))
            self.assertEqual(1,self.count_rows(g.dispatch_journal));self.assertEqual(1,self.count_rows(g.receipts))
            self.assertEqual([aid],fake.requests)
            print("US_STR05_ORIGINAL_TERMINAL_PARTIAL_COLLISION",dict(load=n,original_tp1_target=2,
                 actual_fake_tp1_fill=1,cancelled=1,remaining_target=1,active_attempt_none=True,
                 fresh_current_residual=9,str05_lower_status=second.status,str05_cumulative_proof=False,
                 str05_requested_if_accepted=4 if second.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED" else 0,
                 decision_gate_active_denied=True,decision_gate_uncertain_denied=True,decision_gate_unpaid_denied=True,
                 decision_gate_wrong_snapshot_denied=True,decision_gate_order_authorized=False,
                 original_economics_unchanged=True,duplicate_fill_zero=True,repeat_cancel_unchanged=True,
                 same_writer_restart=True,real_orders=0,fake_tp1_orders=1,fake_str05_orders=0,cancel_POST=0,
                 lower_ms=lower_ms),flush=True)
        finally:self.end()
