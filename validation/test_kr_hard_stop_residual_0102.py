"""Original KR hard-stop residual after actual orderable-limited full
settlement. Validation baseline only; no retry/identity/strategy change."""
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from datetime import timedelta
from time import monotonic
from unittest.mock import patch
import sqlalchemy as sa
import test_owned_kr_session_driver as k
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4 import kr_session_runtime as runtime_mod
from trader.settlement.schema import applications,evidence
from test_kr_hard_active_balance_poll_0102 import ActualKRHardBalancePoll,CASE,canonical

class ActualKRHardResidual(ActualKRHardBalancePoll):
    def rows_for(self,shape):
        if shape!="residual7":return super().rows_for(shape)
        return tuple(k.CustodyRow(s,7,7) if s==self.target else k.CustodyRow(s,10,10) for s in self.h.symbols)
    def exact_residual_holdings(self):
        h=self.h;g=h.g;rows=self.current_rows
        with h.engine.connect() as db:
            actual=db.execute(sa.select(g.binding.c.symbol,g.binding.c.owner,g.binding.c.lifecycle,g.custody.c.holding).select_from(
                g.binding.join(g.custody,sa.and_(g.binding.c.market==g.custody.c.market,g.binding.c.account==g.custody.c.account,
                    g.binding.c.symbol==g.custody.c.symbol))).where(g.binding.c.market=="KR",g.binding.c.account==h.account,
                        g.binding.c.epoch==self.scope.epoch,g.binding.c.symbol.in_(h.symbols))).all()
        self.assertEqual(self.load,len(actual));self.assertEqual(set(h.symbols),{x.symbol for x in actual})
        self.assertTrue(all(x.owner=="PB1" and x.lifecycle=="cycle-"+x.symbol and x.holding==(7 if x.symbol==self.target else 10) for x in actual))
        proof=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,r.symbol,r.holding,r.orderable) for r in rows),
            ledger_rows=tuple(OwnershipWitness(self.scope,x.symbol,x.owner,x.lifecycle,x.holding) for x in actual),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(proof.account_proven);self.assertEqual(frozenset(h.symbols),proof.pb1_symbols)
        target=next(x for x in proof.proven if x.symbol==self.target)
        self.assertEqual(("cycle-"+self.target,7,7),(target.cycle_id,target.quantity,target.orderable));return proof
    def prior_action(self,key):
        a=self.h.g.actions
        with self.h.engine.connect() as db:return dict(db.execute(sa.select(a).where(a.c.action_key==key)).mappings().one())
    def applications_exact(self):
        with self.h.engine.connect() as db:return sorted((s,q,str(v)) for s,q,v in db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)))
    def test_actual_residual_hard_stop(self):
        self.assertEqual("lower_orderable",CASE);h=self.h;g=h.g;started=monotonic();self.initial()
        with ThreadPoolExecutor(max_workers=1,thread_name_prefix="residual-balance-source") as pool:
            fut,before,active,custody=self.begin_poll(pool,"orderable3");rr=self.end_poll(fut,before)
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(rr.outcomes)[self.target])
            self.assertEqual((10,3,False),tuple(self.custody()[self.target][k] for k in ("holding","orderable","uncertain")))
            proof=self.exact_holdings()
            self.push_target();old=self.finish_target();self.inspect(old,"KR_NATIVE_CUSTODY_CHANGED",qty=0,armed=False);self.assert_pristine(old["attempt"])
            self.bind_current(self.target,proof)
            self.push_target();first=self.finish_target();self.inspect(first,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=3,armed=True,dispatch="FAKE_ACK_LOST")
            self.assertEqual("SELL:HARD_STOP:FULL_EXIT",first["out"].identity.action)
            self.assertIsNone(first["out"].identity.action_instance)
            selected=dict(symbol=self.target,out=first["out"],attempt=first["attempt"],client=first["client"],qty=3)
            self.settle(selected,"0000000621")
            first_state=self.target_state(first["attempt"]);key=first["out"].identity.action_key;prior=self.prior_action(key)
            self.assertEqual((3,3,True),first_state["reservation"]);self.assertEqual(("FILLED",3,True),first_state["attempt"])
            self.assertEqual(("SATISFIED",3,3,0,None),first_state["action"]);self.assertEqual(2,first_state["receipts"]);self.assertTrue(first_state["ack"])
            local=self.custody()[self.target]
            self.assertEqual((7,True),(local["holding"],local["uncertain"]));self.assertIsNotNone(local["uncertain_reason"])
            self.assertEqual([("SELL",3,Decimal(282))],[(s,q,Decimal(v)) for s,q,v in self.applications_exact()])
            self.assertEqual((1,1,1,1,2,1,2),(h.count(g.actions),h.count(g.attempts),h.count(g.reservations),h.count(g.dispatch_journal),h.count(g.receipts),h.count(applications),h.count(evidence)))
            # Actual distinct later account source after the native terminal
            # fill, exactly matching current physical local residual7.
            self.set_now(h.t.now+timedelta(seconds=1))
            fut,before,active,_=self.begin_poll(pool,"residual7");rr=self.end_poll(fut,before)
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(rr.outcomes)[self.target])
            current=self.custody()[self.target]
            self.assertEqual((7,7,False,local["revision"]+1),(current["holding"],current["orderable"],current["uncertain"],current["revision"]))
            self.assertNotEqual(local["snapshot_id"],current["snapshot_id"]);self.assertEqual(dict(rr.snapshots)[self.target],current["snapshot_id"])
            self.assertEqual(rr.source_token,current["account_source_proof"]["source_token"])
            self.assertEqual(self.poll()["verified_source_digest"],current["account_source_proof"]["source_digest"])
            self.assertGreater(h.t.now,datetime_from(self.source_observations[0]["observed"]))
            proof=self.exact_residual_holdings();self.bind_current(self.target,proof);self.bind_current(self.sibling,proof)
            self.assertEqual(first_state,self.target_state(first["attempt"]));self.assertEqual(prior,self.prior_action(key))
            # Observe the exact ORIGINAL proposal and existing original
            # claim-acquire invocation, never replace or synthesize authority.
            props=[];claims=[];orig_propose=runtime_mod.propose_pb1_protection;orig_acquire=g.claims.acquire
            def observe_proposal(item,**kw):
                result=orig_propose(item,**kw)
                if item.event.symbol==self.target:
                    p=result.proof
                    props.append(dict(status=result.status,qty=None if p is None else p.qty,
                        holding=None if p is None else p.holding,orderable=None if p is None else p.orderable,
                        action=None if p is None else p.identity.action,key=None if p is None else p.identity.action_key,
                        instance=None if p is None else p.identity.action_instance))
                return result
            def observe_claim(identity,**kw):
                result=orig_acquire(identity,**kw)
                if identity.lifecycle_id=="cycle-"+self.target:
                    claims.append(dict(action=identity.action,key=identity.action_key,instance=identity.action_instance,
                        requested=kw["requested_qty"],acquired=result.acquired,reason=result.reason))
                return result
            with patch.object(runtime_mod,"propose_pb1_protection",side_effect=observe_proposal),patch.object(g.claims,"acquire",side_effect=observe_claim):
                self.push_target();residual=self.finish_target()
            self.assertEqual(1,len(props));self.assertEqual((7,7,7,"SELL:HARD_STOP:FULL_EXIT",key,None),
                tuple(props[0][k] for k in ("qty","holding","orderable","action","key","instance")))
            self.assertEqual(1,len(claims));self.assertEqual(("SELL:HARD_STOP:FULL_EXIT",key,None,7),
                tuple(claims[0][k] for k in ("action","key","instance","requested")))
            if claims[0]["acquired"]:
                # Do not manufacture a missing retry or force a new identity.
                # If exact original route actually permits residual, settle it.
                self.inspect(residual,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=7,armed=True,dispatch="FAKE_ACK_LOST")
                self.settle(dict(symbol=self.target,out=residual["out"],attempt=residual["attempt"],client=residual["client"],qty=7),"0000000622")
                residual_fake=1
            else:
                self.inspect(residual,"SEMANTIC_CLAIM_BLOCKED",qty=0,armed=False)
                self.assertEqual("action_not_retryable",claims[0]["reason"])
                self.assertEqual(dict(reservation=None,attempt=None,journal=None,ack=False,outcome=None,action=None,receipts=0),self.target_state(residual["attempt"]))
                self.assertEqual([first["attempt"]],self.target_fake.requests)
                self.assertEqual(first_state,self.target_state(first["attempt"]))
                after=self.prior_action(key)
                self.assertEqual({k:v for k,v in prior.items() if k not in ("claim_conflicts","updated_at")},
                    {k:v for k,v in after.items() if k not in ("claim_conflicts","updated_at")})
                self.assertIn(after["claim_conflicts"]-prior["claim_conflicts"],(0,1))
                self.assertEqual(current,self.custody()[self.target])
                event=h.event_row(residual["claim"]);self.assertEqual(("NO_ORDER","SEMANTIC_CLAIM_BLOCKED"),(event["state"],event["no_order_reason"]))
                self.assertEqual((1,1,1,1,2,1,2),(h.count(g.actions),h.count(g.attempts),h.count(g.reservations),h.count(g.dispatch_journal),h.count(g.receipts),h.count(applications),h.count(evidence)))
                residual_fake=0
        sibling=self.sibling_send();self.settle(sibling,"0000000623")
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual(0,self.custody()[self.sibling]["holding"]);self.assertEqual(0 if residual_fake else 7,self.custody()[self.target]["holding"])
        self.assertEqual([("SELL",3,Decimal(282)),("SELL",10,Decimal(940))] if not residual_fake else
            [("SELL",3,Decimal(282)),("SELL",7,Decimal(658)),("SELL",10,Decimal(940))],
            sorted((s,q,Decimal(v)) for s,q,v in self.applications_exact()))
        self.assertEqual(4+2*residual_fake,h.count(evidence));self.assertEqual(4+2*residual_fake,h.count(g.receipts))
        self.assertEqual(8,len(self.entry_rows()));self.assertEqual(1,len(self.callbacks));self.assertEqual(16,len(self.http))
        final=self.prior_action(key)
        print("KR_HARD_RESIDUAL "+canonical(dict(holds=self.load,candidates=len(self.source.health()),
            source_observations=self.source_observations,first_fake=1,first_terminal=(3,3,True),first_action=first_state["action"],
            first_local=(local["holding"],local["orderable"],local["uncertain"]),residual_current=(current["holding"],current["orderable"],current["uncertain"]),
            actual_proposal=props[0],actual_claim=claims[0],residual_status=residual["out"].status,residual_fake=residual_fake,
            prior_action_state=prior["action_state"],prior_target=prior["target_qty"],prior_cumulative=prior["cumulative_filled_qty"],
            prior_remaining=prior["remaining_target_qty"],final_conflict_delta=final["claim_conflicts"]-prior["claim_conflicts"],
            final_target_holding=self.custody()[self.target]["holding"],sibling_fake=1,economics=self.applications_exact(),
            sibling_postfake_ms=h.signal_ms[-1],whole_ms=(monotonic()-started)*1000,actual_orders=0,source_auth=False,production=False)))

def datetime_from(s):
    from datetime import datetime
    return datetime.fromisoformat(s)
