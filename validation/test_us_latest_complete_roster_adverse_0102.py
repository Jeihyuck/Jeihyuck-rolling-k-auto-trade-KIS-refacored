"""Exact approved US lower/omitted complete balance vs existing ordinary hard
stop before/after per-symbol handoff. Isolated native-shaped source, PG and
fake only. No ACK, fill, inference of broker reality or operating recovery.
"""
import os,json,unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from time import perf_counter_ns
from datetime import timedelta
from unittest.mock import patch
import sqlalchemy as sa
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture
from test_balance_poll import witness
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
def native_candidates(c):
    # Exact original prepared selection and eight distinct candidate inputs;
    # actual native dual-clock WS ingress, original timing and frozen policy.
    selected=c.snapshot.selection
    symbols=tuple(sorted(c.runtime._workset.entry_candidates))
    assert len(symbols)==8
    seen={}
    for symbol in symbols:
        item,q,now,_=build(c.us,38,symbol=symbol)
        assert now==c.now
        if symbol==c.symbol:q=c.inputs["quote"]
        else:q=c.native_quote(symbol,q.last,bid=q.bid,ask=q.ask)
        row=next(x for x in selected.pool.rows if x.symbol==symbol)
        policy=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=symbol,atr_pct=row.value,
            atr_status=row.status,rank_final30=selected.final_symbols.index(symbol)+1))
        timing=evaluate_us_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",prep=PREP,
            thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        reason,qty,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=symbol,style="ENTRY_PULLBACK",
            now=now,final_qty=2,**policy)
        seen[symbol]=dict(timing=timing["state"],reason=reason,qty=qty)
        assert timing["state"]=="READY" and reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED" and admission is not None
    return seen


class USLatestRosterBaseline(PreparedCoverage):
    def test_original_complete_roster(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["US_LATEST_ROSTER_MODE"];phase=os.environ["US_LATEST_ROSTER_PHASE"]
        assert mode in ("same","orderable-lower","holding-lower","omitted","unrelated-lower")
        assert phase in ("reserve","arm","send","after-handoff")
        c=self.start(n);rt=c.runtime;assert c.engine.dialect.name=="postgresql"
        c.prove_current_protection();assert c.proof_source_calls==1
        assert len(c.protection_snaps)==n
        candidates=native_candidates(c);entry=self.claim(eight=True)
        old=dict(c.protection_snaps);first,last=c.held[0],c.held[-1];other=c.held[1]
        expected_native={s:(10,10) for s in c.held}
        if mode=="orderable-lower":expected_native[last]=(10,3)
        elif mode=="holding-lower":expected_native[last]=(3,3)
        elif mode=="omitted":del expected_native[last]
        elif mode=="unrelated-lower":expected_native[other]=(10,3)
        rows=tuple(CustodyRow(s,*v) for s,v in expected_native.items())
        old_poll,old_inv=self.current_rows(c)
        assert old_poll["active_token"] is None and old_poll["failures"]==0
        old_token=old_poll["verified_token"];assert old_token
        assert all(r["snapshot_id"]==old[s] and r["holding"]==r["orderable"]==10 and r["account_source_proof"]["source_token"]==old_token for s,r in old_inv.items())
        base_cash=self.cash(c);base_economic=self.economic(c);assert all(not r for r in base_economic.values())
        calls=[];handoffs=[];times={};t0=perf_counter_ns();fake=FakeTransport("lost_ack")
        def ms():return (perf_counter_ns()-t0)/1e6
        def read(scope):
            assert scope==c.us;calls.append(scope);v=witness(scope,c.account,c.now,rows)
            assert v.rows_sha256==balance_rows_digest(rows) and v.complete and v.all_exchanges and v.authoritative
            times["source_return_ms"]=ms();return v
        def proposal(s,attempt,snapshot):
            _,args=hard_fixture(c.us,93,symbol=s,cycle="cycle-"+s)
            q=c.native_quote(s,93);args.pop("now");args["holdings"]=c.holdings()
            assert rt.offer_quote(q)==("QUEUED",)
            claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim;assert claim.item.event.symbol==s
            from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
            hard=evaluate_us_hard_stop(claim.item,**args,now=c.now)
            assert hard.sell_qty==10
            ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+s,
                "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
            return dict(claim=claim,args=args,identity=ident,attempt=attempt,symbol=s,snapshot=snapshot)
        def reserve(p):
            x=rt.reserve_hard_stop(p["claim"],**p["args"],identity=p["identity"],attempt_id=p["attempt"],
                client_order_key=p["attempt"],writer_term=1,custody_snapshot_id=p["snapshot"],verified_fresh_custody=True)
            return x.status
        def arm(p):
            return rt.arm_sell(identity=p["identity"],symbol=p["symbol"],attempt_id=p["attempt"],writer_term=1,
                custody_snapshot_id=p["snapshot"],verified_fresh_quote=True)
        def send(p,permit):
            assert permit is not None
            result=rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
            assert result=="FAKE_ACK_LOST"
            assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
            assert arm(p) is None
            return result
        target=None;permit=None;rs=ars=ds=None;new_snapshot_denial=None
        if phase in ("arm","send"):
            target=proposal(last,"target",old[last]);rs=reserve(target);assert rs=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
            if phase=="send":
                permit=arm(target);assert permit is not None;ars="ARMED"
                with c.engine.connect() as db:
                    assert db.execute(sa.select(c.g.dispatch_journal.c.status).where(c.g.dispatch_journal.c.attempt_id=="target")).scalar_one()=="POSSIBLE_SEND"
        first_done,release=Event(),Event();original=rt._custody_refresh.refresh
        if phase=="after-handoff":release.set()
        def wrapped(*a,**kw):
            out=original(*a,**kw);handoffs.append((kw["symbol"],out,kw["new_snapshot_id"]))
            if len(handoffs)==1:
                first_done.set();assert release.wait(5)
            return out
        def source_snapshot():
            poll,inv=self.current_rows(c);new=poll["verified_token"]
            assert new!=old_token and poll["active_token"] is None and poll["failures"]==0
            roster=poll["verified_roster"]
            assert roster["rows"]==[[s,*v] for s,v in expected_native.items()]
            assert roster["rows_sha256"]==balance_rows_digest(rows)
            from trader.compact_core_v4.balance_custody_evidence import account_source_digest
            assert poll["verified_source_digest"]==account_source_digest(c.us,1,new,roster["observed"],roster["rows_sha256"])
            return new,inv
        def exercise(available):
            nonlocal target,permit,rs,ars,ds,new_snapshot_denial
            new,inventory=source_snapshot()
            assert inventory[first]["account_source_proof"]["source_token"]==new
            if phase!="after-handoff":
                assert inventory[last]==old_inv[last] and len(handoffs)==1
            self.deny(entry)
            # Independent healthy symbol using the newly installed exact
            # current snapshot; actual native hard stop and fake only.
            sibling=proposal(first,"healthy",available[first])
            assert reserve(sibling)=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
            assert send(sibling,arm(sibling))=="FAKE_ACK_LOST"
            # Existing US old source proof for target during current source
            # handoff. After successful handoff, old proof is deliberately
            # tested only against lower explicit native source; unchanged
            # targets use current snapshot (no artificial stale control).
            if target is None:
                snap=(available[last] if phase=="after-handoff" and mode in ("same","unrelated-lower") else old[last])
                target=proposal(last,"target",snap)
                rs=reserve(target)
            denied=phase=="after-handoff" and mode in ("orderable-lower","holding-lower")
            if denied:
                assert rs=="CUSTODY_UNPROVEN",rs
                assert arm(target) is None;ars="NOT_ARMED";ds="NO_TRANSPORT"
                if mode=="orderable-lower":
                    exact=dict(target,snapshot=available[last])
                    new_snapshot_denial=reserve(exact)
                    assert new_snapshot_denial=="INSUFFICIENT_UNRESERVED_CUSTODY",new_snapshot_denial
                    assert arm(exact) is None
            else:
                assert rs=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rs
                if permit is None:permit=arm(target)
                assert permit is not None;ars="ARMED"
                ds=send(target,permit)
            assert self.cash(c)==base_cash and self.economic(c)==base_economic
            return denied,new,inventory
        with patch.object(rt._custody_refresh,"refresh",wrapped),ThreadPoolExecutor(max_workers=1) as pool:
            work=pool.submit(rt.refresh_pb1_balance_source,read_balance=read)
            try:
                assert first_done.wait(2)
                if phase=="after-handoff":
                    result=work.result(timeout=5)
                    denied,new,at_dispatch=exercise(dict(result.snapshots))
                else:
                    denied,new,at_dispatch=exercise({first:handoffs[0][2]})
                    assert not work.done()
            finally:release.set()
            result=work.result(timeout=5)
        assert calls==[c.us] and result.source_status=="BALANCE_SOURCE_VERIFIED"
        outcomes=dict(result.outcomes);assert len(outcomes)==n
        if mode=="omitted":assert outcomes[last]=="BALANCE_SYMBOL_MISSING"
        elif phase!="after-handoff":assert outcomes[last]=="BALANCE_ACTIVE_ATTEMPT"
        elif mode=="holding-lower":assert outcomes[last]=="BROKER_LEDGER_HOLDING_MISMATCH"
        else:assert outcomes[last]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
        if mode=="unrelated-lower":assert outcomes[other]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
        assert fake.requests==(["healthy"] if denied else ["healthy","target"])
        assert self.cash(c)==base_cash and self.economic(c)==base_economic
        final_poll,final_inv=self.current_rows(c);assert final_poll["verified_token"]==new
        # Source refresh may update snapshots/orderable or explicitly fence
        # mismatched custody, but no fill or holding change is invented.
        assert all(r["holding"]==10 for r in final_inv.values())
        if phase=="after-handoff" and mode=="orderable-lower":
            assert final_inv[last]["orderable"]==3 and final_inv[last]["snapshot_id"]!=old[last]
        elif phase=="after-handoff" and mode=="holding-lower":
            assert final_inv[last]["uncertain"] and final_inv[last]["uncertain_reason"]=="CUSTODY_MISMATCH"
        elif mode=="omitted" or phase!="after-handoff":
            assert final_inv[last]==old_inv[last]
        else:assert final_inv[last]["orderable"]==10 and final_inv[last]["snapshot_id"]!=old[last]
        if mode=="unrelated-lower":assert final_inv[other]["orderable"]==3
        self.deny(entry)
        retained=self.durable(c)
        with c.engine.connect() as db:
            for p in ("healthy","target"):
                r=db.execute(sa.select(c.g.reservations).where(c.g.reservations.c.attempt_id==p)).mappings().one_or_none()
                t=db.execute(sa.select(c.g.attempts).where(c.g.attempts.c.attempt_id==p)).mappings().one_or_none()
                j=db.execute(sa.select(c.g.dispatch_journal).where(c.g.dispatch_journal.c.attempt_id==p)).mappings().one_or_none()
                if p=="target" and denied:assert r is None and t is None and j is None;continue
                assert (r["requested"],r["filled"],r["terminal"])==(10,0,False)
                assert t["attempt_state"]=="UNRESOLVED" and not t["authoritative"] and t["cumulative_filled_qty"] is None
                assert j["status"]=="FAKE_ACK_LOST" and j["action_key"]==r["action_key"]==t["action_key"]
                a=db.execute(sa.select(c.g.actions).where(c.g.actions.c.action_key==r["action_key"])).mappings().one()
                assert a["action_state"]=="UNCERTAIN" and a["active_attempt_id"]==p and a["target_qty"]==10
                assert a["cumulative_filled_qty"] is None and a["remaining_target_qty"] is None
        assert c.count(c.g.ack_bindings)==c.count(c.g.receipts)==0
        c.restart(c.holdings(),c.expected);rt=c.runtime
        assert self.durable(c)==retained and self.cash(c)==base_cash and self.economic(c)==base_economic
        if not denied:assert arm(target) is None
        assert c.count(c.g.dispatch_journal)==len(fake.requests)
        print("US_LATEST_ROSTER_BASELINE "+json.dumps(dict(n=n,mode=mode,phase=phase,
            candidates=len(candidates),source_callbacks=1,new_verified_explicit=expected_native.get(last),target_missing=last not in expected_native,
            old_local=[old_inv[last]["holding"],old_inv[last]["orderable"]],
            dispatched_local=[at_dispatch[last]["holding"],at_dispatch[last]["orderable"]],
            target_confirmed_quantity_contradiction=mode in ("orderable-lower","holding-lower"),
            target_old_source=at_dispatch[last]["account_source_proof"]["source_token"]==old_token,
            reserve=rs,arm=ars,dispatch=ds,after_new_snapshot_denial=new_snapshot_denial,target_fake=int(not denied),healthy_fake=1,duplicate=0,ack=0,receipt=0,economic_applied=0,
            source_handoff=outcomes[last],final_local=[final_inv[last]["holding"],final_inv[last]["orderable"]],
            final_uncertain=final_inv[last]["uncertain"],cash_unchanged=True,reopen_exact=True,auth=False,elapsed_ms=ms())),flush=True)
    def current_rows(self,c):
        with c.engine.connect() as db:
            p=db.execute(sa.select(c.g.balance_poll_state).where(c.g.balance_poll_state.c.market=="US",c.g.balance_poll_state.c.account==c.account)).mappings().one()
            inv=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol.in_(c.held))).mappings().all()
        assert len(inv)==len(c.held);return dict(p),{x["symbol"]:dict(x) for x in inv}
    def cash(self,c):
        with c.engine.connect() as db:return [dict(r) for r in db.execute(sa.select(c.buy.cash)).mappings().all()]
    def economic(self,c):
        with c.engine.connect() as db:
            return {t.name:[dict(r) for r in db.execute(sa.select(t)).mappings().all()] for t in (applications,evidence,c.g.ack_bindings,c.g.receipts)}
    def durable(self,c):
        with c.engine.connect() as db:
            tables=(c.g.actions,c.g.attempts,c.g.reservations,c.g.dispatch_journal,c.g.ack_bindings,c.g.receipts,
                c.g.custody,c.g.balance_poll_state,c.buy.cash,c.buy.reserved,applications,evidence,c.runtime._inbox.events,
                c.runtime._sell.outcomes)
            # Each row content exactly, deterministic canonical sort of
            # repr only for comparison, no mutation of rows or evidence.
            return {t.name:sorted((dict(r) for r in db.execute(sa.select(t)).mappings().all()),key=repr) for t in tables}
