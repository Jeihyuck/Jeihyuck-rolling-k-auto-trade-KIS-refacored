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


class USLatestRosterFence(PreparedCoverage):
    def test_original_complete_roster(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["US_LATEST_ROSTER_MODE"];phase=os.environ["US_LATEST_ROSTER_PHASE"]
        assert mode in ("same","orderable-lower","holding-lower","zero","omitted","unrelated-lower","within-bound")
        candidate=os.environ["US_LATEST_ROSTER_ARM"]=="candidate"
        lower=mode in ("orderable-lower","holding-lower","zero")
        assert phase in ("reserve","arm","send","after-handoff")
        c=self.start(n);rt=c.runtime;assert c.engine.dialect.name=="postgresql"
        c.prove_current_protection();assert c.proof_source_calls==1
        assert len(c.protection_snaps)==n
        candidates=native_candidates(c);entry=self.claim(eight=True)
        old=dict(c.protection_snaps);first,last=c.held[0],c.held[-1];other=c.held[1]
        expected_native={s:(10,10) for s in c.held}
        if mode=="orderable-lower":expected_native[last]=(10,3)
        elif mode=="holding-lower":expected_native[last]=(3,3)
        elif mode=="zero":expected_native[last]=(0,0)
        elif mode=="within-bound":expected_native[last]=(12,12)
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
            denied=(phase=="after-handoff" and (lower or mode=="within-bound")) or (candidate and lower)
            if denied:
                if phase=="after-handoff":
                    assert rs=="CUSTODY_UNPROVEN",rs
                    assert arm(target) is None;ars="NOT_ARMED";ds="NO_TRANSPORT"
                    if mode=="orderable-lower":
                        exact=dict(target,snapshot=available[last])
                        new_snapshot_denial=reserve(exact)
                        assert new_snapshot_denial=="INSUFFICIENT_UNRESERVED_CUSTODY",new_snapshot_denial
                        assert arm(exact) is None
                elif phase=="reserve":
                    assert rs=="US_LATEST_ROSTER_INSUFFICIENT_QTY",rs
                    assert arm(target) is None;ars="NOT_ARMED";ds="NO_TRANSPORT"
                elif phase=="arm":
                    assert rs=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
                    assert arm(target) is None;ars="NOT_ARMED";ds="NO_TRANSPORT"
                else:
                    assert rs=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED" and permit is not None;ars="ARMED"
                    ds=rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
                    assert ds=="FINAL_US_LATEST_ROSTER_INSUFFICIENT_QTY",ds
                    assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
                    assert arm(target) is None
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
        elif phase!="after-handoff" and not (candidate and lower and phase=="reserve"):
            assert outcomes[last]=="BALANCE_ACTIVE_ATTEMPT"
        elif mode in ("holding-lower","zero","within-bound"):
            assert outcomes[last]=="BROKER_LEDGER_HOLDING_MISMATCH"
        else:assert outcomes[last]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
        if mode=="unrelated-lower":assert outcomes[other]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
        assert fake.requests==(["healthy"] if denied else ["healthy","target"])
        assert self.cash(c)==base_cash and self.economic(c)==base_economic
        final_poll,final_inv=self.current_rows(c);assert final_poll["verified_token"]==new
        # Source refresh may update snapshots/orderable or explicitly fence
        # mismatched custody, but no fill or holding change is invented.
        assert all(r["holding"]==10 for r in final_inv.values())
        handed=phase=="after-handoff" or (candidate and lower and phase=="reserve")
        if handed and mode=="orderable-lower":
            assert final_inv[last]["orderable"]==3 and final_inv[last]["snapshot_id"]!=old[last]
        elif handed and mode in ("holding-lower","zero","within-bound"):
            assert final_inv[last]["uncertain"] and final_inv[last]["uncertain_reason"]=="CUSTODY_MISMATCH"
        elif mode=="omitted" or not handed:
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
                if p=="target" and denied and phase in ("reserve","after-handoff"):
                    assert r is None and t is None and j is None;continue
                assert (r["requested"],r["filled"],r["terminal"])==(10,0,False)
                assert not t["authoritative"] and t["cumulative_filled_qty"] is None
                a=db.execute(sa.select(c.g.actions).where(c.g.actions.c.action_key==r["action_key"])).mappings().one()
                assert a["active_attempt_id"]==p and a["target_qty"]==10 and r["action_key"]==t["action_key"]
                if p=="target" and denied and phase=="arm":
                    assert t["attempt_state"]=="CREATED" and j is None
                    assert a["action_state"]=="IN_FLIGHT" and a["cumulative_filled_qty"]==0 and a["remaining_target_qty"]==10
                else:
                    assert t["attempt_state"]=="UNRESOLVED"
                    assert j["status"]==("POSSIBLE_SEND" if p=="target" and denied else "FAKE_ACK_LOST")
                    assert j["action_key"]==r["action_key"]
                    assert a["action_state"]=="UNCERTAIN" and a["cumulative_filled_qty"] is None and a["remaining_target_qty"] is None
        assert c.count(c.g.ack_bindings)==c.count(c.g.receipts)==0
        c.restart(c.holdings(),c.expected);rt=c.runtime
        assert self.durable(c)==retained and self.cash(c)==base_cash and self.economic(c)==base_economic
        if not denied or (denied and phase in ("arm","send")):assert arm(target) is None
        assert c.count(c.g.dispatch_journal)==len(fake.requests)+int(denied and phase=="send")
        print("US_LATEST_ROSTER_FENCE "+json.dumps(dict(n=n,mode=mode,phase=phase,test_arm=os.environ["US_LATEST_ROSTER_ARM"],
            candidates=len(candidates),source_callbacks=1,new_verified_explicit=expected_native.get(last),target_missing=last not in expected_native,
            old_local=[old_inv[last]["holding"],old_inv[last]["orderable"]],
            dispatched_local=[at_dispatch[last]["holding"],at_dispatch[last]["orderable"]],
            target_confirmed_quantity_contradiction=lower,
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

from dataclasses import replace
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.balance_custody_evidence import account_source_digest

class USLatestRosterFaults(USLatestRosterFence):
    def test_retained_source_states(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["US_LATEST_ROSTER_MODE"]
        candidate=os.environ["US_LATEST_ROSTER_ARM"]=="candidate"
        assert mode in ("failed-lower","active-lower","restored","omitted-replacement","bad-digest","foreign-digest",
            "future-clock","older-clock","duplicate-row","bool-qty","same-token-conflict","missing-poll","alias-omitted","within-six")
        c=self.start(n);rt=c.runtime;first,last=c.held[0],c.held[-1];calls=[]
        if mode=="within-six":
            initial=tuple(CustodyRow(s,10,6 if s==last else 10) for s in c.held)
            r=rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,c.account,c.now,initial))
            assert r.source_status=="BALANCE_SOURCE_VERIFIED";c.protection_snaps=dict(r.snapshots)
            hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,r.symbol,r.holding,r.orderable) for r in initial),
                ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in c.held),
                broker_snapshot_complete=True,ledger_scope_verified=True)
            assert not hp.blocked and any(p.symbol==last and p.orderable==6 for p in hp.proven)
            qty=6
        else:
            c.prove_current_protection();hp=c.holdings();qty=10
        old=dict(c.protection_snaps);old_poll,old_inv=self.current_rows(c)
        old_token=old_poll["verified_token"];cash=self.cash(c);econ=self.economic(c);assert not any(econ.values())
        # Exact actual current complete source publication (no per-symbol
        # handoff); local previous custody remains the original quantity.
        rows=tuple(CustodyRow(s,8 if mode=="within-six" and s==last else 10,
            6 if mode=="within-six" and s==last else 3 if s==last else 10) for s in c.held)
        def publish(rows,complete=True):
            def read(scope):
                calls.append((scope,complete));v=witness(scope,c.account,c.now,rows)
                return v if complete else replace(v,complete=False)
            return rt.poll_balance_source(read_balance=read)
        assert publish(rows).status=="BALANCE_SOURCE_VERIFIED"
        known,_=self.current_rows(c);assert known["verified_token"]!=old_token
        lower_token=known["verified_token"]
        future=None;release=Event();entered=Event()
        if mode=="active-lower":
            def read_wait(scope):
                calls.append((scope,False));entered.set();assert release.wait(5)
                return replace(witness(scope,c.account,c.now,rows),complete=False)
            pool=ThreadPoolExecutor(max_workers=1);future=pool.submit(rt.poll_balance_source,read_balance=read_wait)
            assert entered.wait(2)
            current,_=self.current_rows(c);assert current["active_token"] and current["verified_token"]==lower_token
        elif mode in ("failed-lower","restored"):
            assert publish(rows,False).status=="BALANCE_SOURCE_UNVERIFIED"
            current,_=self.current_rows(c);assert current["failures"]>0 and current["verified_token"]==lower_token
            if mode=="restored":
                c.now+=timedelta(seconds=5)
                assert publish(tuple(CustodyRow(s,10,10) for s in c.held)).status=="BALANCE_SOURCE_VERIFIED"
        elif mode=="omitted-replacement":
            assert publish(tuple(CustodyRow(s,10,10) for s in c.held if s!=last)).status=="BALANCE_SOURCE_VERIFIED"
        elif mode=="alias-omitted":
            assert publish(tuple(CustodyRow(s.lower() if s==last else s,10,3 if s==last else 10) for s in c.held)).status=="BALANCE_SOURCE_VERIFIED"
        elif mode not in ("within-six",):
            # Explicitly adverse isolated stored evidence, not a verified
            # new source. Keep the original old proof under original rules.
            row=known;roster=dict(row["verified_roster"]);raw=[list(x) for x in roster["rows"]]
            token=row["verified_token"]
            if mode=="same-token-conflict":token=old_token
            if mode=="duplicate-row":raw.append(list(raw[-1]))
            if mode=="bool-qty":raw[-1][2]=True
            if mode=="future-clock":roster["observed"]=(c.now+timedelta(seconds=1)).isoformat()
            if mode=="older-clock":roster["observed"]=(c.now-timedelta(seconds=1)).isoformat()
            roster["rows"]=raw;roster["rows_sha256"]=balance_rows_digest(tuple(CustodyRow(*x) for x in raw))
            scope=replace(c.us,epoch="foreign") if mode=="foreign-digest" else c.us
            digest=account_source_digest(scope,1,token,roster["observed"],roster["rows_sha256"])
            if mode=="bad-digest":digest="f"*64
            key=dict(market="US",account=c.account);poll=c.g.balance_poll_state
            with c.engine.begin() as db:
                assert c.g._locked(db,c.g.writer,key,"term")["term"]==1
                assert c.g._locked(db,poll,key,"failures")["verified_token"]==lower_token
                if mode=="missing-poll":db.execute(poll.delete().where(c.g._where(poll,key)))
                else:db.execute(poll.update().where(c.g._where(poll,key)).values(verified_token=token,verified_source_digest=digest,verified_roster=roster))
        fake=FakeTransport("lost_ack");out={}
        try:
            for symbol,attempt in ((first,"healthy"),(last,"target")):
                q0,args=hard_fixture(c.us,93,symbol=symbol,cycle="cycle-"+symbol,qty=10,orderable=qty if symbol==last else 10)
                q=c.native_quote(symbol,93);args.pop("now");args["holdings"]=hp
                assert rt.offer_quote(q)==("QUEUED",)
                claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim;assert claim.item.event.symbol==symbol
                from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
                proposed=evaluate_us_hard_stop(claim.item,**args,now=c.now)
                assert proposed.sell_qty==(qty if symbol==last else 10)
                ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
                kw=dict(identity=ident,symbol=symbol,attempt_id=attempt,writer_term=1,custody_snapshot_id=old[symbol],verified_fresh_quote=True)
                r=rt.reserve_hard_stop(claim,**args,identity=ident,attempt_id=attempt,client_order_key=attempt,writer_term=1,
                    custody_snapshot_id=old[symbol],verified_fresh_custody=True)
                denied=candidate and symbol==last and mode in ("failed-lower","active-lower")
                if denied:
                    assert r.status=="US_LATEST_ROSTER_INSUFFICIENT_QTY"
                    assert rt.arm_sell(**kw) is None
                    out[symbol]=dict(result=r.status,requested=proposed.sell_qty,fake=False)
                else:
                    assert r.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",r.status
                    permit=rt.arm_sell(**kw);assert permit is not None
                    assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="FAKE_ACK_LOST"
                    assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
                    out[symbol]=dict(result=r.status,requested=proposed.sell_qty,fake=True)
        finally:
            if future is not None:
                release.set();assert future.result(timeout=5).status=="BALANCE_SOURCE_UNVERIFIED";pool.shutdown()
        with c.engine.connect() as db:
            rr=db.execute(sa.select(c.g.reservations)).mappings().all()
            assert len(rr)==len(fake.requests)
            assert all(r["requested"]==out[r["symbol"]]["requested"] and r["filled"]==0 and not r["terminal"] for r in rr)
        assert self.cash(c)==cash and self.economic(c)==econ
        # Missing poll test is isolated intentionally corrupted; no new
        # repair performed and old local custody remains byte-equivalent.
        with c.engine.connect() as db:
            inv=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,
                c.g.custody.c.symbol.in_(c.held))).mappings().all()
        assert {x["symbol"]:dict(x) for x in inv}==old_inv
        print("US_LATEST_ROSTER_STATE "+json.dumps(dict(n=n,mode=mode,test_arm=os.environ["US_LATEST_ROSTER_ARM"],
            target=out[last],healthy=out[first],source_calls=len(calls),fake=len(fake.requests),duplicate=0,ack=0,receipt=0,econ=0,auth=False)),flush=True)

    def test_writer_race(self):
        from threading import local
        from time import perf_counter,sleep
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);c=self.start(n);rt=c.runtime
        c.prove_current_protection();first,last=c.held[0],c.held[-1]
        q,args=hard_fixture(c.us,93,symbol=last,cycle="cycle-"+last)
        q=c.native_quote(last,93);args.pop("now");args["holdings"]=c.holdings()
        assert rt.offer_quote(q)==("QUEUED",)
        claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim;assert claim.item.event.symbol==last
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+last,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        assert rt.reserve_hard_stop(claim,**args,identity=ident,attempt_id="race",client_order_key="race",writer_term=1,
            custody_snapshot_id=c.protection_snaps[last],verified_fresh_custody=True).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
        kw=dict(identity=ident,symbol=last,attempt_id="race",writer_term=1,custody_snapshot_id=c.protection_snaps[last],verified_fresh_quote=True)
        permit=rt.arm_sell(**kw);assert permit is not None
        cash=self.cash(c);econ=self.economic(c);assert not any(econ.values())
        entered,release,source_entered=Event(),Event(),Event();fake=FakeTransport("lost_ack",entered=entered,release=release)
        tls=local();pids={};seen={r:Event() for r in ("send","poll")}
        def trace(conn,cur,stmt,params,ctx,many):
            role=getattr(tls,"role",None)
            if role in seen and c.g.writer.name in stmt and "FOR UPDATE" in stmt.upper():
                pids[role]=conn.connection.driver_connection.get_backend_pid();seen[role].set()
        def run(role,fn):
            tls.role=role
            try:return fn()
            finally:tls.role=None
        def source(scope):
            source_entered.set()
            return witness(scope,c.account,c.now,tuple(CustodyRow(s,10,3 if s==last else 10) for s in c.held))
        sa.event.listen(c.engine,"before_cursor_execute",trace)
        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                send=pool.submit(run,"send",lambda:rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                try:
                    assert entered.wait(2) and seen["send"].is_set() and fake.requests==["race"]
                    poll=pool.submit(run,"poll",lambda:rt.poll_balance_source(read_balance=source))
                    assert seen["poll"].wait(2)
                    deadline=perf_counter()+1;edge=False
                    while perf_counter()<deadline:
                        with c.engine.connect() as db:
                            r=db.execute(sa.text("select wait_event_type,pg_blocking_pids(pid) from pg_stat_activity where pid=:pid"),{"pid":pids["poll"]}).one_or_none()
                        if r and r[0]=="Lock" and pids["send"] in r[1]:edge=True;break
                        sleep(.005)
                    assert edge and not source_entered.is_set() and not poll.done()
                finally:release.set()
                assert send.result(timeout=3)=="FAKE_ACK_LOST"
                assert poll.result(timeout=3).status=="BALANCE_SOURCE_VERIFIED" and source_entered.is_set()
        finally:sa.event.remove(c.engine,"before_cursor_execute",trace)
        assert fake.requests==["race"] and rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
        assert rt.arm_sell(**kw) is None
        assert self.cash(c)==cash and self.economic(c)==econ
        with c.engine.connect() as db:
            j=db.execute(sa.select(c.g.dispatch_journal).where(c.g.dispatch_journal.c.attempt_id=="race")).mappings().one()
            assert j["status"]=="FAKE_ACK_LOST"
        print("US_LATEST_ROSTER_WRITER_RACE "+json.dumps(dict(n=n,old_callback_before_new_source=True,pg_writer_edge=True,
            fake=1,duplicate=0,ack=0,receipt=0,econ=0,auth=False)),flush=True)

from test_account_custody_generation_handoff_0102 import BalanceGeneration
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from time import thread_time_ns
from collections import Counter
from contextlib import ExitStack

class USLatestRosterCost(BalanceGeneration):
    def start(self,n=5):
        c=super().start(n);self.cost_sql=Counter()
        def trace(db,cur,stmt,params,ctx,many):
            t=stmt.upper();self.cost_sql["sql"]+=1
            self.cost_sql["lock"]+=int("FOR UPDATE" in t)
            self.cost_sql["dml"]+=int(stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")))
        def checkout(*args):self.cost_sql["checkout"]+=1
        sa.event.listen(c.engine,"before_cursor_execute",trace);sa.event.listen(c.engine,"checkout",checkout)
        self.addCleanup(lambda:sa.event.remove(c.engine,"checkout",checkout))
        self.addCleanup(lambda:sa.event.remove(c.engine,"before_cursor_execute",trace))
        return c
    def test_cost(self):
        samples={}
        with ExitStack() as stack:
            for name in ("reserve_hard_stop","arm_sell","dispatch_sell_fake"):
                fn=getattr(IsolatedUSSessionRuntime,name)
                def timed(obj,*a,_fn=fn,_name=name,**kw):
                    t=perf_counter_ns();cpu=thread_time_ns();status="EXCEPTION"
                    try:
                        r=_fn(obj,*a,**kw)
                        status=r.status if hasattr(r,"status") else r if isinstance(r,str) else "ARMED" if r is not None else "DENIED"
                        return r
                    finally:
                        samples.setdefault(_name,[]).append(dict(status=status,wall=(perf_counter_ns()-t)/1e6,cpu=(thread_time_ns()-cpu)/1e6))
                stack.enter_context(patch.object(IsolatedUSSessionRuntime,name,timed))
            self.test_handoff()
        assert len(samples["reserve_hard_stop"])==len(samples["arm_sell"])==1 and len(samples["dispatch_sell_fake"])==2
        assert samples["reserve_hard_stop"][0]["status"]=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
        assert samples["arm_sell"][0]["status"]=="ARMED"
        assert [r["status"] for r in samples["dispatch_sell_fake"]]==["FAKE_ACK_LOST","PERMIT_INVALID_OR_SPENT"]
        print("US_LATEST_ROSTER_COST "+json.dumps(dict(n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]),mode=os.environ["KRUS_BALANCE_HANDOFF_MODE"],
            slot=int(os.environ["KRUS_BALANCE_HANDOFF_SLOT"]),arm=os.environ["US_LATEST_ROSTER_ARM"],samples=samples,sql=dict(self.cost_sql))),flush=True)

class USLatestRosterFinalBoundary(USLatestRosterFence):
    def test_after_roster_proof(self):
        from trader.compact_core_v4 import us_latest_roster_quantity as mod
        from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);phase=os.environ["US_LATEST_ROSTER_PHASE"]
        source_mode=os.environ["US_LATEST_ROSTER_MODE"];fault=os.environ["US_LATEST_ROSTER_FAULT"]
        fixed=os.environ["US_LATEST_ROSTER_ARM"]=="candidate"
        assert phase in ("arm","send") and source_mode in ("same","omitted") and fault in ("time","owner","session")
        c=self.start(n);rt=c.runtime;last=c.held[-1]
        if fault=="session":c.now=rt._protection_gate.window.hard_end-timedelta(seconds=18)
        assert rt._protection_gate.allows(c.us,entry=False)
        rows=tuple(CustodyRow(s,10,10) for s in c.held)
        original=rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,c.account,c.now,rows))
        assert original.source_status=="BALANCE_SOURCE_VERIFIED";c.protection_snaps=dict(original.snapshots)
        old_poll,_=self.current_rows(c)
        _,args=hard_fixture(c.us,93,symbol=last,cycle="cycle-"+last)
        quote=c.native_quote(last,93);args.pop("now");args["holdings"]=c.holdings()
        assert args["max_quote_age"]==timedelta(seconds=5)
        assert rt.offer_quote(quote)==("QUEUED",)
        claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim;assert claim.item.event.symbol==last
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+last,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        assert rt.reserve_hard_stop(claim,**args,identity=ident,attempt_id="boundary",client_order_key="boundary",writer_term=1,
            custody_snapshot_id=c.protection_snaps[last],verified_fresh_custody=True).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
        kw=dict(identity=ident,symbol=last,attempt_id="boundary",writer_term=1,custody_snapshot_id=c.protection_snaps[last],verified_fresh_quote=True)
        permit=rt.arm_sell(**kw) if phase=="send" else None
        if phase=="send":assert permit is not None
        selected=tuple(r for r in rows if source_mode=="same" or r.symbol!=last)
        assert rt.poll_balance_source(read_balance=lambda scope:witness(scope,c.account,c.now,selected)).status=="BALANCE_SOURCE_VERIFIED"
        new_poll,inv=self.current_rows(c);assert new_poll["verified_token"]!=old_poll["verified_token"]
        assert inv[last]["account_source_proof"]["source_token"]==old_poll["verified_token"]
        cash=self.cash(c);econ=self.economic(c);assert not any(econ.values())
        calls=[];before=c.now;old_owner=c.proof_owner
        original_helper=mod.verified_latest_quantity_lower
        def delayed(custody,scope,term,requested,clock):
            result=original_helper(custody,scope,term,requested,clock)
            assert result is False and requested==10
            calls.append(fault)
            if fault=="time":
                c.now+=timedelta(seconds=6)
                assert c.now-quote.event.observed_at>args["max_quote_age"] and rt._protection_gate.allows(c.us,entry=False)
            elif fault=="session":
                c.now+=timedelta(seconds=4)
                assert c.now-quote.event.observed_at<=args["max_quote_age"] and not rt._protection_gate.allows(c.us,entry=False)
            else:
                assert c.proof_gate.quarantine(old_owner)
                new=WSOwner(c.us,old_owner.source_id,old_owner.generation+"-successor",old_owner.term+1)
                assert c.proof_gate.acquire(new,phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
                assert rt._native_quote_fence.bind(c.proof_gate,new)
                assert not rt._native_quote_fence.current(quote.event)
            assert c.now-before<timedelta(seconds=30)
            return result
        fake=FakeTransport("lost_ack")
        with patch.object(mod,"verified_latest_quantity_lower",delayed):
            if phase=="arm":
                p=rt.arm_sell(**kw);assert (p is None)==fixed
                status="NOT_ARMED" if p is None else "STALE_ARMED"
            else:
                status=rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)
                expected=("FINAL_US_SESSION_FENCED" if fault=="session" else "FINAL_NATIVE_QUOTE_FENCED") if fixed else "FAKE_ACK_LOST"
                assert status==expected,(fault,status,expected)
                assert rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
        assert calls==[fault] and fake.requests==([] if fixed or phase=="arm" else ["boundary"])
        with c.engine.connect() as db:
            a=db.execute(sa.select(c.g.actions).where(c.g.actions.c.action_key==ident.action_key)).mappings().one()
            t=db.execute(sa.select(c.g.attempts).where(c.g.attempts.c.attempt_id=="boundary")).mappings().one()
            j=db.execute(sa.select(c.g.dispatch_journal).where(c.g.dispatch_journal.c.attempt_id=="boundary")).mappings().one_or_none()
            if fixed and phase=="arm":
                assert j is None and t["attempt_state"]=="CREATED" and a["action_state"]=="IN_FLIGHT" and a["active_attempt_id"]=="boundary"
            else:
                assert t["attempt_state"]=="UNRESOLVED" and t["cumulative_filled_qty"] is None
                assert a["action_state"]=="UNCERTAIN" and a["cumulative_filled_qty"] is None and a["remaining_target_qty"] is None
                assert j["status"]==("FAKE_ACK_LOST" if not fixed and phase=="send" else "POSSIBLE_SEND")
            r=db.execute(sa.select(c.g.reservations).where(c.g.reservations.c.attempt_id=="boundary")).mappings().one()
            assert (r["requested"],r["filled"],r["terminal"])==(10,0,False)
        assert self.cash(c)==cash and self.economic(c)==econ
        print("US_LATEST_ROSTER_FINAL_BOUNDARY "+json.dumps(dict(n=n,phase=phase,fault=fault,source=source_mode,
            test_arm=os.environ["US_LATEST_ROSTER_ARM"],status=status,fake=len(fake.requests),
            ack=0,receipt=0,econ=0,auth=False)),flush=True)
