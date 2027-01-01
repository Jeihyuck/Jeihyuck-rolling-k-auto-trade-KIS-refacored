"""Current approved prepared BUY physical callback vs native receipt ingestion
and independent PB1 protection. Controlled isolated PostgreSQL, no live KIS.
"""
from concurrent.futures import ThreadPoolExecutor
from threading import Event,local
from datetime import timedelta
from decimal import Decimal
from time import perf_counter,sleep
from dataclasses import replace
import json,os,sys
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from test_us_session_runtime import ack,receipt
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture

def guard(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"

def ms(t):return (perf_counter()-t)*1000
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

def lifecycle(n,blocked):
    p=PreparedCoverage("test_takeover_does_not_race_fake_transport_or_lock_quote_lane")
    c=p.start(n)
    try:
        assert c.engine.dialect.name=="postgresql"
        rt=c.runtime;whole=perf_counter()
        c.prove_current_protection()
        assert c.proof_source_calls==1 and len(c.protection_snaps)==n
        decisions=native_candidates(c)
        entry=p.claim(eight=True)
        assert p.reserve(entry)=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        permit,checks=p.arm();assert permit is not None
        assert rt._buy._prepared_protection is rt._prepared_protection and rt._buy_fence._prepared_protection is rt._prepared_protection
        buy_ident=c.inputs["identity"];sym=c.symbol;price=c.inputs["limit_price"]
        entered,release=Event(),Event()
        if not blocked:release.set()
        bf=FakeTransport("lost_ack",entered=entered,release=release)
        tls=local();pids={};seen={k:Event() for k in ("send","receipt","reserve","offer")}
        durations={};ack_ready=Event();allow_apply=Event()
        def run(role,fn,*args,**kw):
            tls.role=role;t=perf_counter()
            try:return fn(*args,**kw)
            finally:durations[role]=ms(t);tls.role=None
        def trace(conn,cursor,stmt,params,ctx,many):
            role=getattr(tls,"role",None)
            table=rt._inbox.lanes.name if role=="offer" else c.g.writer.name
            if role in seen and table in stmt and "FOR UPDATE" in stmt.upper():
                pids[role]=conn.connection.driver_connection.get_backend_pid();seen[role].set()
        def blocked_by(role,owner,*,recursive=False):
            assert seen[role].wait(2) and seen[owner].is_set()
            end=perf_counter()+1
            while perf_counter()<end:
                with c.engine.connect() as db:
                    row=db.execute(sa.text("select wait_event_type,pg_blocking_pids(pid) from pg_stat_activity where pid=:pid"),
                        {"pid":pids[role]}).one_or_none()
                if row and row[0]=="Lock":
                    blockers=set(row[1]);front=list(blockers)
                    if recursive:
                        with c.engine.connect() as db:
                            for pid in front[:8]:
                                extra=db.execute(sa.text("select pg_blocking_pids(:pid)"),{"pid":pid}).scalar_one()
                                for next_pid in extra:
                                    if next_pid not in blockers:blockers.add(next_pid);front.append(next_pid)
                    if pids[owner] in blockers:return True
                sleep(.005)
            return False
        def buy_receipt_handler():
            # Independently observed fake native original book AFTER the
            # original fake request was entered. ACK and subsequent partial/
            # full receipts use the exact approved current runtime.
            assert ack(rt,buy_ident,sym,"a","a","000092","BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
            durations["buy_ack_before_apply"]=ms(receipt_start)
            ack_ready.set();assert allow_apply.wait(3)
            apply_start=perf_counter();ds=[]
            for qty in (1,2):
                obs=receipt(buy_ident,"a","92" if qty==1 else "000092","BUY",2,qty,str(price))
                d=rt.receipts.receive(identity=buy_ident,symbol=sym,attempt_id="a",observation=obs,authoritative_fill=True)
                assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";ds.append(d)
            durations["buy_apply"]=ms(apply_start)
            return ds
        sa.event.listen(c.engine,"before_cursor_execute",trace)
        try:
            with ThreadPoolExecutor(max_workers=4) as pool:
                send=pool.submit(run,"send",rt.dispatch_buy_fake,permit,bf,**checks)
                try:
                    assert entered.wait(2) and seen["send"].is_set() and bf.requests==["a"]
                    if not blocked:assert send.result(timeout=3)=="FAKE_ACK_LOST"
                    if blocked:
                        with c.engine.connect() as db:
                            assert db.execute(sa.select(c.g.dispatch_journal.c.status).where(c.g.dispatch_journal.c.attempt_id=="a")).scalar_one()=="POSSIBLE_SEND"
                    quote_start=perf_counter()
                    held,args,risk,runner=p.ordinary_quote_claim()
                    hs=held.item.event.symbol
                    assert rt.complete_pb1_hold(held,**args,risk_witness=risk,runner_evidence=runner,
                        custody_snapshot_id=c.protection_snaps[hs])=="US_HARD_STOP_REQUIRES_ORDER"
                    claim_ms=ms(quote_start)
                    receipt_start=perf_counter()
                    evidence_future=pool.submit(run,"receipt",buy_receipt_handler)
                    if blocked:assert blocked_by("receipt","send")
                    ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+hs,
                        "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
                    sell_kw=dict(identity=ident,attempt_id="sibling",client_order_key="sibling",writer_term=1,
                         custody_snapshot_id=c.protection_snaps[hs],verified_fresh_custody=True)
                    reserve_future=pool.submit(run,"reserve",rt.reserve_hard_stop,held,**args,**sell_kw)
                    if blocked:
                        assert blocked_by("reserve","send",recursive=True)
                        assert not evidence_future.done() and not reserve_future.done()
                    healthy=c.held[1]
                    hq=c.native_quote(healthy,100)
                    offer_t=perf_counter()
                    offer=pool.submit(run,"offer",rt.offer_quote,hq)
                    if blocked:
                        assert blocked_by("offer","reserve")
                        sleep(.15)
                        assert not offer.done() and not send.done() and not evidence_future.done() and not reserve_future.done()
                        assert c.count(c.g.ack_bindings)==c.count(c.g.receipts)==c.count(c.g.reservations)==0
                        with c.engine.connect() as db:
                            assert db.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one()==0
                finally:release.set()
                try:
                    assert send.result(timeout=3)=="FAKE_ACK_LOST"
                    assert offer.result(timeout=3)==("QUEUED",)
                    result=reserve_future.result(timeout=3)
                    assert result.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
                    assert ack_ready.wait(2)
                    assert rt.dispatch_buy_fake(permit,bf,**checks)=="PERMIT_INVALID_OR_SPENT" and bf.requests==["a"]
                    # Original roster still exact: neither BUY nor SELL fill
                    # has been applied. Complete actual independent healthy
                    # HOLD without relabeling earlier source after fills.
                    hclaim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                    assert hclaim.item.event.symbol==healthy
                    _,ha=hard_fixture(c.us,100,symbol=healthy,cycle="cycle-"+healthy)
                    ha.pop("now");ha["holdings"]=c.holdings()
                    hr=dict(scope=c.us,symbol=healthy,contract_sha=ha["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
                    hrunner=ha["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                        partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                        atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
                    hold=rt.complete_pb1_hold(hclaim,**ha,risk_witness=hr,runner_evidence=hrunner,custody_snapshot_id=c.protection_snaps[healthy])
                    assert hold=="US_NATIVE_PROTECTION_HOLD_RECORDED"
                    # Now allow actual native partial/full BUY receipt worker
                    # to compete with independent sibling SELL arm/dispatch.
                    allow_apply.set()
                    arm=rt.arm_sell(identity=ident,symbol=hs,attempt_id="sibling",writer_term=1,
                        custody_snapshot_id=c.protection_snaps[hs],verified_fresh_quote=True)
                    assert arm is not None
                    sf=FakeTransport("lost_ack")
                    assert rt.dispatch_sell_fake(arm,sf,verified_fresh_quote=True)=="FAKE_ACK_LOST"
                    protection_ms=ms(quote_start)
                    assert rt.dispatch_sell_fake(arm,sf,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and sf.requests==["sibling"]
                    assert ack(rt,ident,hs,"sibling","sibling","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
                    sell_ds=[]
                    for qty in (4,10):
                        obs=receipt(ident,"sibling","93" if qty==4 else "000093","SELL",10,qty,"93")
                        d=rt.receipts.receive(identity=ident,symbol=hs,attempt_id="sibling",observation=obs,authoritative_fill=True)
                        assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";sell_ds.append(d)
                    buy_ds=evidence_future.result(timeout=3)
                finally:allow_apply.set()
        finally:sa.event.remove(c.engine,"before_cursor_execute",trace)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional,
                applications.c.priced_qty,applications.c.settlement_key,applications.c.last_evidence_id)).all()
            assert sorted((x.side,x.applied_qty,x.applied_notional,x.priced_qty) for x in rows)==[
                ("BUY",2,price*2,2),("SELL",10,Decimal(930),10)]
            for x in rows:
                ev=db.execute(sa.select(evidence).where(evidence.c.settlement_key==x.settlement_key)).mappings().all()
                assert len(ev)==2 and any(r["evidence_id"]==x.last_evidence_id for r in ev)
            assert db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(
                c.g.receipts.c.digest.in_(tuple(buy_ds+sell_ds)),c.g.receipts.c.state=="APPLIED")).scalar_one()==4
            a=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==sym)).mappings().one()
            b=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==hs)).mappings().one()
            assert (a["holding"],a["orderable"],b["holding"],b["orderable"])==(2,0,0,0)
            e=rt._inbox.events;k=rt._inbox.key(c.us,Lane.ENTRY)
            states=db.execute(sa.select(e.c.state).where(e.c.lane_key==k)).scalars().all()
            assert sorted(states)==["DONE"]+["PENDING"]*7
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
            assert cash["uncertain"]
        assert c.count(c.g.ack_bindings)==2 and c.count(c.g.receipts)==4 and c.count(c.g.dispatch_journal)==2
        print("US_PREPARED_BUY_OVERLAP "+json.dumps(dict(n=n,blocked=blocked,source_calls=c.proof_source_calls,
            initial_holds=n,candidates=len(decisions),candidate_ready=sum(v["timing"]=="READY" for v in decisions.values()),
            candidate_allowed=sum(v["reason"]=="US_NATIVE_POLICY_ADVISORY_ALLOWED" for v in decisions.values()),
            actual_buy_fake=1,actual_sell_fake=1,acks=2,receipts=4,duplicate=0,buy_qty=2,sell_qty=10,
            buy_gross=str(price*2),sell_gross="930",cash_uncertain=True,pg_ack_writer_edge=blocked,
            pg_sell_writer_root=blocked,pg_quote_lane_edge=blocked,claim_ms=claim_ms,
            quote_to_sell_fake_ms=protection_ms,healthy_offer_ms=durations["offer"],healthy_hold=hold,
            receipt_handler_including_controlled_wait_ms=durations["receipt"],buy_ack_ms=durations["buy_ack_before_apply"],buy_apply_ms=durations["buy_apply"],
            buy_callback_ms=durations["send"],sell_reserve_ms=durations["reserve"],whole_ms=ms(whole)),sort_keys=True),flush=True)
    finally:p.doCleanups()

if __name__=="__main__":lifecycle(int(sys.argv[1]),sys.argv[2]=="blocked")
