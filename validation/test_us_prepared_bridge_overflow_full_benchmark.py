"""Actual approved prepared native bridge overflow and old HOLD safety baseline.
Isolated synthetic native source only, no policy changes or real broker.
"""
from datetime import timedelta
from time import perf_counter,perf_counter_ns,thread_time_ns
from unittest.mock import patch
from decimal import Decimal
from hashlib import sha256
import json,os,sys,statistics
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from test_balance_poll import witness
from test_us_session_runtime import ack,receipt
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture
import test_isolated_ws_supervisor as wire

def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"

def scenario(n,mode):
    p=PreparedCoverage("test_actual_prepared_bridge_ACK_packet_and_reconnect_never_reuse_clock")
    c=p.start(n);sql=[]
    def count(*args):sql.append(1)
    sa.event.listen(c.engine,"before_cursor_execute",count);started=perf_counter();phase={}
    def mark(name,at):phase[name]=(perf_counter()-at)*1000
    try:
        if mode=="dedicated":
            with c.engine.begin() as db:
                db.execute(c.g.custody.insert().values(market="US",account=c.account,symbol="TQQQ",snapshot_id="tqqq-held",holding=29,orderable=29,uncertain=False))
                db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,owner="TQQQ_INFINITE",lifecycle="tqqq-fixture",symbol="TQQQ"))
            def full_holdings(with_buy=False):
                assert not with_buy
                rows=tuple((x,"US_STANDARD","cycle-"+x,10) for x in c.held)+(("TQQQ","TQQQ_INFINITE","tqqq-fixture",29),)
                return verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,x,q,q) for x,_,_,q in rows),
                    ledger_rows=tuple(OwnershipWitness(c.us,x,owner,life,q) for x,owner,life,q in rows),
                    broker_snapshot_complete=True,ledger_scope_verified=True)
            c.holdings=full_holdings
            hp=c.holdings();c.runtime=c.open(hp,c.expected);c.inbox=c.runtime._inbox;c.policy=c.policy|dict(holdings=hp)
            assert c.runtime._workset.infinite_holdings==frozenset({"TQQQ"})
        rt=c.runtime;t=perf_counter();entry=p.claim(eight=True);mark("entry_claim",t)
        target=c.held[0];healthy=c.held[1];source_calls=[]
        def source(scope):
            source_calls.append(scope)
            return witness(scope,c.account,c.now,tuple(CustodyRow(x.symbol,x.quantity,x.orderable) for x in c.holdings().proven))
        t=perf_counter();fresh=rt.refresh_pb1_balance_source(read_balance=source);mark("balance_source",t)
        assert fresh.source_status=="BALANCE_SOURCE_VERIFIED" and len(source_calls)==1
        snaps=dict(fresh.snapshots);assert len(snaps)==n
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner()
        candidates=tuple(sorted(rt._workset.entry_candidates));assert len(candidates)==8 and c.symbol in candidates
        symbols=c.held+candidates+(("TQQQ",) if mode=="dedicated" else ());assert len(set(symbols))==n+8+(mode=="dedicated")
        coord=IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(x,"NASDAQ") for x in symbols),transport_factory=FixtureNativeSocket,
            owner_id="fixture-bridge-overflow",credential_fingerprint=sha256(b"fixture-bridge-overflow").hexdigest(),
            max_subscriptions=len(symbols),capacity_per_symbol=2)
        p.addCleanup(lambda:coord.supervisor.stop() if coord.supervisor else None)
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        assert coord.step(now_mono=0,**flags)=="STARTED"
        tick=0.
        def ack_all():
            nonlocal tick
            for sym in symbols:
                tick+=1;key=coord.supervisor.send_step(now_mono=tick);assert key is not None
                coord.supervisor.transport.incoming.append(wire.ack(key))
                assert coord.bridge.receive_step(received_at=c.now,now_mono=tick+.1).ingress_status=="ACK"
        def feed(symbol,mark=100,*,bid=None,ask=None,source_at=None):
            nonlocal tick
            tick+=1
            coord.supervisor.transport.incoming.append(c.native_packet(symbol,source_at or c.now,mark,bid,ask))
            return coord.bridge.receive_step(received_at=c.now,now_mono=tick)
        def read(symbol):
            q=gate.read(c.us,symbol,now=c.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
            assert q is not None and q.event.clock_source is ClockSource.NATIVE_EXCHANGE
            return q
        def native(symbol,mark):
            _,args=hard_fixture(c.us,mark,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=c.holdings()
            risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
            runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
            return args,risk,runner
        def hold(symbol):
            r=feed(symbol);assert r.queued==1 and r.overflow==0
            assert coord.bridge.dispatch_one(symbol)=="QUEUED"
            got=coord.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            assert got.status=="CLAIMED" and got.claim.item.event.symbol==symbol
            args,risk,runner=native(symbol,100)
            assert rt.complete_pb1_hold(got.claim,**args,risk_witness=risk,runner_evidence=runner,
                custody_snapshot_id=snaps[symbol])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
            return got.claim.item.event
        def candidate_sources():
            results=[]
            for sym in candidates:
                item,base_q,now,_=build(c.us,38,symbol=sym);assert now==c.now
                r=feed(sym,base_q.last,bid=base_q.bid,ask=base_q.ask)
                assert r.unrouted==1 and r.queued==r.overflow==0
                q=read(sym)
                if sym==c.symbol:c.inputs["quote"]=q
                row=next(x for x in c.snapshot.selection.pool.rows if x.symbol==sym)
                policy=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=sym,atr_pct=row.value,
                     atr_status=row.status,rank_final30=c.snapshot.selection.final_symbols.index(sym)+1))
                timing=evaluate_us_entry_advisory(item,quote=q,now=c.now,style="ENTRY_PULLBACK",prep=PREP,
                    thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
                reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=sym,style="ENTRY_PULLBACK",now=c.now,final_qty=2,**policy)
                assert timing["state"]=="READY" and reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED" and admission is not None
                results.append(sym)
            return results
        t=perf_counter();ack_all();mark("native_subscribe_ack",t)
        t=perf_counter();old={s:hold(s) for s in c.held};mark("initial_holds",t)
        t=perf_counter();assert len(candidate_sources())==8;mark("candidate_timing_policy",t)
        # Original source safety controls: no falsely degraded health for
        # unknown subscription or older native exchange clock rejected.
        t=perf_counter()
        for packet in (feed("FOREIGN"),feed(target,source_at=c.now-timedelta(seconds=1))):
            assert packet.queued==packet.overflow==0
        assert coord.bridge.health()[target]["overflow"]==0
        assert read(target).event==old[target]
        # A healthy sibling still reaches actual durable canonical HOLD.
        assert hold(healthy).sequence>old[healthy].sequence;mark("stale_foreign_healthy",t)
        e=rt._inbox.events;key=rt._inbox.key(c.us,Lane.PB1_PROTECTION)
        def durable_target():
            with c.engine.connect() as db:return db.execute(sa.select(e.c.state,e.c.us_protection_started).where(
                e.c.lane_key==key,e.c.symbol==target).order_by(e.c.id)).all()
        assert durable_target()==[("NO_ORDER",True)]
        dropped=None;latest=None;restart_denial=None;pending_hard_qty=None;pending_hard_quote=None
        known_denied=False;reused_denied=None;replacement_denied=None;late_status=None;proof_checks=0
        if mode in ("pending","pending-hard"):
            r=feed(target,93 if mode=="pending-hard" else 100);assert r.queued==1 and r.overflow==0
            assert coord.bridge.dispatch_one(target)=="QUEUED"
            assert durable_target()==[("NO_ORDER",True),("PENDING",False)]
            if mode=="pending-hard":
                pending_hard_quote=read(target);args,_,_=native(target,93)
                item=bind_quote(pending_hard_quote,rt._workset)[0]
                pending_hard_qty=evaluate_us_hard_stop(item,now=c.now,**args).sell_qty
                assert pending_hard_qty==10 and pending_hard_quote.bid==Decimal(93)
        def overflow(mark=93):
            for _ in range(2):
                r=feed(target);assert r.queued==1 and not r.overflow
            r=feed(target,mark);assert r.overflow==1 and r.queued==0
            dropped=read(target);assert dropped.event.sequence>old[target].sequence and dropped.bid==Decimal(mark)
            return dropped
        if mode in ("hard","benign","restart","sticky","replacement"):
            dropped=overflow(100 if mode=="benign" else 93)
            assert durable_target()==[("NO_ORDER",True)]
            assert gate.is_event_current(coord.supervisor.owner,old[target])
            args,_,_=native(target,93 if mode!="benign" else 100)
            item=bind_quote(dropped,rt._workset)[0]
            evaluated=evaluate_us_hard_stop(item,now=c.now,**args)
            latest=evaluated.sell_qty
            assert latest==(0 if mode=="benign" else 10)
        marker_interleavings=0
        if mode in ("marker-race","reack-clean"):
            same_owner=coord.supervisor.owner;subkey=NativeSubscription(target,"NASDAQ").key("US")
            def actual_reack():
                nonlocal tick
                tick+=1;coord.supervisor.transport.incoming.append(wire.ack(subkey,"1","fixture subscription rejected"))
                assert coord.bridge.receive_step(received_at=c.now,now_mono=tick).ingress_status=="SUBSCRIPTION_REJECTED"
                tick+=2;assert coord.supervisor.send_step(now_mono=tick)==subkey
                coord.supervisor.transport.incoming.append(wire.ack(subkey))
                assert coord.bridge.receive_step(received_at=c.now,now_mono=tick+.1).ingress_status=="ACK"
                assert coord.supervisor.owner==same_owner
            if mode=="marker-race":
                for _ in range(2):assert feed(target).queued==1
                original_mark=gate._mark_us_pb1_delivery_loss
                def interleave(owner,event):
                    nonlocal marker_interleavings,dropped,latest
                    assert owner==same_owner
                    dropped=read(target);assert dropped.event==event and dropped.bid==Decimal(93)
                    args,_,_=native(target,93)
                    latest=evaluate_us_hard_stop(bind_quote(dropped,rt._workset)[0],now=c.now,**args).sell_qty
                    assert latest==10
                    actual_reack()
                    assert not gate.is_event_current(owner,event)
                    marker_interleavings+=1
                    # Exact accepted original event, same owner, now revoked
                    # range/ACK. Marker must not disappear in this interleave.
                    result=original_mark(owner,event);assert result
                    return result
                with patch.object(gate,"_mark_us_pb1_delivery_loss",side_effect=interleave):
                    assert feed(target,93).overflow==1
                assert marker_interleavings==1
                for _ in range(2):assert coord.bridge.dispatch_one(target)=="GENERATION_OR_SUBSCRIPTION_FENCED"
            else:actual_reack()
            assert not gate.is_event_current(same_owner,old[target])
            newer=hold(target);assert gate.is_event_current(same_owner,newer)
        else:assert gate.is_event_current(coord.supervisor.owner,old[target])
        before_health=dict(coord.bridge.health()[target])
        assert before_health["degraded"]==(mode in ("hard","benign","restart","sticky","replacement","marker-race"))
        before_rows=len(durable_target())
        dedicated_loss=0
        if mode=="dedicated":
            for _ in range(2):assert feed("TQQQ",53).queued==1
            assert feed("TQQQ",52).overflow==1
            dedicated_loss=coord.bridge.health()["TQQQ"]["overflow"]
            assert dedicated_loss==1 and coord.bridge.health()["TQQQ"]["degraded"]
        def same_owner_replacement_denied():
            # A fresh registry/gate/supervisor object is not evidence that
            # the exact previously acquired physical generation may be reused.
            prior=coord.supervisor.owner
            registry2=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
            transport=FixtureNativeSocket()
            fresh_supervisor=IsolatedNativeSocketSupervisor(registry2,ScopedWSOwner(),prior,transport,
                tuple(NativeSubscription(x,"NASDAQ") for x in symbols),max_subscriptions=len(symbols),
                credential_fingerprint=sha256(b"fixture-bridge-overflow").hexdigest())
            assert not fresh_supervisor.start(**flags)
            assert not fresh_supervisor._running and not fresh_supervisor._claimed and transport.open_calls==0
            return True
        if mode=="replacement":
            assert same_owner_replacement_denied()
            original_rt=rt;c.restart(c.holdings(),c.expected);rt=c.runtime
            assert rt is not original_rt
            # Only recreating a local runtime/bridge while exact physical
            # owner remains live: empty new bridge health is not recovery.
            coord.bridge=IsolatedNativeQuoteRuntimeBridge(coord.supervisor,rt,capacity_per_symbol=2)
            coord.runtime=rt
            assert not coord.bridge.health()
            replacement_denied=p.reserve(entry)
            assert replacement_denied=="US_PROTECTION_COVERAGE_UNPROVEN"
        if mode=="sticky":
            # Subsequent genuine current canonical HOLD cannot certify the
            # earlier lost native observation. Drain retained exact FIFO.
            for _ in range(2):
                assert coord.bridge.dispatch_one(target)=="QUEUED"
                got=coord.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                assert got.status=="CLAIMED" and got.claim.item.quote.bid==Decimal(100)
                ha,hr,hrr=native(target,100)
                assert rt.complete_pb1_hold(got.claim,**ha,risk_witness=hr,runner_evidence=hrr,
                    custody_snapshot_id=snaps[target])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
            same_owner=coord.supervisor.owner;subkey=NativeSubscription(target,"NASDAQ").key("US")
            tick+=1;coord.supervisor.transport.incoming.append(wire.ack(subkey,"1","fixture subscription rejected"))
            assert coord.bridge.receive_step(received_at=c.now,now_mono=tick).ingress_status=="SUBSCRIPTION_REJECTED"
            tick+=2;assert coord.supervisor.send_step(now_mono=tick)==subkey
            coord.supervisor.transport.incoming.append(wire.ack(subkey))
            assert coord.bridge.receive_step(received_at=c.now,now_mono=tick+.1).ingress_status=="ACK"
            assert coord.supervisor.owner==same_owner
            newer=hold(target);assert newer.sequence>dropped.event.sequence
            reused_denied=p.reserve(entry)
            assert reused_denied=="US_PROTECTION_COVERAGE_UNPROVEN"
        if mode=="restart":
            previous_owner=coord.supervisor.owner;previous=previous_owner.generation
            assert same_owner_replacement_denied()
            assert coord.supervisor.stop()
            assert same_owner_replacement_denied()
            # Actual fresh registry, fresh gate and coordinator. Durable
            # generation nonreuse remains the original registry mechanism.
            registry2=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
            gate=ScopedWSOwner()
            coord=IsolatedWSReconnectCoordinator(registry=registry2,gate=gate,runtime=rt,
                subscriptions=tuple(NativeSubscription(x,"NASDAQ") for x in symbols),transport_factory=FixtureNativeSocket,
                owner_id="fixture-bridge-overflow",credential_fingerprint=sha256(b"fixture-bridge-overflow").hexdigest(),
                max_subscriptions=len(symbols),capacity_per_symbol=2)
            tick+=1;assert coord.step(now_mono=tick,**flags)=="RECONNECTED"
            assert coord.supervisor.owner.generation!=previous
            assert not gate._mark_us_pb1_delivery_loss(previous_owner,dropped.event)
            ack_all();assert len(candidate_sources())==8
            restart_denial=p.reserve(entry)
            assert restart_denial=="US_PROTECTION_COVERAGE_UNPROVEN" and c.count(c.buy.reserved)==0
            for s in c.held:hold(s)
            assert coord.bridge.health()[target]["overflow"]==0
        profile=None
        if mode=="profile":
            # Actual fresh current DB proof under the original writer. Local
            # repeated live() reads are diagnostic only, not cached authority
            # or new dispatch criteria. Same synthetic current owner/clock.
            db_wall=[];db_cpu=[];local_wall=[];local_cpu=[]
            with c.engine.begin() as db:
                w=c.g._locked(db,c.g.writer,dict(market="US",account=c.account),"term")
                assert w["term"]==1
                for _ in range(10):
                    wall=perf_counter_ns();cpu=thread_time_ns()
                    proof=rt._prepared_protection.current(db,c.holdings(),1)
                    db_wall.append(perf_counter_ns()-wall);db_cpu.append(thread_time_ns()-cpu)
                    assert proof is not None and len(proof.events)==n
                    group_wall=[];group_cpu=[]
                    for j in range(100):
                        wall=perf_counter_ns();cpu=thread_time_ns()
                        got=proof.live(rt)
                        group_wall.append(perf_counter_ns()-wall);group_cpu.append(thread_time_ns()-cpu)
                        assert got is True
                    local_wall.append(group_wall);local_cpu.append(group_cpu)
            profile=dict(n=n,db_wall_ns=db_wall,db_cpu_ns=db_cpu,local_wall_ns=local_wall,local_cpu_ns=local_cpu)
            print("US_BRIDGE_OVERFLOW_PHASE "+json.dumps(profile,sort_keys=True),flush=True)
        t=perf_counter();status=p.reserve(entry);mark("buy_reserve",t)
        denied_at_reserve=mode in ("hard","benign","sticky","replacement","marker-race")
        bp=None;bf=FakeTransport("lost_ack");buy_ident=c.inputs["identity"];price=c.inputs["limit_price"]
        reserve_copy=None
        if denied_at_reserve:
            assert status=="US_PROTECTION_COVERAGE_UNPROVEN" and c.count(c.buy.reserved)==0
            known_denied=True
        else:
            assert status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
            if mode in ("late-arm","late-send","late-final"):
                with c.engine.connect() as db:
                    reserve_copy=dict(db.execute(sa.select(c.buy.reserved)).mappings().one())
            if mode=="late-arm":dropped=overflow()
            t=perf_counter();bp,checks=p.arm();mark("buy_arm",t)
            if mode=="late-arm":
                assert bp is None and c.count(c.g.dispatch_journal)==0
                known_denied=True;late_status="ARM_DENIED"
            else:
                assert bp is not None
                if mode=="late-send":dropped=overflow()
                def after_final_read(conn,cursor,stmt,params,ctx,many):
                    nonlocal dropped,proof_checks
                    if (stmt.lower().startswith("select cc_v4_iso_decision_event.id ") or
                            stmt.lower().startswith("select cc_v4_iso_decision_event.id\n")) and "us_protection_started" in stmt:
                        if proof_checks==0:
                            proof_checks+=1;dropped=overflow()
                if mode=="late-final":sa.event.listen(c.engine,"after_cursor_execute",after_final_read)
                t=perf_counter()
                try:late_status=rt.dispatch_buy_fake(bp,bf,**checks);mark("buy_dispatch",t)
                finally:
                    if mode=="late-final":sa.event.remove(c.engine,"after_cursor_execute",after_final_read)
                if mode in ("late-send","late-final"):
                    assert late_status=="FINAL_PREIO_FENCED" and bf.requests==[]
                    assert mode!="late-final" or proof_checks==1
                    known_denied=True
                    with c.engine.connect() as db:
                        assert db.execute(sa.select(c.g.dispatch_journal.c.status)).scalar_one()=="POSSIBLE_SEND"
                else:assert late_status=="FAKE_ACK_LOST" and bf.requests==["a"]
                assert rt.dispatch_buy_fake(bp,bf,**checks)=="PERMIT_INVALID_OR_SPENT"
        buy_fake=len(bf.requests);assert buy_fake==(0 if known_denied else 1)
        # Existing urgent route consumes actual latest native hard-stop
        # independently of FIFO backlog; no fabricated queue record. In hard
        # overflow mode the dropped quote itself is the exact current event.
        t=perf_counter()
        if mode not in ("hard","pending-hard","replacement","late-arm","late-send","late-final"):
            r=feed(target,93);assert r.queued+r.overflow==1
        q=read(target);assert q.bid==Decimal(93)
        if mode in ("hard","replacement","late-arm","late-send","late-final"):assert q==dropped
        if mode=="pending-hard":assert q==pending_hard_quote
        args,_,_=native(target,93)
        urgently=coord.bridge.claim_urgent_native_hard_stop(target,term=1,**args)
        assert urgently.status=="CLAIMED_URGENT_HARD_STOP" and urgently.claim.item.event==q.event;mark("urgent_native_claim",t)
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+target,
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        sell=dict(identity=ident,attempt_id="hard",client_order_key="hard",writer_term=1,
            custody_snapshot_id=snaps[target],verified_fresh_custody=True)
        t=perf_counter();assert rt.reserve_hard_stop(urgently.claim,**args,**sell).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED";mark("sell_reserve",t)
        t=perf_counter();sp=rt.arm_sell(identity=ident,symbol=target,attempt_id="hard",writer_term=1,custody_snapshot_id=snaps[target],verified_fresh_quote=True)
        mark("sell_arm",t)
        t=perf_counter();sf=FakeTransport("lost_ack");assert rt.dispatch_sell_fake(sp,sf,verified_fresh_quote=True)=="FAKE_ACK_LOST";mark("sell_dispatch",t)
        assert rt.dispatch_sell_fake(sp,sf,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and sf.requests==["hard"]
        t=perf_counter()
        if buy_fake:assert ack(rt,buy_ident,c.symbol,"a","a","000092","BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
        assert ack(rt,ident,target,"hard","hard","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
        digests=[]
        work=[("SELL",ident,target,"hard","000093",(4,10),"93")]
        if buy_fake:work.insert(0,("BUY",buy_ident,c.symbol,"a","000092",(1,2),str(price)))
        for side,identity,symbol,attempt,broker,qtys,px in work:
            for qty in qtys:
                obs=receipt(identity,attempt,broker,side,qtys[-1],qty,px)
                d=rt.receipts.receive(identity=identity,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
                assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";digests.append(d)
        mark("ack_receipt_apply",t);t=perf_counter()
        with c.engine.connect() as db:
            a=db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional,applications.c.priced_qty)).all()
            expected=[("SELL",10,Decimal(930),10)]
            if buy_fake:expected.insert(0,("BUY",2,price*2,2))
            assert sorted(tuple(x) for x in a)==expected
            r=db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(c.g.receipts.c.digest.in_(digests),c.g.receipts.c.state=="APPLIED")).scalar_one()
            assert r==2+2*buy_fake and db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==r
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
            assert cash["uncertain"]
            bu=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==c.symbol)).mappings().one()
            se=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==target)).mappings().one()
            assert (bu["holding"],bu["orderable"],se["holding"],se["orderable"])==(2*buy_fake,0,0,0)
            if reserve_copy is not None:
                assert dict(db.execute(sa.select(c.buy.reserved)).mappings().one())==reserve_copy
                if mode!="late-arm":
                    assert db.execute(sa.select(c.g.dispatch_journal.c.status).where(c.g.dispatch_journal.c.attempt_id=="a")).scalar_one()=="POSSIBLE_SEND"
        assert len(source_calls)==1 and c.count(c.g.ack_bindings)==1+buy_fake
        assert c.count(c.g.dispatch_journal)==1+buy_fake+(mode in ("late-send","late-final"))
        mark("economic_readback",t)
        result=dict(n=n,mode=mode,old_holds=n,candidates=8,source_calls=len(source_calls),prebuy_durable_target_rows=before_rows,
            prebuy_health=before_health,dropped_hard_qty=latest,pending_hard_qty=pending_hard_qty,
            restart_denial=restart_denial,reserve=status,known_denied=known_denied,reused_denied=reused_denied,
            replacement_denied=replacement_denied,late_status=late_status,final_sql_injection=proof_checks,
            buy_fake=buy_fake,urgent_sell_fake=1,buy_qty=buy_fake*2,buy_gross=str(price*2*buy_fake),
            sell_qty=10,sell_gross="930",receipts=r,healthy_hold=1,duplicate=0,cash_uncertain=bool(cash["uncertain"]),
            dedicated_loss=dedicated_loss,marker_interleavings=marker_interleavings,phase_ms=phase,elapsed_ms=(perf_counter()-started)*1000,sql=len(sql))
        print("US_BRIDGE_OVERFLOW_CANDIDATE "+json.dumps(result,sort_keys=True),flush=True)
        return result
    finally:
        sa.event.remove(c.engine,"before_cursor_execute",count)
        p.doCleanups()

if __name__=="__main__":scenario(int(sys.argv[1]),sys.argv[2])
