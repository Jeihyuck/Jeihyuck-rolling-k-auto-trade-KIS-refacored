"""Actual approved prepared native bridge overflow and old HOLD safety baseline.
Isolated synthetic native source only, no policy changes or real broker.
"""
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json,os,sys
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.recovery_sources import CustodyRow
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
    c=p.start(n)
    try:
        rt=c.runtime;entry=p.claim(eight=True);target=c.held[0];healthy=c.held[1];source_calls=[]
        def source(scope):
            source_calls.append(scope)
            return witness(scope,c.account,c.now,tuple(CustodyRow(x,10,10) for x in c.held))
        fresh=rt.refresh_pb1_balance_source(read_balance=source)
        assert fresh.source_status=="BALANCE_SOURCE_VERIFIED" and len(source_calls)==1
        snaps=dict(fresh.snapshots);assert len(snaps)==n
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner()
        candidates=tuple(sorted(rt._workset.entry_candidates));assert len(candidates)==8 and c.symbol in candidates
        symbols=c.held+candidates;assert len(set(symbols))==n+8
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
        ack_all()
        old={s:hold(s) for s in c.held}
        assert len(candidate_sources())==8
        # Original source safety controls: no falsely degraded health for
        # unknown subscription or older native exchange clock rejected.
        for packet in (feed("FOREIGN"),feed(target,source_at=c.now-timedelta(seconds=1))):
            assert packet.queued==packet.overflow==0
        assert coord.bridge.health()[target]["overflow"]==0
        assert read(target).event==old[target]
        # A healthy sibling still reaches actual durable canonical HOLD.
        assert hold(healthy).sequence>old[healthy].sequence
        e=rt._inbox.events;key=rt._inbox.key(c.us,Lane.PB1_PROTECTION)
        def durable_target():
            with c.engine.connect() as db:return db.execute(sa.select(e.c.state,e.c.us_protection_started).where(
                e.c.lane_key==key,e.c.symbol==target).order_by(e.c.id)).all()
        assert durable_target()==[("NO_ORDER",True)]
        dropped=None;latest=None;restart_denial=None;pending_hard_qty=None;pending_hard_quote=None
        if mode in ("pending","pending-hard"):
            r=feed(target,93 if mode=="pending-hard" else 100);assert r.queued==1 and r.overflow==0
            assert coord.bridge.dispatch_one(target)=="QUEUED"
            assert durable_target()==[("NO_ORDER",True),("PENDING",False)]
            if mode=="pending-hard":
                pending_hard_quote=read(target);args,_,_=native(target,93)
                item=bind_quote(pending_hard_quote,rt._workset)[0]
                pending_hard_qty=evaluate_us_hard_stop(item,now=c.now,**args).sell_qty
                assert pending_hard_qty==10 and pending_hard_quote.bid==Decimal(93)
        if mode in ("hard","benign","restart"):
            for _ in range(2):
                r=feed(target);assert r.queued==1 and not r.overflow
            r=feed(target,93 if mode!="benign" else 100)
            assert r.overflow==1 and r.queued==0
            dropped=read(target)
            assert dropped.event.sequence>old[target].sequence
            assert dropped.bid==Decimal(93 if mode!="benign" else 100)
            assert durable_target()==[("NO_ORDER",True)]
            assert gate.is_event_current(coord.supervisor.owner,old[target])
            args,_,_=native(target,93 if mode!="benign" else 100)
            item=bind_quote(dropped,rt._workset)[0]
            evaluated=evaluate_us_hard_stop(item,now=c.now,**args)
            latest=evaluated.sell_qty
            assert latest==(0 if mode=="benign" else 10)
        assert gate.is_event_current(coord.supervisor.owner,old[target])
        before_health=dict(coord.bridge.health()[target])
        assert before_health["degraded"]==(mode in ("hard","benign","restart"))
        before_rows=len(durable_target())
        if mode=="restart":
            previous=coord.supervisor.owner.generation
            assert coord.supervisor.stop()
            tick+=1;status=coord.step(now_mono=tick,**flags)
            if status=="RECONNECT_BACKOFF":tick+=2;status=coord.step(now_mono=tick,**flags)
            assert status=="RECONNECTED" and coord.supervisor.owner.generation!=previous
            ack_all();assert len(candidate_sources())==8
            restart_denial=p.reserve(entry)
            assert restart_denial=="US_PROTECTION_COVERAGE_UNPROVEN" and c.count(c.buy.reserved)==0
            for s in c.held:hold(s)
            assert coord.bridge.health()[target]["overflow"]==0
        # Existing approved direct prepared gate, not #841 owned scheduler.
        # Hypothesis: overflow is local-only and not consumed by #832; actual
        # original old HOLD still allows otherwise valid new BUY.
        status=p.reserve(entry)
        assert status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        bp,checks=p.arm();assert bp is not None
        bf=FakeTransport("lost_ack")
        assert rt.dispatch_buy_fake(bp,bf,**checks)=="FAKE_ACK_LOST"
        assert rt.dispatch_buy_fake(bp,bf,**checks)=="PERMIT_INVALID_OR_SPENT" and bf.requests==["a"]
        buy_ident=c.inputs["identity"];price=c.inputs["limit_price"]
        # Existing urgent route consumes actual latest native hard-stop
        # independently of FIFO backlog; no fabricated queue record. In hard
        # overflow mode the dropped quote itself is the exact current event.
        if mode not in ("hard","pending-hard"):
            r=feed(target,93);assert r.queued+r.overflow==1
        q=read(target);assert q.bid==Decimal(93)
        if mode=="hard":assert q==dropped
        if mode=="pending-hard":assert q==pending_hard_quote
        args,_,_=native(target,93)
        urgently=coord.bridge.claim_urgent_native_hard_stop(target,term=1,**args)
        assert urgently.status=="CLAIMED_URGENT_HARD_STOP" and urgently.claim.item.event==q.event
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+target,
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        sell=dict(identity=ident,attempt_id="hard",client_order_key="hard",writer_term=1,
            custody_snapshot_id=snaps[target],verified_fresh_custody=True)
        assert rt.reserve_hard_stop(urgently.claim,**args,**sell).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
        sp=rt.arm_sell(identity=ident,symbol=target,attempt_id="hard",writer_term=1,custody_snapshot_id=snaps[target],verified_fresh_quote=True)
        sf=FakeTransport("lost_ack");assert rt.dispatch_sell_fake(sp,sf,verified_fresh_quote=True)=="FAKE_ACK_LOST"
        assert rt.dispatch_sell_fake(sp,sf,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT" and sf.requests==["hard"]
        assert ack(rt,buy_ident,c.symbol,"a","a","000092","BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
        assert ack(rt,ident,target,"hard","hard","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
        digests=[]
        for side,identity,symbol,attempt,broker,qtys,px in (("BUY",buy_ident,c.symbol,"a","000092",(1,2),str(price)),
                ("SELL",ident,target,"hard","000093",(4,10),"93")):
            for qty in qtys:
                obs=receipt(identity,attempt,broker,side,qtys[-1],qty,px)
                d=rt.receipts.receive(identity=identity,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
                assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED";digests.append(d)
        with c.engine.connect() as db:
            a=db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional,applications.c.priced_qty)).all()
            assert sorted(tuple(x) for x in a)==[("BUY",2,price*2,2),("SELL",10,Decimal(930),10)]
            r=db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(c.g.receipts.c.digest.in_(digests),c.g.receipts.c.state=="APPLIED")).scalar_one()
            assert r==4 and db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==4
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
            assert cash["uncertain"]
            bu=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==c.symbol)).mappings().one()
            se=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==target)).mappings().one()
            assert (bu["holding"],bu["orderable"],se["holding"],se["orderable"])==(2,0,0,0)
        assert len(source_calls)==1 and c.count(c.g.ack_bindings)==2 and c.count(c.g.dispatch_journal)==2
        print("US_BRIDGE_OVERFLOW_BASELINE "+json.dumps(dict(n=n,mode=mode,old_holds=n,candidates=8,
            source_calls=len(source_calls),prebuy_durable_target_rows=before_rows,prebuy_health=before_health,
            dropped_hard_qty=latest,pending_hard_qty=pending_hard_qty,old_hold_current_before_restart=True,restart_denial=restart_denial,reserve=status,
            buy_fake=1,urgent_sell_fake=1,buy_qty=2,buy_gross=str(price*2),sell_qty=10,sell_gross="930",
            receipts=4,healthy_hold=1,duplicate=0,cash_uncertain=True),sort_keys=True),flush=True)
    finally:p.doCleanups()

if __name__=="__main__":scenario(int(sys.argv[1]),sys.argv[2])
