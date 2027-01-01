"""#701/#704 approved priority primitive vs actual prepared coordinator caller baseline.
Real monotonic default subscription pacing, local fake native wire/ACK only, no network.
Same initial authorized roster and complete synthetic balance. No product changes.
"""
import os,sys,json
from time import perf_counter,sleep
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build
from test_balance_poll import witness
from test_us_session_runtime import ack,receipt
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture
import test_isolated_ws_supervisor as wire

def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"

def scenario(n,mode,arm):
    p=PreparedCoverage("test_actual_prepared_bridge_ACK_packet_and_reconnect_never_reuse_clock")
    c=p.start(n)
    try:
        rt=c.runtime;proof=rt.verified_workset.holding_proof
        assert proof==c.holdings() and proof.account_proven is True
        candidates=(c.symbol,)+tuple(sorted(rt._workset.entry_candidates-{c.symbol}))
        assert len(candidates)==8 and len(c.held)==n
        symbols=candidates+c.held # candidate-first but every member already authorized
        assert len(set(symbols))==n+8
        cap=len(symbols) if mode=="full" else n+5
        calls=[]
        def source(scope):
            calls.append(scope)
            return witness(scope,c.account,c.now,tuple(CustodyRow(s,10,10) for s in c.held))
        fresh=rt.refresh_pb1_balance_source(read_balance=source)
        assert fresh.source_status=="BALANCE_SOURCE_VERIFIED" and len(fresh.snapshots)==n
        snaps=dict(fresh.snapshots)
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner()
        coord=IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(s,"NASDAQ") for s in symbols),transport_factory=FixtureNativeSocket,
            owner_id="fixture-704-wired",credential_fingerprint=sha256(b"fixture-704-wired").hexdigest(),
            max_subscriptions=cap,capacity_per_symbol=4)
        p.addCleanup(lambda:coord.supervisor.stop() if coord.supervisor else None)
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        assert coord.step(now_mono=0,**flags)=="STARTED"
        s=coord.supervisor;owner=s.owner
        assert s.pump.keys==tuple(NativeSubscription(x,"NASDAQ").key("US") for x in symbols[:cap])
        assert registry.is_current(owner,credential_fingerprint=coord.fingerprint)
        fixture_start=c.now;start=perf_counter()
        def mono():return perf_counter()-start
        def clock():
            c.now=fixture_start+timedelta(seconds=mono())
            return c.now
        def read(symbol):
            return gate.read(c.us,symbol,now=c.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
        def native(symbol,mark):
            _,args=hard_fixture(c.us,mark,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=proof
            risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
            runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
            return args,risk,runner
        def feed(symbol,mark=100,bid=None,ask=None):
            clock();s.transport.incoming.append(c.native_packet(symbol,c.now,mark,bid,ask))
            r=coord.bridge.receive_step(received_at=c.now,now_mono=mono())
            return r
        def finish_hold(symbol):
            assert coord.bridge.dispatch_one(symbol)=="QUEUED"
            got=coord.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            assert got.status=="CLAIMED" and got.claim.item.event.symbol==symbol and got.claim.item.event.clock_source is ClockSource.NATIVE_EXCHANGE
            args,risk,runner=native(symbol,100)
            assert rt.complete_pb1_hold(got.claim,**args,risk_witness=risk,runner_evidence=runner,
                custody_snapshot_id=snaps[symbol])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
        sends=[];holds={};quotes={};candidate_quotes=[];hint=None;previous=None
        for i in range(cap):
            if previous is not None:
                # Actual real monotonic wait for unchanged .5s pump policy.
                while mono()<previous+s.pump.interval:sleep(max(0,previous+s.pump.interval-mono()))
            clock();t=mono();key=s.send_step(now_mono=t);assert key is not None
            previous=t;symbol=s.ingress._wanted[key].symbol
            assert symbol not in [q["symbol"] for q in sends]
            clock();s.transport.incoming.append(wire.ack(key))
            assert coord.bridge.receive_step(received_at=c.now,now_mono=mono()).ingress_status=="ACK"
            sends.append(dict(symbol=symbol,send_ms=t*1000,ack_ms=mono()*1000))
            if symbol in c.held:
                r=feed(symbol);assert r.queued==1 and r.overflow==0
                q=read(symbol);assert q and q.event.clock_source is ClockSource.NATIVE_EXCHANGE
                quotes[symbol]=mono()*1000
                finish_hold(symbol);holds[symbol]=mono()*1000
            else:
                item,base_q,_,_=build(c.us,38,symbol=symbol)
                rr=feed(symbol,base_q.last,base_q.bid,base_q.ask)
                assert rr.unrouted==1 and rr.queued==rr.overflow==0 and read(symbol) is not None
                candidate_quotes.append(symbol)
            if i==0:
                assert symbol==c.symbol and s.pump._acked=={key} and len(s.transport.submitted)==1
                pinned=read(symbol);assert pinned
                if arm=="explicit":
                    hint=s.prioritize_holdings(owner,proof) # existing #704 primitive, not new source
                    assert hint.status=="PRIORITY_APPLIED" and hint.admitted_holdings==c.held and not hint.capacity_wait and not hint.unrostered_holdings and not hint.blocked_holdings
                    assert s.transport.submitted==[key] and s.pump._acked=={key}
                    assert read(symbol)==pinned and s.owner==owner
                    assert registry.is_current(owner,credential_fingerprint=coord.fingerprint)
                else:
                    # Actual original coordinator does not call priority on its own.
                    assert s.pump.keys==tuple(NativeSubscription(x,"NASDAQ").key("US") for x in symbols[:cap])
        assert len(sends)==cap and len(s.transport.submitted)==cap and len(s.pump._acked)==cap
        assert all(b["send_ms"]+0.001>=a["send_ms"]+500 for a,b in zip(sends,sends[1:]))
        expected_order=(symbols[:cap] if arm=="auto" else (c.symbol,)+c.held+candidates[1:cap-n])
        assert [q["symbol"] for q in sends]==list(expected_order)
        expected_holds=n if arm=="explicit" or mode=="full" else n-3
        assert len(quotes)==len(holds)==expected_holds
        expected_missing=tuple(s for s in c.held if s not in holds)
        health=s.health(now=c.now,max_source_age=timedelta(seconds=30),max_observed_age=timedelta(seconds=30))
        assert {x for x in c.held if health[x]=="NOT_SUBSCRIBED_CAPACITY"}==set(expected_missing)
        e=rt._inbox.events
        with c.engine.connect() as db:
            rows=db.execute(sa.select(e.c.symbol,e.c.state,e.c.no_order_reason).where(
              e.c.lane_key==rt._inbox.key(c.us,Lane.PB1_PROTECTION))).all()
        assert {x[0] for x in rows}==set(holds) and len(rows)==expected_holds and all(x[1]=="NO_ORDER" for x in rows)
        assert c.count(c.buy.reserved)==0 and c.count(c.g.dispatch_journal)==0
        # Exact healthy sibling native quote and original full economic SELL
        # after a second identical complete current synthetic balance, both arms.
        clock();f=rt.refresh_pb1_balance_source(read_balance=source)
        assert f.source_status=="BALANCE_SOURCE_VERIFIED";snaps=dict(f.snapshots)
        healthy=c.held[0];assert healthy in holds
        qstart=mono();r=feed(healthy,93);assert r.queued==1 and r.overflow==0
        q=read(healthy);assert q and q.bid==Decimal(93)
        args,_,_=native(healthy,93)
        urgent=coord.bridge.claim_urgent_native_hard_stop(healthy,term=1,**args)
        assert urgent.status=="CLAIMED_URGENT_HARD_STOP" and urgent.claim.item.event==q.event
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+healthy,
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        sell=dict(identity=ident,attempt_id="priority-healthy",client_order_key="priority-healthy",writer_term=1,
            custody_snapshot_id=snaps[healthy],verified_fresh_custody=True)
        assert rt.reserve_hard_stop(urgent.claim,**args,**sell).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
        token=rt.arm_sell(identity=ident,symbol=healthy,attempt_id="priority-healthy",writer_term=1,
            custody_snapshot_id=snaps[healthy],verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        assert rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True)=="FAKE_ACK_LOST"
        healthy_ms=(mono()-qstart)*1000
        assert rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
        assert fake.requests==["priority-healthy"]
        assert ack(rt,ident,healthy,"priority-healthy","priority-healthy","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
        for qty in (4,10):
            obs=receipt(ident,"priority-healthy","000093","SELL",10,qty,"93")
            d=rt.receipts.receive(identity=ident,symbol=healthy,attempt_id="priority-healthy",observation=obs,authoritative_fill=True)
            assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED"
        with c.engine.connect() as db:
            app=db.execute(sa.select(applications)).mappings().one()
            assert (app["applied_qty"],app["applied_notional"],app["priced_qty"])==(10,Decimal(930),10)
            h=db.execute(sa.select(c.g.custody).filter_by(market="US",account=c.account,symbol=healthy)).mappings().one()
            assert (h["holding"],h["orderable"])==(0,0)
        assert c.count(evidence)==2 and c.count(c.g.receipts)==2 and len(calls)==2 and c.count(c.buy.reserved)==0
        # Stale frozen initial proof still lists the now sold holding. Actual
        # new owner must not inherit quote or old owner/generation authority.
        # Deliberately show same-scope old proof with NEW owner is merely a
        # permitted priority hint in existing API, not verified fresh custody.
        assert proof.proven[0].symbol==healthy and proof.proven[0].quantity==10
        assert s.stop()
        status=coord.step(now_mono=mono(),**flags)
        if status=="RECONNECT_BACKOFF":
            while mono()<coord.retry_at:sleep(max(0,coord.retry_at-mono()))
            status=coord.step(now_mono=mono(),**flags)
        assert status=="RECONNECTED" and coord.supervisor.owner.generation!=owner.generation
        new=coord.supervisor;clock()
        assert new.owner.term==owner.term+1 and not registry.is_current(owner,credential_fingerprint=coord.fingerprint)
        assert registry.is_current(new.owner,credential_fingerprint=coord.fingerprint)
        assert read(healthy) is None and new.transport.submitted==[]
        assert new.prioritize_holdings(owner,proof).status=="GENERATION_FENCED"
        new_before=new.owner;new_hint=new.prioritize_holdings(new.owner,proof)
        assert new_hint.status=="PRIORITY_APPLIED" and healthy in new_hint.admitted_holdings
        assert new.owner==new_before and registry.is_current(new.owner,credential_fingerprint=coord.fingerprint)
        assert new.transport.submitted==[] and read(healthy) is None and fake.requests==["priority-healthy"]
        print("US704_WIRED_BASELINE "+json.dumps(dict(n=n,mode=mode,arm=arm,cap=cap,authorized=len(symbols),order=sends,
            held_quotes=quotes,held_holds=holds,first_quote_ms=min(quotes.values()),last_admitted_quote_ms=max(quotes.values()),
            first_hold_ms=min(holds.values()),last_admitted_hold_ms=max(holds.values()),missing=list(expected_missing),
            candidate_quotes=candidate_quotes,healthy_quote_to_fake_ms=healthy_ms,healthy_qty=10,healthy_gross="930",
            source_calls=len(calls),fake=1,duplicate=0,initial_hint=hint.status if hint else None,pinned_preserved=True,
            actual_monotonic=True,old_owner_fenced=True,stale_same_scope_hint_only=True,verified_close_before_successor=True,
            generation2_no_quote_or_sends=True,auth=False,buy_authority=False),sort_keys=True),flush=True)
    finally:p.doCleanups()
if __name__=="__main__":
    scenario(int(sys.argv[1]),sys.argv[2],sys.argv[3])
