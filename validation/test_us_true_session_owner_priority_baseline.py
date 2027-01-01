"""Actual prior-day vs same-day current-date owner transition source diagnostic.
Approved existing runtime/registry only. No automatic session hint, registry
schema changes, signed new authority, live credentials, order or network.
"""
import os,sys,json
from dataclasses import replace
from datetime import timedelta,datetime
from hashlib import sha256
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
from trader.compact_core_v4.balance_custody_evidence import account_source_digest,account_balance_current
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest
from test_balance_poll import witness
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import hard_fixture
import test_isolated_ws_supervisor as wire

def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"
ET=ZoneInfo("America/New_York")

def scenario(n,mode):
    p=PreparedCoverage("test_actual_prepared_bridge_ACK_packet_and_reconnect_never_reuse_clock")
    c=p.start(n)
    try:
        rt=c.runtime;scope=c.us;hp=rt.verified_workset.holding_proof
        assert hp==c.holdings() and hp.account_proven
        oldscope=scope if mode=="same" else replace(scope,trading_date=scope.trading_date-timedelta(days=1))
        oldnow=c.now-(timedelta(minutes=2) if mode=="same" else timedelta(days=1))
        assert oldnow.astimezone(ET).date()==oldscope.trading_date
        assert c.now.astimezone(ET).date()==scope.trading_date
        native_rows=tuple(CustodyRow(x,10,10) for x in c.held)
        calls=[]
        def source(read_scope,stamp):
            calls.append((read_scope.trading_date.isoformat(),stamp.isoformat()))
            return witness(read_scope,c.account,stamp,native_rows)
        # Actual previous source poll, not custody or historical BUY inference.
        prior=IsolatedBalancePoll(c.g,lambda:oldnow).poll(scope=oldscope,writer_term=1,
            read_balance=lambda s:source(s,oldnow))
        assert prior.status=="BALANCE_SOURCE_VERIFIED" and prior.source_token
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner();fp=sha256(b"fixture-session-priority").hexdigest()
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        oldowner=WSOwner(oldscope,"old-fixture","old-generation",1)
        old=IsolatedNativeSocketSupervisor(registry,gate,oldowner,FixtureNativeSocket(),
            (NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
        assert old.start(**flags);p.addCleanup(old.stop)
        key=old.send_step(now_mono=0.);assert key
        old.transport.incoming.append(wire.ack(key))
        assert old.receive_step(received_at=oldnow,now_mono=.1).status=="ACK"
        old.transport.incoming.append(c.native_packet(c.held[0],oldnow,100))
        trade=old.receive_step(received_at=oldnow,now_mono=.2)
        assert trade.status=="TRADE" and len(trade.quotes)==1
        old_event=trade.quotes[0].event;assert old_event.scope==oldscope and old_event.clock_source is ClockSource.NATIVE_EXCHANGE
        candidates=(c.symbol,)+tuple(sorted(rt._workset.entry_candidates-{c.symbol}))
        symbols=candidates+c.held;cap=n+5
        opened=[]
        def factory():
            t=FixtureNativeSocket();opened.append(t);return t
        coord=IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(x,"NASDAQ") for x in symbols),transport_factory=factory,
            owner_id="current-fixture",credential_fingerprint=fp,max_subscriptions=cap,capacity_per_symbol=4)
        p.addCleanup(lambda:coord.supervisor.stop() if coord.supervisor else None)
        # While a physically active previous owner exists, no replacement can open
        # even if another exact date/epoch is supplied.
        assert coord.step(now_mono=0,**flags)=="OWNER_ACTIVE" and opened==[] and coord.supervisor is None
        assert gate.is_event_current(oldowner,old_event)
        assert old.stop()
        def ownership():
            with c.engine.connect() as db:
                x=dict(db.execute(sa.select(registry.owners).filter_by(key=registry.key(scope))).mappings().one())
                y=dict(db.execute(sa.select(registry.credentials).filter_by(fingerprint=fp)).mappings().one())
                z=tuple(sorted(db.execute(sa.select(registry.generations.c.generation_key).filter_by(key=registry.key(scope))).scalars()))
                return x,y,z
        retired,credential,gens=ownership()
        assert registry.key(oldscope)==registry.key(scope) and retired["active"] is False and retired["term"]==1
        assert retired["token"]==registry.token(oldowner) and credential["token"] is None
        assert gens==(sha256(oldowner.generation.encode()).hexdigest(),)
        old_body=json.loads(retired["token"])
        assert old_body==dict(scope=[oldscope.market,oldscope.account,oldscope.trading_date.isoformat(),oldscope.epoch],
                               owner_id=oldowner.owner_id,generation=oldowner.generation,term=1)
        assert not gate.is_event_current(oldowner,old_event)
        assert registry.reconnect_admission(scope,credential_fingerprint=fp)==("RECONNECT_ELIGIBLE",1)
        cached_retired_token=retired["token"]
        tick=2.;race_reject=False
        if mode=="race":
            # Actual competing acquire/verified physical return after prior read.
            competing=WSOwner(scope,"competing","competing-generation",2)
            other=IsolatedNativeSocketSupervisor(registry,gate,competing,FixtureNativeSocket(),
                (NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
            assert other.start(**flags);p.addCleanup(other.stop)
            assert coord.step(now_mono=tick,**flags)=="OWNER_ACTIVE" and opened==[]
            assert other.stop()
            after,cred,generations=ownership()
            assert after["token"]==registry.token(competing) and after["token"]!=cached_retired_token
            assert after["term"]==2 and after["active"] is False and cred["token"] is None
            # Existing compare of fresh proposed term does not grant stale term2.
            stale=IsolatedNativeSocketSupervisor(registry,gate,WSOwner(scope,"stale-contender","stale-candidate-generation",2),
                FixtureNativeSocket(),(NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
            assert not stale.start(**flags) and stale.transport.open_calls==0
            assert ownership()==(after,cred,generations)
            retired=after;tick+=2.;race_reject=True
        retained_before=retired["token"]
        retained_date=json.loads(retained_before)["scope"][2]
        true_distinct_date=retained_date!=scope.trading_date.isoformat()
        assert true_distinct_date==(mode=="prior")
        assert coord.step(now_mono=tick,**flags)=="RECONNECTED"
        assert len(opened)==1 and opened[0].open_calls==1
        new=coord.supervisor;owner=new.owner
        assert owner.term==(3 if mode=="race" else 2) and owner.scope==scope and owner.generation!=oldowner.generation
        live,cred,gens=ownership()
        assert live["token"]==registry.token(owner) and live["token"]!=retained_before and live["active"] is True and cred["token"]==live["token"]
        assert not registry.is_current(oldowner,credential_fingerprint=fp) and registry.is_current(owner,credential_fingerprint=fp)
        assert not gate.is_event_current(owner,old_event)
        assert not gate.read(scope,c.held[0],now=c.now,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True)
        assert new.transport.submitted==[] and new.pump.keys==tuple(NativeSubscription(x,"NASDAQ").key("US") for x in symbols[:cap])
        st=c.g.balance_poll_state
        def source_row():
            with c.engine.connect() as db:
                return dict(db.execute(sa.select(st).filter_by(market="US",account=c.account)).mappings().one())
        previous=source_row()
        assert previous["verified_token"]==prior.source_token
        oldroster=previous["verified_roster"];observed=datetime.fromisoformat(oldroster["observed"])
        assert observed==oldnow
        assert account_source_digest(oldscope,1,previous["verified_token"],oldroster["observed"],oldroster["rows_sha256"])==previous["verified_source_digest"]
        stale_matches=(account_source_digest(scope,1,previous["verified_token"],oldroster["observed"],oldroster["rows_sha256"])==previous["verified_source_digest"])
        assert stale_matches==(mode=="same")
        assert c.now-observed>timedelta(seconds=30)
        # Actual same current runtime complete source refresh replaces old date
        # or stale same-date token; no additional market/position authority.
        result=rt.refresh_pb1_balance_source(read_balance=lambda s:source(s,c.now))
        assert result.source_status=="BALANCE_SOURCE_VERIFIED" and len(result.snapshots)==n
        snaps=dict(result.snapshots)
        current=source_row();roster=current["verified_roster"];at=datetime.fromisoformat(roster["observed"])
        assert current["failures"]==0 and current["active_token"] is None and current["lease_until_ms"] is None
        assert current["verified_token"]!=previous["verified_token"] and at==c.now and at.astimezone(ET).date()==scope.trading_date
        assert roster["rows_sha256"]==balance_rows_digest(native_rows) and tuple(CustodyRow(*x) for x in roster["rows"])==native_rows
        assert account_source_digest(scope,1,current["verified_token"],roster["observed"],roster["rows_sha256"])==current["verified_source_digest"]
        with c.engine.connect() as db:
            db_rows=db.execute(sa.select(c.g.custody,c.g.binding.c.owner,c.g.binding.c.lifecycle).join(
                c.g.binding,sa.and_(c.g.binding.c.market==c.g.custody.c.market,
                    c.g.binding.c.account==c.g.custody.c.account,c.g.binding.c.symbol==c.g.custody.c.symbol,c.g.binding.c.epoch==scope.epoch)).where(
                c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.holding>0)).mappings().all()
            writer=db.execute(sa.select(c.g.writer).filter_by(market="US",account=c.account)).mappings().one()
        assert writer["epoch"]==scope.epoch and writer["term"]==1
        assert len(db_rows)==n and {x["symbol"] for x in db_rows}==set(c.held)
        for row in db_rows:
            h=next(x for x in hp.proven if x.symbol==row["symbol"])
            assert (h.owner,h.cycle_id,h.quantity,h.orderable)==(row["owner"],row["lifecycle"],row["holding"],row["orderable"])
            assert not row["uncertain"] and row["snapshot_id"]==snaps[h.symbol]
            x=row["account_source_proof"]
            assert x["source_token"]==current["verified_token"] and x["source_digest"]==current["verified_source_digest"] and x["rows_sha256"]==roster["rows_sha256"]
            assert account_balance_current(row,scope,SimpleNamespace(strategy_owner=h.owner,lifecycle_id=h.cycle_id),1,lambda:c.now)
        assert new.prioritize_holdings(oldowner,hp).status=="GENERATION_FENCED"
        if true_distinct_date:
            # Existing explicit primitive after genuine refreshed local evidence;
            # NOT a new atomic transition witness or automatic route.
            hints=new.prioritize_holdings(owner,hp)
            assert hints.status=="PRIORITY_APPLIED" and hints.admitted_holdings==c.held
        order=[];holds=[]
        for _ in range(cap):
            tick+=1.;k=new.send_step(now_mono=tick);assert k
            symbol=new.ingress._wanted[k].symbol;order.append(symbol)
            new.transport.incoming.append(wire.ack(k))
            assert coord.bridge.receive_step(received_at=c.now,now_mono=tick+.1).ingress_status=="ACK"
            tick+=1.;new.transport.incoming.append(c.native_packet(symbol,c.now,100))
            event=coord.bridge.receive_step(received_at=c.now,now_mono=tick)
            if symbol not in c.held:
                assert event.unrouted==1;continue
            assert event.queued==1 and event.overflow==0 and coord.bridge.dispatch_one(symbol)=="QUEUED"
            got=coord.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            assert got.status=="CLAIMED" and got.claim.item.event.symbol==symbol and got.claim.item.event.generation==owner.generation
            _,args=hard_fixture(c.us,100,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=hp
            risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
            runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence=dict(valid=True,atr14=1.,two_completed_below_stop=False,stop=90.))
            assert rt.complete_pb1_hold(got.claim,**args,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=snaps[symbol])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
            holds.append(symbol)
        assert len(holds)==(n if true_distinct_date else n-3)
        assert len(order)==len(set(order))==cap and not gate.is_event_current(oldowner,old_event)
        assert c.count(c.g.reservations)==c.count(c.buy.reserved)==c.count(c.g.dispatch_journal)==0
        assert new.stop()
        last,cred,gens=ownership()
        assert last["active"] is False and last["token"]==registry.token(owner) and cred["token"] is None
        duplicate=IsolatedNativeSocketSupervisor(registry,gate,WSOwner(scope,"old-generation-reuse",oldowner.generation,owner.term+1),
            FixtureNativeSocket(),(NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
        assert not duplicate.start(**flags) and duplicate.transport.open_calls==0
        assert ownership()==(last,cred,gens)
        print("US704_TRUE_SESSION_BASELINE "+json.dumps(dict(n=n,mode=mode,old_date=oldscope.trading_date.isoformat(),
            current_date=scope.trading_date.isoformat(),retained_before_date=retained_date,old_token_retained=True,
            historical_older_scope_lost_after_replace=True,generation_hashes=len(gens),current_term=owner.term,
            distinct_date= true_distinct_date,stale_same_date_digest_matches=stale_matches,stale_age_denied=True,
            fresh_current_source=True,exact_current_binding=True,active_old_denied=True,stale_term_race_denied=race_reject,
            old_generation_reuse_denied=True,manual_priority_after_fresh=true_distinct_date,current_holds=len(holds),order=order,
            source_calls=len(calls),orders=0,authority=False,atomic_new_session_CAS=False),sort_keys=True),flush=True)
    finally:p.doCleanups()
if __name__=="__main__":scenario(int(sys.argv[1]),sys.argv[2])
