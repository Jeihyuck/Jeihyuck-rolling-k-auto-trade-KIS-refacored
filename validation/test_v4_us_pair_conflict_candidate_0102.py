"""#695/#820 baseline, exact d232. Synthetic native wire provenance only.
No product changes, no actual broker/auth/order; one sibling and candidate fake paths.
"""
import os,sys,json
from time import perf_counter,sleep
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase,WSOwner
from dataclasses import replace
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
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
        entry=p.claim(eight=True)
        assert proof==c.holdings() and proof.account_proven is True
        candidates=(c.symbol,)+tuple(sorted(rt._workset.entry_candidates-{c.symbol}))
        assert len(candidates)==8 and len(c.held)==n
        symbols=candidates+c.held # candidate-first but every member already authorized
        assert len(set(symbols))==n+8
        assert mode in ("prefix","full","clean") and arm in ("old","candidate")
        assert mode=="clean" or arm=="candidate"
        cap=len(symbols)
        calls=[]
        def source(scope):
            calls.append(scope)
            return witness(scope,c.account,c.now,tuple(CustodyRow(s,10,10) for s in c.held))
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner();fp=sha256(b"fixture-704-wired").hexdigest()
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        fresh=rt.refresh_pb1_balance_source(read_balance=source)
        assert fresh.source_status=="BALANCE_SOURCE_VERIFIED" and len(fresh.snapshots)==n
        snaps=dict(fresh.snapshots)
        coord=IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(s,"NASDAQ") for s in symbols),transport_factory=FixtureNativeSocket,
            owner_id="fixture-704-wired",credential_fingerprint=fp,
            max_subscriptions=cap,capacity_per_symbol=4)
        p.addCleanup(lambda:coord.supervisor.stop() if coord.supervisor else None)
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        sql=[]
        def note_sql(conn,cursor,statement,parameters,context,many):sql.append(statement)
        sa.event.listen(c.engine,"before_cursor_execute",note_sql)
        p.addCleanup(lambda:sa.event.remove(c.engine,"before_cursor_execute",note_sql))
        fixture_start=c.now;start=perf_counter()
        assert coord.step(now_mono=0,**flags)=="STARTED"
        startup_ms=(perf_counter()-start)*1000;startup_sql=len(sql)
        s=coord.supervisor;owner=s.owner
        assert owner.term==1
        expected_order=symbols
        assert s.pump.keys==tuple(NativeSubscription(x,"NASDAQ").key("US") for x in expected_order)
        assert registry.is_current(owner,credential_fingerprint=coord.fingerprint)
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
        target=c.held[0]
        conflicting={target,c.symbol} if mode!="clean" else set()
        markers=[]
        def feed(symbol,mark=100,bid=None,ask=None,variant=None):
            clock();parts=c.native_packet(symbol,c.now,mark,bid,ask).split("|",3)
            fields=parts[-1].split("^")
            assert fields[0]=="DNAS"+symbol and len(fields)==25
            if variant=="wrong":fields[0]="DNYS"+symbol
            elif variant=="ticker-conflict":fields=["DNAS"+symbol,"DNASZZZZ"]+fields[1:]
            elif variant=="plain":fields=["DNAS",symbol]+fields[1:]
            elif variant=="same":fields=["DNAS","DNAS"+symbol]+fields[1:]
            elif variant=="conflict":
                assert symbol in conflicting
                fields=[("DNAS" if mode=="prefix" else "DNAS"+symbol),"DNYS"+symbol]+fields[1:]
            frame="|".join(parts[:3]+["^".join(fields)])
            s.transport.incoming.append(frame)
            r=coord.bridge.receive_step(received_at=c.now,now_mono=mono())
            if variant in ("wrong","ticker-conflict","conflict"):
                markers.append(dict(symbol=symbol,variant=variant,ingress=r.ingress_status,queued=r.queued,
                    unrouted=r.unrouted,source=fields[:2]))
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
            if symbol in conflicting:
                for bad in ("wrong","ticker-conflict"):
                    bad_r=feed(symbol,variant=bad);assert bad_r.ingress_status=="NO_VERIFIED_TRADE" and read(symbol) is None
            variant=("conflict" if symbol in conflicting else "plain" if i%3==0 else "same" if i%3==1 else None)
            if symbol in c.held:
                r=feed(symbol,variant=variant)
                if symbol in conflicting:
                    assert r.ingress_status=="NO_VERIFIED_TRADE" and r.queued==r.unrouted==0 and read(symbol) is None
                    assert coord.bridge.dispatch_one(symbol)=="EMPTY"
                    continue
                assert r.queued==1 and r.overflow==0
                q=read(symbol);assert q and q.event.clock_source is ClockSource.NATIVE_EXCHANGE
                quotes[symbol]=mono()*1000
                finish_hold(symbol);holds[symbol]=mono()*1000
            else:
                item,base_q,_,_=build(c.us,38,symbol=symbol)
                rr=feed(symbol,base_q.last,base_q.bid,base_q.ask,variant=variant)
                if symbol in conflicting:
                    assert rr.ingress_status=="NO_VERIFIED_TRADE" and rr.unrouted==rr.queued==0 and read(symbol) is None
                    continue
                assert rr.unrouted==1 and rr.queued==rr.overflow==0 and read(symbol) is not None
                candidate_quotes.append(symbol)
        assert len(sends)==cap and len(s.transport.submitted)==cap and len(s.pump._acked)==cap
        assert all(b["send_ms"]+0.001>=a["send_ms"]+500 for a,b in zip(sends,sends[1:]))
        assert [q["symbol"] for q in sends]==list(expected_order)
        if mode!="clean":
            assert target not in holds and len(holds)==n-1 and c.symbol not in candidate_quotes
            _,base_q,_,_=build(c.us,38,symbol=c.symbol)
            rr=feed(c.symbol,base_q.last,base_q.bid,base_q.ask,variant="plain")
            assert rr.unrouted==1 and read(c.symbol) is not None
            c.inputs["quote"]=read(c.symbol)
            assert p.reserve(entry)=="US_PROTECTION_COVERAGE_UNPROVEN"
            assert c.count(c.buy.reserved)==0 and c.count(c.g.dispatch_journal)==0
            rr=feed(target,variant="same")
            assert rr.queued==1 and read(target) is not None
            quotes[target]=mono()*1000
            finish_hold(target);holds[target]=mono()*1000
        expected_holds=n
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
        # Every actual frozen candidate's native quote/timing/existing policy
        # captured again at the common post-subscription decision boundary.
        accepted=[]
        for symbol in candidates:
            item,base_q,_,_=build(c.us,38,symbol=symbol)
            rr=feed(symbol,base_q.last,base_q.bid,base_q.ask,variant="plain" if symbol==c.symbol else None)
            assert rr.unrouted==1 and rr.queued==rr.overflow==0
            q=read(symbol);assert q is not None
            if symbol==c.symbol:c.inputs["quote"]=q
            row=next(x for x in c.snapshot.selection.pool.rows if x.symbol==symbol)
            policy=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=symbol,atr_pct=row.value,
                atr_status=row.status,rank_final30=c.snapshot.selection.final_symbols.index(symbol)+1))
            timing=evaluate_us_entry_advisory(item,quote=q,now=c.now,style="ENTRY_PULLBACK",prep=PREP,
                thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
            reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=symbol,style="ENTRY_PULLBACK",
                now=c.now,final_qty=2,**policy)
            assert timing["state"]=="READY" and reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED" and admission is not None
            accepted.append(symbol)
        assert len(accepted)==8
        clock()
        buy_start=mono()
        assert p.reserve(entry)=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        permit,checks=p.arm();assert permit is not None
        bf=FakeTransport("lost_ack")
        assert rt.dispatch_buy_fake(permit,bf,**checks)=="FAKE_ACK_LOST"
        buy_ms=(mono()-buy_start)*1000
        assert rt.dispatch_buy_fake(permit,bf,**checks)=="PERMIT_INVALID_OR_SPENT" and bf.requests==["a"]
        buy_ident=c.inputs["identity"];price=c.inputs["limit_price"]
        # Existing same-account protective path, no new authority.
        healthy=c.held[1];assert healthy in holds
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
        assert ack(rt,buy_ident,c.symbol,"a","a","000092","BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
        assert ack(rt,ident,healthy,"priority-healthy","priority-healthy","000093","SELL")=="ACK_BOUND_NO_DISPATCH"
        for side,identity,symbol,attempt,broker,qtys,px in (("BUY",buy_ident,c.symbol,"a","000092",(1,2),str(price)),
                ("SELL",ident,healthy,"priority-healthy","000093",(4,10),"93")):
            for qty in qtys:
                obs=receipt(identity,attempt,broker,side,qtys[-1],qty,px)
                d=rt.receipts.receive(identity=identity,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
                assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED"
        with c.engine.connect() as db:
            rows=db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional,applications.c.priced_qty)).all()
            assert sorted(tuple(x) for x in rows)==[("BUY",2,price*2,2),("SELL",10,Decimal(930),10)]
            h=db.execute(sa.select(c.g.custody).filter_by(market="US",account=c.account,symbol=healthy)).mappings().one()
            assert (h["holding"],h["orderable"])==(0,0)
            cash=db.execute(sa.select(c.buy.cash).filter_by(market="US",account=c.account)).mappings().one()
            assert cash["uncertain"] is True
        assert len(markers)==(0 if mode=="clean" else 6) and all(x["ingress"]=="NO_VERIFIED_TRADE" for x in markers)
        assert c.count(evidence)==4 and c.count(c.g.receipts)==4 and len(calls)==1 and c.count(c.buy.reserved)==1
        whole_ms=mono()*1000
        print("US695_PAIR_CANDIDATE "+json.dumps(dict(n=n,arm=arm,cap=cap,authorized=len(symbols),order=sends,
            startup_ms=startup_ms,owner_term=owner.term,case=mode,markers=markers,contradictory_hold=target,contradictory_entry=c.symbol,first_quote_ms=min(quotes.values()),last_quote_ms=max(quotes.values()),
            first_hold_ms=min(holds.values()),last_hold_ms=max(holds.values()),whole_ms=whole_ms,
            healthy_quote_to_fake_ms=healthy_ms,buy_reserve_to_fake_ms=buy_ms,
            actual_candidates=len(accepted),healthy_qty=10,healthy_gross="930",buy_qty=2,buy_gross=str(price*2),
            source_calls=len(calls),fake=2,duplicate=0,cash_uncertain=True,auth=False,startup_sql=startup_sql,
            total_sql=len(sql),dml=sum(x.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")) for x in sql)),sort_keys=True),flush=True)
    finally:p.doCleanups()
if __name__=="__main__":
    scenario(int(sys.argv[1]),sys.argv[2],sys.argv[3])
