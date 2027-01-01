"""Actual isolated prior-date acquisition witness and optional proof negatives.
No schema or order authority. Previous owner is actual local registry/socket history;
all source data synthetic and authenticated claims unproven outside fixture.
"""
import os,sys,json
from contextlib import ExitStack
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4 import ws_reconnect_coordinator as coordinator
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
from trader.compact_core_v4.ws_retry import NativeSubscriptionPump
from test_balance_poll import witness
from test_us_prepared_protection_gate import PreparedCoverage
import test_isolated_ws_supervisor as wire
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"

def scenario(name):
    p=PreparedCoverage("test_actual_prepared_bridge_ACK_packet_and_reconnect_never_reuse_clock")
    c=p.start(5)
    try:
        rt=c.runtime;scope=c.us
        oldscope=scope if name=="same" else replace(scope,trading_date=scope.trading_date-timedelta(days=1))
        if name=="cross-epoch":oldscope=replace(oldscope,epoch="fixture-previous-epoch")
        oldnow=c.now-(timedelta(minutes=2) if name=="same" else timedelta(days=1))
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner();fp=sha256(b"fixture-prior-date").hexdigest()
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        oldowner=WSOwner(oldscope,"previous","previous-date-generation",1)
        old=IsolatedNativeSocketSupervisor(registry,gate,oldowner,FixtureNativeSocket(),
            (NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
        assert old.start(**flags);p.addCleanup(old.stop)
        key=old.send_step(now_mono=0.);assert key
        old.transport.incoming.append(wire.ack(key));assert old.receive_step(received_at=oldnow,now_mono=.1).status=="ACK"
        old.transport.incoming.append(c.native_packet(c.held[0],oldnow,100));assert old.receive_step(received_at=oldnow,now_mono=.2).status=="TRADE"
        native_rows=tuple(CustodyRow(x,10,10) for x in c.held)
        calls=[]
        def source(s,now):
            calls.append(s.trading_date.isoformat())
            return witness(s,c.account,now,native_rows)
        if name=="no-fresh":
            prior=IsolatedBalancePoll(c.g,lambda:oldnow).poll(scope=oldscope,writer_term=1,read_balance=lambda s:source(s,oldnow))
            assert prior.status=="BALANCE_SOURCE_VERIFIED"
        candidates=(c.symbol,)+tuple(sorted(rt._workset.entry_candidates-{c.symbol}))
        symbols=candidates+c.held;sent_factories=[]
        def factory():
            t=FixtureNativeSocket();sent_factories.append(t)
            if len(sent_factories)==1 and name=="failed-open":t.closed=True
            if len(sent_factories)==1 and name=="unknown-open":
                t.close_proven=False
                def uncertain():raise OSError("fixture physical open uncertainty")
                t.open=uncertain
            return t
        coord=coordinator.IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(x,"NASDAQ") for x in symbols),transport_factory=factory,
            owner_id="current",credential_fingerprint=fp,max_subscriptions=len(symbols),capacity_per_symbol=4)
        p.addCleanup(lambda:coord.supervisor.stop() if coord.supervisor else None)
        assert coord.step(now_mono=0.,**flags)=="OWNER_ACTIVE" and sent_factories==[]
        assert old.stop()
        def ownership():
            with c.engine.connect() as db:
                return dict(db.execute(sa.select(registry.owners).filter_by(key=registry.key(scope))).mappings().one()),dict(
                    db.execute(sa.select(registry.credentials).filter_by(fingerprint=fp)).mappings().one())
        prior,cred=ownership()
        assert prior["token"]==registry.token(oldowner) and prior["active"] is False and cred["token"] is None
        tick=2.
        if name=="race":
            other=IsolatedNativeSocketSupervisor(registry,gate,WSOwner(scope,"competitor","competing-generation",2),
                FixtureNativeSocket(),(NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
            assert other.start(**flags) and other.stop()
            stale=IsolatedNativeSocketSupervisor(registry,gate,WSOwner(scope,"stale","stale-term2",2),
                FixtureNativeSocket(),(NativeSubscription(c.held[0],"NASDAQ"),),max_subscriptions=1,credential_fingerprint=fp)
            assert not stale.start(**flags) and stale.transport.open_calls==0
            assert ownership()[0]["token"]==registry.token(other.owner)
        gen=sha256(oldowner.generation.encode()).hexdigest()
        if name in ("malformed","foreign","fingerprint","missing-generation"):
            with c.engine.begin() as db:
                if name=="malformed":db.execute(registry.owners.update().filter_by(key=registry.key(scope)).values(token=prior["token"]+" "))
                if name=="foreign":
                    wrong=WSOwner(replace(oldscope,account="practice:foreign"),oldowner.owner_id,oldowner.generation,oldowner.term)
                    db.execute(registry.owners.update().filter_by(key=registry.key(scope)).values(token=registry.token(wrong)))
                if name=="fingerprint":db.execute(registry.owners.update().filter_by(key=registry.key(scope)).values(credential_fingerprint="e"*64))
                if name=="missing-generation":db.execute(registry.generations.delete().filter_by(key=registry.key(scope),generation_key=gen))
        if name=="clock-date":c.now-=timedelta(days=1)
        def fresh():
            result=rt.refresh_pb1_balance_source(read_balance=lambda s:source(s,c.now))
            assert result.source_status=="BALANCE_SOURCE_VERIFIED"
        if name!="no-fresh":fresh()
        if name=="expired":c.now+=timedelta(seconds=31)
        original=IsolatedWSLeaseRegistry._optional_priority_predecessor
        original_acquire=IsolatedWSLeaseRegistry._acquire_fresh_with_priority_predecessor
        original_hint=NativeSubscriptionPump.prioritize_holdings
        original_bridge=coordinator.IsolatedNativeQuoteRuntimeBridge
        captures=[];sql_errors=[];armed=[];outer_settings=[];hook_hits=[]
        def captured(self,db,owner,row,**kw):
            # For the optional timeout test, establish an already tighter
            # setting in this actual acquisition transaction before witness.
            if name=="tight-timeout":
                db.exec_driver_sql("SET LOCAL statement_timeout='40ms'")
            result=original(self,db,owner,row,**kw)
            captures.append(result is not None)
            if name=="tight-timeout":
                outer_settings.append(db.exec_driver_sql("SHOW statement_timeout").scalar_one())
            if name=="commit-fail" and result is not None:armed.append(True)
            return result
        def sql_fault(conn,cursor,sql,params,context,many):
            if name not in ("sql-fault","sql-timeout","tight-timeout"):return
            if "SELECT cc_v4_iso_ws_generation.generation_key" in sql:
                try:conn.exec_driver_sql("SELECT 1/0" if name=="sql-fault" else "SELECT pg_sleep(.2)")
                except sa.exc.DBAPIError as exc:
                    sql_errors.append(getattr(exc.orig,"pgcode",None));raise
        def fail_commit(conn):
            if name=="commit-fail" and armed:
                armed.clear();raise RuntimeError("fixture acquisition transaction commit failure")
        def uncertain(self,owner,**kw):
            ok,w=original_acquire(self,owner,**kw)
            if name=="uncertain-commit":
                assert ok and w is not None
                raise OSError("fixture commit response lost after actual commit")
            return ok,w
        def hint(pump,owner,proof):
            result=original_hint(pump,owner,proof);hook_hits.append(result.status)
            if name=="post-source-replacement":fresh()
            return result
        def bridge(*a,**kw):
            if name=="bridge-fail":raise ValueError("fixture native bridge rejected")
            return original_bridge(*a,**kw)
        with ExitStack() as stack:
            stack.enter_context(patch.object(IsolatedWSLeaseRegistry,"_optional_priority_predecessor",captured))
            stack.enter_context(patch.object(IsolatedWSLeaseRegistry,"_acquire_fresh_with_priority_predecessor",uncertain))
            stack.enter_context(patch.object(NativeSubscriptionPump,"prioritize_holdings",hint))
            if name=="bridge-fail":stack.enter_context(patch.object(coordinator,"IsolatedNativeQuoteRuntimeBridge",bridge))
            sa.event.listen(c.engine,"before_cursor_execute",sql_fault);stack.callback(sa.event.remove,c.engine,"before_cursor_execute",sql_fault)
            sa.event.listen(c.engine,"commit",fail_commit);stack.callback(sa.event.remove,c.engine,"commit",fail_commit)
            start=perf_counter();status=coord.step(now_mono=tick,**flags);startup=(perf_counter()-start)*1000
        s=coord.supervisor;assert s is not None and len(sent_factories)==1
        failure=name in ("commit-fail","uncertain-commit","failed-open","unknown-open","bridge-fail")
        original_keys=tuple(NativeSubscription(x,"NASDAQ").key("US") for x in symbols)
        expected_priority=name=="valid"
        if failure:
            assert status==("RUNTIME_GENERATION_BIND_UNPROVEN" if name=="bridge-fail" else "OWNER_ACQUIRE_OR_SOCKET_UNPROVEN")
            assert coord.initial_holding_priority is None and s._priority_predecessor is None
            assert s.transport.submitted==[] and hook_hits==[] and captures==[True]
            now,cred=ownership()
            if name=="commit-fail":
                assert now["term"]==1 and not now["active"] and cred["token"] is None and s.transport.open_calls==0
            elif name=="uncertain-commit":
                assert now["term"]==2 and now["active"] and cred["token"]==now["token"] and s.transport.open_calls==0
                assert registry.reconnect_admission(scope,credential_fingerprint=fp)==("OWNER_ACTIVE",2)
            elif name=="unknown-open":
                assert now["term"]==2 and now["active"] and cred["token"]==now["token"]
                assert coord.step(now_mono=4,**flags)=="DISCONNECT_UNPROVEN" and len(sent_factories)==1
                s.transport.close_proven=True
            else:
                assert now["term"]==2 and not now["active"] and cred["token"] is None
                # Once the original new-date acquisition is committed and
                # retired, another attempt has same-date predecessor only.
                assert coord.step(now_mono=4,**flags)=="RECONNECTED"
                assert coord.supervisor.owner.term==3 and coord.initial_holding_priority is None
                assert coord.supervisor.pump.keys==original_keys and coord.supervisor.transport.submitted==[]
        else:
            assert status=="RECONNECTED" and registry.is_current(s.owner,credential_fingerprint=fp)
            assert s.owner.term==(3 if name=="race" else 2) and s._take_first_priority_predecessor() is None
            if expected_priority:
                assert coord.initial_holding_priority.status=="PRIORITY_APPLIED" and captures==[True] and hook_hits==["PRIORITY_APPLIED"]
                assert s.pump.keys==tuple(NativeSubscription(x,"NASDAQ").key("US") for x in c.held+candidates)
            else:
                assert s.pump.keys==original_keys
                if name in ("no-fresh","expired","clock-date","post-source-replacement"):
                    assert captures==[True] and coord.initial_holding_priority.status=="HOLDINGS_SOURCE_UNPROVEN"
                else:
                    assert captures==[False] and coord.initial_holding_priority is None
        if name=="sql-fault":assert sql_errors==["22012"]
        if name in ("sql-timeout","tight-timeout"):assert sql_errors==["57014"]
        if name=="tight-timeout":assert outer_settings==["40ms"]
        assert c.count(c.g.reservations)==c.count(c.buy.reserved)==c.count(c.g.dispatch_journal)==0
        assert all(t.submitted==[] for t in sent_factories)
        print("US704_PRIOR_DATE_ADVERSE "+json.dumps(dict(case=name,committed_witness_capture=captures,status=status,
            hint=expected_priority,sql_errors=sql_errors,outer_settings=outer_settings,startup_ms=startup,
            factories=len(sent_factories),source_calls=len(calls),orders=0,authority=False),sort_keys=True),flush=True)
    finally:p.doCleanups()
if __name__=="__main__":scenario(sys.argv[1])
