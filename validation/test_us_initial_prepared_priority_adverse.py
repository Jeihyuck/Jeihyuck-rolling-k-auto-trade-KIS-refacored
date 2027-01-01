"""Adverse source/owner controls for optional initial US held-first hint only."""
import os,sys,json
from contextlib import ExitStack
from datetime import timedelta
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4 import initial_prepared_ws_priority as priority
from trader.compact_core_v4.ws_retry import NativeSubscriptionPump
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from dataclasses import replace
from test_balance_poll import witness
from test_us_prepared_protection_gate import PreparedCoverage
import test_isolated_ws_supervisor as wire
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["CC_V4_ISOLATED_PG"]=="1"
def run(name):
    p=PreparedCoverage("test_actual_prepared_bridge_ACK_packet_and_reconnect_never_reuse_clock")
    c=p.start(5)
    try:
        rt=c.runtime;held=c.held;extra=()
        if name in ("dedicated","dedicated-unknown","legacy"):
            ordinary=[(s,"US_STANDARD","cycle-"+s,10) for s in held]
            if name.startswith("dedicated"):
                extra=(CustodyRow("TQQQ",10,10),)
                with c.engine.begin() as db:
                    db.execute(c.g.custody.insert().values(market="US",account=c.account,symbol="TQQQ",snapshot_id="dedicated-proof",holding=10,orderable=10,uncertain=False))
                    db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,owner="TQQQ_INFINITE",lifecycle="cycle-TQQQ",symbol="TQQQ"))
                ordinary.append(("TQQQ","TQQQ_INFINITE","cycle-TQQQ",10))
            else:extra=(CustodyRow("UNKNOWN",10,10),)
            proof=verify_holdings(scope=c.us,
                broker_rows=tuple(BrokerHolding(c.us,x.symbol,x.holding,x.orderable) for x in tuple(CustodyRow(s,10,10) for s in held)+extra),
                ledger_rows=tuple(OwnershipWitness(c.us,s,o,l,q) for s,o,l,q in ordinary),
                broker_snapshot_complete=True,ledger_scope_verified=True)
            assert bool(proof.blocked)==(name=="legacy")
            rt=c.runtime=c.open(proof,c.expected)
        proof=rt.verified_workset.holding_proof
        calls=[]
        def source(scope):
            calls.append(scope)
            rows=tuple(CustodyRow(s,10,10) for s in held)+extra
            if name=="raw-cap":rows+=tuple(CustodyRow("Z%03d"%i,0,0) for i in range(129))
            return witness(scope,c.account,c.now,rows)
        def refresh():
            result=rt.refresh_pb1_balance_source(read_balance=source)
            assert result.source_status=="BALANCE_SOURCE_VERIFIED";return result
        if name!="no-source":refresh()
        st=c.g.balance_poll_state
        where=sa.and_(st.c.market=="US",st.c.account==c.account)
        if name=="failed":
            bad=rt.refresh_pb1_balance_source(read_balance=lambda s:None)
            assert bad.source_status=="BALANCE_SOURCE_UNVERIFIED"
        if name=="expired":c.now+=timedelta(seconds=31)
        if name=="active":
            with c.engine.begin() as db:db.execute(st.update().where(where).values(active_token="f"*32,lease_until_ms=1800000000000))
        if name=="malformed":
            with c.engine.begin() as db:
                original=db.execute(sa.select(st.c.verified_roster).where(where)).scalar_one()
                db.execute(st.update().where(where).values(verified_roster=dict(original,rows_sha256="f"*64)))
        if name=="foreign-source":
            with c.engine.begin() as db:
                q=db.execute(sa.select(st).where(where)).mappings().one();roster=q["verified_roster"]
                foreign=account_source_digest(replace(c.us,account="practice:foreign"),1,q["verified_token"],roster["observed"],roster["rows_sha256"])
                db.execute(st.update().where(where).values(verified_source_digest=foreign))
        if name=="foreign-rows":
            with c.engine.begin() as db:
                db.execute(c.g.custody.insert().values(market="US",account="foreign",symbol=held[0],snapshot_id="foreign",holding=99,orderable=99,uncertain=False))
                db.execute(c.g.binding.insert().values(market="US",account="foreign",epoch=c.us.epoch,owner="US_STANDARD",lifecycle="foreign",symbol=held[0]))
        if name in ("custody-sha","custody-bool-revision","custody-bool-term"):
            with c.engine.begin() as db:
                q=db.execute(sa.select(c.g.custody).filter_by(market="US",account=c.account,symbol=held[0])).mappings().one()
                proof0=dict(q["account_source_proof"])
                if name=="custody-sha":proof0["rows_sha256"]="f"*64
                if name=="custody-bool-revision":
                    assert q["revision"]==1;proof0["revision"]=True
                if name=="custody-bool-term":
                    assert proof0["term"]==1;proof0["term"]=True
                db.execute(c.g.custody.update().filter_by(market="US",account=c.account,symbol=held[0]).values(account_source_proof=proof0))
        if name=="lease-residual":
            with c.engine.begin() as db:db.execute(st.update().where(where).values(lease_until_ms=1800000000000))
        if name=="duplicate":
            with c.engine.begin() as db:db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,owner="US_STANDARD",lifecycle="alias",symbol=held[0]))
        if name=="custody":
            with c.engine.begin() as db:db.execute(c.g.custody.update().filter_by(market="US",account=c.account,symbol=held[0]).values(revision=c.g.custody.c.revision+1))
        if name=="writer":
            with c.engine.begin() as db:db.execute(c.g.writer.update().filter_by(market="US",account=c.account).values(term=2))
        if name=="dedicated-unknown":
            with c.engine.begin() as db:db.execute(c.g.custody.update().filter_by(market="US",account=c.account,symbol="TQQQ").values(uncertain=True))
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine);p.addCleanup(lambda:registry.metadata.drop_all(c.engine))
        gate=ScopedWSOwner();candidates=(c.symbol,)+tuple(sorted(rt._workset.entry_candidates-{c.symbol}))
        held_symbols=tuple(x.symbol for x in proof.proven)
        if name=="unrostered":held_symbols=held_symbols[:-1]
        symbols=candidates+held_symbols;cap=len(symbols)
        if name=="already":symbols=held_symbols+candidates
        coord=IsolatedWSReconnectCoordinator(registry=registry,gate=gate,runtime=rt,
            subscriptions=tuple(NativeSubscription(x,"NASDAQ") for x in symbols),transport_factory=FixtureNativeSocket,
            owner_id="fixture-704-adverse",credential_fingerprint=sha256(b"fixture-704-adverse").hexdigest(),
            max_subscriptions=cap,capacity_per_symbol=4)
        p.addCleanup(lambda:coord.supervisor.stop() if coord.supervisor else None)
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        counts=[]; original_read=priority._read_current
        original_hint=NativeSubscriptionPump.prioritize_holdings
        original_start=IsolatedNativeSocketSupervisor.start
        original_apply=priority.apply_first_prepared_priority
        hits=[];current_source=[];source_settings=[];source_errors=[]
        def read(rt,s):
            result=original_read(rt,s);counts.append(result is not None)
            if name=="final-expiry" and len(counts)==2:c.now+=timedelta(seconds=31)
            return result
        def locked_registry(table):
            holder=stack.enter_context(c.engine.connect());tx=holder.begin()
            stack.callback(tx.rollback)
            holder.exec_driver_sql("LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE")
        def start_socket(s,**kw):
            result=original_start(s,**kw)
            if result and name in ("owner-lock-pre","credential-lock-pre"):
                locked_registry("cc_v4_iso_ws_owner" if name=="owner-lock-pre" else "cc_v4_iso_ws_credential")
            return result
        def hint(s,owner,hp):
            result=original_hint(s,owner,hp);hits.append(result.status)
            if name in ("owner-lock-post","credential-lock-post"):
                locked_registry("cc_v4_iso_ws_owner" if name=="owner-lock-post" else "cc_v4_iso_ws_credential")
            if name=="replacement":
                with c.engine.connect() as db:current_source.append(db.execute(sa.select(st.c.verified_token).where(where)).scalar_one())
                refresh()
                with c.engine.connect() as db:current_source.append(db.execute(sa.select(st.c.verified_token).where(where)).scalar_one())
                assert current_source[0]!=current_source[1]
            if name=="expiry-post":c.now+=timedelta(seconds=31)
            if name=="backward":c.now-=timedelta(seconds=1)
            if name=="owner-lost":gate.quarantine(owner)
            return result
        def apply(rt,s,b,**kw):
            if name=="pinned":
                key=s.send_step(now_mono=0.)
                assert key==NativeSubscription(symbols[0],"NASDAQ").key("US")
                s.transport.incoming.append(wire.ack(key))
                assert b.receive_step(received_at=c.now,now_mono=.1).ingress_status=="ACK"
            return original_apply(rt,s,b,**kw)
        def configure_tighter_source(conn,cursor,sql,params,context,many):
            if name in ("source-tight-statement","source-tight-lock") and sql.strip()=="SET TRANSACTION READ ONLY":
                conn.exec_driver_sql("SET LOCAL statement_timeout='40ms'")
                conn.exec_driver_sql("SET LOCAL lock_timeout='10ms'")
        def fail_stmt(conn,cursor,sql,params,context,many):
            if name=="db-fault" and "set_config('statement_timeout'" in sql:raise RuntimeError("isolated optional source unavailable")
            if name in ("source-tight-statement","source-tight-lock") and "SELECT cc_v4_iso_writer.epoch" in sql:
                source_settings.append((conn.exec_driver_sql("SHOW statement_timeout").scalar_one(),
                    conn.exec_driver_sql("SHOW lock_timeout").scalar_one()))
                if name=="source-tight-statement":conn.exec_driver_sql("SELECT pg_sleep(.2)")
        def source_error(context):
            if name in ("source-tight-statement","source-tight-lock"):
                source_errors.append(getattr(context.original_exception,"pgcode",None))
        with ExitStack() as stack:
            stack.enter_context(patch.object(priority,"_read_current",read))
            stack.enter_context(patch.object(NativeSubscriptionPump,"prioritize_holdings",hint))
            stack.enter_context(patch.object(IsolatedNativeSocketSupervisor,"start",start_socket))
            stack.enter_context(patch.object(priority,"apply_first_prepared_priority",apply))
            if name in ("db-fault","source-tight-statement","source-tight-lock"):
                sa.event.listen(c.engine,"before_cursor_execute",fail_stmt)
                stack.callback(sa.event.remove,c.engine,"before_cursor_execute",fail_stmt)
            if name in ("source-tight-statement","source-tight-lock"):
                sa.event.listen(c.engine,"after_cursor_execute",configure_tighter_source)
                stack.callback(sa.event.remove,c.engine,"after_cursor_execute",configure_tighter_source)
                sa.event.listen(c.engine,"handle_error",source_error)
                stack.callback(sa.event.remove,c.engine,"handle_error",source_error)
            if name in ("db-lock","source-tight-lock"):
                holder=stack.enter_context(c.engine.connect());tx=holder.begin()
                stack.callback(tx.rollback)
                holder.exec_driver_sql("LOCK TABLE cc_v4_iso_balance_poll IN ACCESS EXCLUSIVE MODE")
            t=perf_counter();assert coord.step(now_mono=0,**flags)=="STARTED";startup=(perf_counter()-t)*1000
        s=coord.supervisor;owner=s.owner;result=coord.initial_holding_priority
        assert result is not None and owner.term==1
        original_keys=tuple(NativeSubscription(x,"NASDAQ").key("US") for x in symbols)
        positive=name in ("valid","dedicated","unrostered","reconnect","foreign-rows")
        if positive:
            assert result.status=="PRIORITY_APPLIED"
            assert s.pump.keys==tuple(NativeSubscription(x,"NASDAQ").key("US") for x in held_symbols+candidates)
            assert result.unrostered_holdings==(proof.proven[-1].symbol,) if name=="unrostered" else not result.unrostered_holdings
            assert counts==[True,True] and hits==["PRIORITY_APPLIED"]
        elif name=="already":
            assert result.status=="PRIORITY_ALREADY_ORDERED_NO_SOURCE_CHECK" and counts==[] and hits==[]
        else:
            assert result.status=="HOLDINGS_SOURCE_UNPROVEN" and s.pump.keys==original_keys and not s.pump.excess
            if name in ("replacement","expiry-post","backward","final-expiry","owner-lost","owner-lock-post","credential-lock-post"):
                assert hits==["PRIORITY_APPLIED"] and len(counts)==2
        if name in ("source-tight-statement","source-tight-lock"):
            assert source_settings==[("40ms","10ms")] and source_errors==(["57014"] if name=="source-tight-statement" else ["55P03"])
            assert counts==[False] and hits==[]
        assert len(s.transport.submitted)==int(name=="pinned")
        assert c.count(c.g.reservations)==0 and c.count(c.buy.reserved)==0 and c.count(c.g.dispatch_journal)==0
        if name=="owner-lost":
            assert s.send_step(now_mono=1) is None and not s.transport.submitted
        if name=="reconnect":
            assert s.stop()
            assert coord.step(now_mono=1,**flags)=="RECONNECT_BACKOFF"
            assert coord.step(now_mono=3,**flags)=="RECONNECTED"
            new=coord.supervisor
            assert new.owner.term==2 and coord.initial_holding_priority is None and new.pump.keys==original_keys
            assert new.transport.submitted==[] and not registry.is_current(owner,credential_fingerprint=coord.fingerprint)
        print("US704_INITIAL_ADVERSE "+json.dumps(dict(case=name,status=result.status,read_count=len(counts),reads=counts,
            explicit_calls=hits,source_calls=len(calls),startup_ms=startup,initial_term=1,preserved_slots=True,
            injected_source_replacement=len(current_source)==2,source_settings=source_settings,source_errors=source_errors,orders=0,auth=False)),flush=True)
    finally:p.doCleanups()
if __name__=="__main__":run(sys.argv[1])
