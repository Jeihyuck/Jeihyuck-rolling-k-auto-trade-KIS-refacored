"""Isolated generation lifecycle atomicity, actual native ingress and bounded cost."""
import os,math,statistics,unittest
from contextlib import contextmanager
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter
from unittest.mock import patch
import sqlalchemy as sa
from test_isolated_ws_supervisor import SupervisorTest,ack,trade
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription

from trader.compact_core_v4.decision_events import ClockSource
from test_us_prepared_lifecycle import PreparedLifecycle
from datetime import timedelta


def genuine_native(key,now,malformed=False):
    symbol=key[1][4:]
    frame=PreparedLifecycle.native_packet(symbol,now-timedelta(seconds=1),203.5,malformed=malformed)
    return frame.replace("DNAS"+symbol,key[1],1)


class WSGenerationLifecycle(SupervisorTest):
    def rows(self):
        with self.engine.connect() as db:
            return list(db.execute(sa.select(self.registry.generation_lifecycle)).mappings())

    def successor(self):
        return self.make(owner=WSOwner(self.scope,"successor","g2",2),gate=ScopedWSOwner())

    @contextmanager
    def fault(self,kind):
        table=self.registry.generation_lifecycle.name
        if self.engine.dialect.name=="postgresql":
            name="fixture_generation_lifecycle_"+kind.lower()
            with self.engine.begin() as db:
                db.execute(sa.text(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK (event_kind <> '{kind}')"))
            try:yield
            finally:
                with self.engine.begin() as db:db.execute(sa.text(f"ALTER TABLE {table} DROP CONSTRAINT {name}"))
        else:
            def reject(conn,cursor,statement,parameters,context,many):
                if statement.lstrip().lower().startswith("insert into "+table) and kind in str(parameters):
                    raise RuntimeError("fixture lifecycle post-insert failure")
            sa.event.listen(self.engine,"after_cursor_execute",reject)
            try:yield
            finally:sa.event.remove(self.engine,"after_cursor_execute",reject)

    def native(self,s,count=1,*,malformed=False):
        key=s.send_step(now_mono=1);self.assertIsNotNone(key)
        self.assertEqual("ACK",self.feed(s,ack(key),1.1).status)
        if malformed:
            rejected=self.feed(s,genuine_native(key,self.now,malformed=True),1.15).quotes
            self.assertTrue(all(v.event.clock_source is not ClockSource.NATIVE_EXCHANGE for v in rejected))
        result=[]
        for n in range(count):
            res=self.feed(s,genuine_native(key,self.now),1.2+n*.01)
            self.assertEqual(1,len(res.quotes),res.status)
            self.assertEqual(ClockSource.NATIVE_EXCHANGE,res.quotes[0].event.clock_source)
            self.assertEqual(1,(res.quotes[0].event.observed_at-res.quotes[0].event.source_at).total_seconds())
            result.append(res.quotes[0])
        return result

    def test_actual_acquire_and_retire_atomic_failure_retry(self):
        from trader.compact_core_v4.ws_owner import native_quote_witness_digest
        s=self.make()
        with self.fault("ACQUIRED"):
            with self.assertRaises((sa.exc.SQLAlchemyError,RuntimeError)):s.start(**self.flags)
        with self.engine.connect() as db:
            for table in (self.registry.owners,self.registry.credentials,self.registry.generations,self.registry.generation_lifecycle):
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(table)).scalar_one())
        self.assertEqual(0,s.transport.open_calls);self.assertFalse(s._claimed)
        self.assertTrue(s.start(**self.flags));self.assertFalse(s.start(**self.flags))
        acq=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)
        self.assertIsNotNone(acq);self.assertIsNone(acq["retired"]);self.assertIsNone(acq["acquired"]["runtime"])
        from trader.compact_core_v4.ws_generation_provenance import digest
        self.assertEqual(s._acquired_provenance_digest,digest(acq["acquired"]))
        credential=self.registry.credentials;c_where=credential.c.fingerprint==self.fingerprint
        with self.engine.begin() as db:db.execute(credential.update().where(c_where).values(token="foreign-fixture-token"))
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        with self.engine.begin() as db:db.execute(credential.update().where(c_where).values(token=self.registry.token(self.owner)))
        self.assertEqual(acq,self.registry.read_generation_lifecycle(self.scope,self.owner.generation))

        q=self.native(s,malformed=True)[0]
        self.wall+=1
        with patch.object(s.transport,"close",wraps=s.transport.close) as closer:
            with self.fault("RETIRED"):
                with self.assertRaises((sa.exc.SQLAlchemyError,RuntimeError)):s.stop()
                self.assertTrue(s._claimed and s._verified_physical_stop)
                self.assertTrue(s.transport.closed);self.assertFalse(self.gate.is_current(self.owner))
                self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
                self.assertEqual(acq,self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
                exact=s._retirement_envelope;self.assertIsNotNone(exact)
                contender=self.successor();self.assertFalse(contender.start(**self.flags));self.assertEqual(0,contender.transport.open_calls)
                self.assertEqual(1,closer.call_count)
            self.assertTrue(s.stop());self.assertEqual(1,closer.call_count)
        lifecycle=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)
        self.assertEqual(acq["acquired"],lifecycle["acquired"])
        r=lifecycle["retired"];self.assertTrue(r["verified_disconnect"]);self.assertTrue(r["registry_chronology_qualified"])
        self.assertTrue(r["acquired_digest_matches_supervisor"]);self.assertFalse(r["runtime_binding_verified"])
        with self.engine.begin() as db:db.execute(credential.update().where(c_where).values(token=self.registry.token(self.owner)))
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        with self.engine.begin() as db:db.execute(credential.update().where(c_where).values(token=None))
        self.assertEqual(lifecycle,self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        envelope=r["native_envelope"];self.assertTrue(envelope["complete"])
        self.assertEqual(1,len(envelope["symbols"]));row=envelope["symbols"][0]
        self.assertEqual(1,row["count"])
        self.assertEqual(native_quote_witness_digest(q),row["witnesses"][0]["digest"])
        self.assertEqual(exact.symbols[0].witnesses[0].digest,row["witnesses"][0]["digest"])
        self.assertEqual(2,len(self.rows()))
        self.assertTrue(contender.start(**self.flags));self.assertTrue(contender.stop())
        self.assertEqual(lifecycle,self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        print("V4_WS_LIFECYCLE_ATOMIC",dict(backend=self.engine.dialect.name,acquire_fault_no_socket=True,
            retire_fault_owner_credential_retained=True,verified_physical_stop_retained=True,same_envelope_retry=True,
            exact_retirement_once=True,competitor_before_retry_open0=True,malformed_native_clock_not_counted=True),flush=True)

    def test_corrupt_acquisition_stop_pending_and_exact_repair_retry(self):
        from trader.compact_core_v4.ws_generation_provenance import digest
        s=self.make();self.assertTrue(s.start(**self.flags));self.native(s)
        t=self.registry.generation_lifecycle
        with self.engine.begin() as db:
            original=dict(db.execute(sa.select(t).where(t.c.event_kind=="ACQUIRED")).mappings().one())
            body=deepcopy(original["body"]);body["identity"]["term"]=2
            db.execute(t.update().where(t.c.event_kind=="ACQUIRED").values(body=body,digest=digest(body)))
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        with patch.object(s.transport,"close",wraps=s.transport.close) as closer:
            self.assertFalse(s.stop());self.assertTrue(s._claimed and s._verified_physical_stop)
            self.assertEqual(1,closer.call_count);self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
            contender=self.successor();self.assertFalse(contender.start(**self.flags));self.assertEqual(0,contender.transport.open_calls)
            self.assertEqual(1,len(self.rows()));captured=s._retirement_envelope
            for field,value in (("phase","TRADE_PM"),("registry_clock",dict(original["body"]["registry_clock"],observed_us=1))):
                coherent=deepcopy(original["body"]);coherent[field]=value
                with self.engine.begin() as db:db.execute(t.update().where(t.c.event_kind=="ACQUIRED").values(body=coherent,digest=digest(coherent)))
                self.assertFalse(s.stop());self.assertEqual(1,closer.call_count)
                self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint));self.assertEqual(1,len(self.rows()))
            with self.engine.begin() as db:
                db.execute(t.update().where(t.c.event_kind=="ACQUIRED").values(body=original["body"],digest=original["digest"]))
            self.assertTrue(s.stop());self.assertEqual(1,closer.call_count)
        life=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)
        self.assertIsNotNone(life);self.assertEqual(captured.symbols[0].witnesses[0].digest,
            life["retired"]["native_envelope"]["symbols"][0]["witnesses"][0]["digest"])
        with self.engine.begin() as db:
            original=dict(db.execute(sa.select(t).where(t.c.event_kind=="RETIRED")).mappings().one())
            body=deepcopy(original["body"]);body["verified_disconnect"]=False
            db.execute(t.update().where(t.c.event_kind=="RETIRED").values(body=body,digest=digest(body)))
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        with self.engine.begin() as db:
            db.execute(t.update().where(t.c.event_kind=="RETIRED").values(body=original["body"],digest=original["digest"]))
        self.assertEqual(life,self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        self.assertTrue(contender.start(**self.flags));self.assertTrue(contender.stop())
        print("V4_WS_LIFECYCLE_CORRUPT",dict(backend=self.engine.dialect.name,corrupt_matching_acquisition_stop_pending=True,
            actual_physical_stop=True,wrong_new_owner_open0=True,exact_retry_same_envelope=True,coherent_acquired_phase_and_clock_hold=True,coherent_retired_fault_denied=True),flush=True)

    def test_unverified_stop_overflow_and_invalid_registry_clock(self):
        from trader.compact_core_v4.ws_owner import NATIVE_PROVENANCE_PER_SYMBOL,native_quote_witness_digest
        s=self.make(transport=FixtureNativeSocket(close_proven=False))
        self.assertTrue(s.start(**self.flags))
        accepted=self.native(s,NATIVE_PROVENANCE_PER_SYMBOL+4)
        self.assertFalse(s.stop());self.assertTrue(s._claimed);self.assertFalse(s._verified_physical_stop)
        self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation)["retired"])
        pending=self.gate.native_retirement_envelope(self.owner)
        self.assertFalse(pending.complete);self.assertTrue(pending.overflow);self.assertFalse(pending.invalid)
        contender=self.successor();self.assertFalse(contender.start(**self.flags));self.assertEqual(0,contender.transport.open_calls)
        s.transport.close_proven=True;self.wall=float("nan")
        self.assertTrue(s.stop())
        r=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)["retired"]
        self.assertTrue(r["verified_disconnect"]);self.assertFalse(r["registry_chronology_qualified"])
        self.assertIsNone(r["registry_clock"]["observed_us"])
        self.assertFalse(r["native_envelope"]["complete"]);self.assertTrue(r["native_envelope"]["overflow"])
        row=r["native_envelope"]["symbols"][0]
        self.assertEqual(len(accepted),row["count"]);self.assertEqual(NATIVE_PROVENANCE_PER_SYMBOL,len(row["witnesses"]))
        self.assertEqual(native_quote_witness_digest(accepted[-1]),row["witnesses"][-1]["digest"])
        self.assertEqual(pending.symbols[0].witnesses[-1].digest,row["witnesses"][-1]["digest"])
        self.wall=1_800_000_001.0
        self.assertTrue(contender.start(**self.flags));self.assertTrue(contender.stop())
        print("V4_WS_LIFECYCLE_OVERFLOW",dict(backend=self.engine.dialect.name,physical_unverified_retained=True,
            incomplete_bounded_envelope=True,accepted=len(accepted),retained=len(row["witnesses"]),
            invalid_registry_clock_unqualified=True,verified_close_retires_without_historical_credit=True,competing_socket0_until_close=True),flush=True)

    def test_legacy_no_backfill_and_injected_envelope_not_credited(self):
        from trader.compact_core_v4.ws_owner import NativeRetirementEnvelope
        # Genuine predecessor acquire implementation (immutable a18 blob),
        # no simulated deletion of a known new acquisition.
        from pathlib import Path
        from importlib.util import spec_from_file_location,module_from_spec
        from types import MethodType
        p=Path(__file__).with_name("ws_legacy_registry_fixture.py")
        spec=spec_from_file_location("trader.compact_core_v4._ws_legacy_registry_fixture",p)
        legacy=module_from_spec(spec);spec.loader.exec_module(legacy)
        prior=legacy.IsolatedWSLeaseRegistry
        def old_fresh(owner,**kw):
            kw.pop("_runtime");kw.pop("_native_supervisor")
            return prior.acquire_fresh(self.registry,owner,**kw)
        s=self.make()
        with patch.object(self.registry,"acquire",MethodType(prior.acquire,self.registry)),patch.object(self.registry,"acquire_fresh",side_effect=old_fresh):
            self.assertTrue(s.start(**self.flags))
        self.assertIsNone(s._acquired_provenance_digest);self.native(s)
        self.assertEqual([],self.rows())
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        self.assertTrue(s.stop());self.assertEqual([],self.rows())
        self.assertIsNone(self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        new=WSOwner(self.scope,"new","g2",2)
        self.assertTrue(self.registry.acquire(new,**self.flags))
        fake=NativeRetirementEnvelope(new,True,False,False,())
        self.assertTrue(self.registry.retire(new,verified_disconnect=True,_native_envelope=fake))
        life=self.registry.read_generation_lifecycle(self.scope,new.generation)
        self.assertIsNone(life["acquired"]["runtime"])
        self.assertIsNone(life["retired"]["native_envelope"])
        self.assertEqual(2,len(self.rows()))
        print("V4_WS_LIFECYCLE_LEGACY",dict(backend=self.engine.dialect.name,old_generation_no_backfill=True,
            legacy_physical_retire_preserved=True,caller_constructed_envelope_denied=True,new_generic_unqualified=True),flush=True)

    def test_known_new_missing_and_lost_envelope_cannot_bypass_acquisition(self):
        from trader.compact_core_v4.ws_generation_provenance import digest
        s=self.make();self.assertTrue(s.start(**self.flags));self.native(s)
        t=self.registry.generation_lifecycle
        with self.engine.begin() as db:
            saved=dict(db.execute(sa.select(t).where(t.c.event_kind=="ACQUIRED")).mappings().one())
            db.execute(t.delete().where(t.c.event_kind=="ACQUIRED"))
        self.assertIsNotNone(s._acquired_provenance_digest)
        with patch.object(s.transport,"close",wraps=s.transport.close) as closer:
            self.assertFalse(s.stop());self.assertTrue(s._claimed and s._verified_physical_stop);self.assertEqual(1,closer.call_count)
            self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
            self.assertEqual([],self.rows());self.assertIsNotNone(s._retirement_envelope)
            contender=self.successor();self.assertFalse(contender.start(**self.flags));self.assertEqual(0,contender.transport.open_calls)
            with self.engine.begin() as db:
                db.execute(t.insert().values(**saved))
            # Lose pending gate copy after actual captured stop, then alter
            # saved acquisition coherently. Exact supervisor integrity is
            # mandatory even when historical native envelope is unavailable.
            self.gate.clear_native_retirement_envelope(self.owner)
            self.assertIsNone(self.gate.native_retirement_envelope(self.owner))
            wrong=deepcopy(saved["body"]);wrong["phase"]="TRADE_PM"
            with self.engine.begin() as db:
                db.execute(t.update().where(t.c.event_kind=="ACQUIRED").values(body=wrong,digest=digest(wrong)))
            self.assertFalse(s.stop());self.assertEqual(1,closer.call_count)
            self.assertTrue(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
            self.assertEqual(1,len(self.rows()));self.assertFalse(contender.start(**self.flags))
            with self.engine.begin() as db:
                db.execute(t.update().where(t.c.event_kind=="ACQUIRED").values(body=saved["body"],digest=saved["digest"]))
            self.assertTrue(s.stop());self.assertEqual(1,closer.call_count)
        r=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)["retired"]
        self.assertTrue(r["acquired_digest_matches_supervisor"]);self.assertIsNone(r["native_envelope"])
        self.assertTrue(r["verified_disconnect"]);self.assertEqual(saved["digest"],r["acquired_digest"])
        self.assertTrue(contender.start(**self.flags));self.assertTrue(contender.stop())
        print("V4_WS_LIFECYCLE_MISSING_AND_LOST",dict(backend=self.engine.dialect.name,
            known_new_missing_acquisition_stop_pending=True,actual_physical_close_once=True,competitor_get0=True,
            lost_envelope_does_not_bypass_digest=True,exact_restored_retry=True,retire_envelope_unavailable=True,
            no_historical_credit=True),flush=True)

    def test_fixture_clock_domain_reopen_unqualified(self):
        from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
        self.assertTrue(self.registry.acquire_fresh(self.owner,credential_fingerprint=self.fingerprint,**self.flags))
        acq=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)
        other=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:self.wall)
        self.assertTrue(other.retire(self.owner,verified_disconnect=True,credential_fingerprint=self.fingerprint))
        life=other.read_generation_lifecycle(self.scope,self.owner.generation)
        self.assertIsNotNone(life);self.assertEqual(acq["acquired"],life["acquired"])
        before,after=life["acquired"]["registry_clock"],life["retired"]["registry_clock"]
        self.assertEqual(before["kind"],after["kind"]);self.assertEqual(before["observed_us"],after["observed_us"])
        self.assertNotEqual(before["domain"],after["domain"])
        self.assertFalse(life["retired"]["registry_chronology_qualified"])
        self.assertFalse(life["retired"]["acquired_digest_matches_supervisor"])
        self.assertFalse(life["retired"]["runtime_binding_verified"]);self.assertIsNone(life["retired"]["native_envelope"])
        print("V4_WS_LIFECYCLE_CLOCK_DOMAIN",dict(backend=self.engine.dialect.name,same_fixture_value=True,distinct_clock_domains=True,
            chronology_unqualified=True,direct_retirement_no_runtime_credit=True),flush=True)

    def test_competing_acquisition_append_only_and_bad_clock(self):
        s=self.make();self.wall=float("nan")
        with self.assertRaises(ValueError):s.start(**self.flags)
        self.assertEqual(0,s.transport.open_calls);self.assertEqual([],self.rows())
        self.wall=1_800_000_000.
        b=self.make(gate=ScopedWSOwner())
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes=[f.result() for f in (pool.submit(s.start,**self.flags),pool.submit(b.start,**self.flags))]
        self.assertCountEqual([True,False],outcomes);winner=s if outcomes[0] else b
        self.assertEqual(1,s.transport.open_calls+b.transport.open_calls);self.assertEqual(1,len(self.rows()))
        old=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)
        self.assertFalse(self.registry.retire(WSOwner(self.scope,"wrong","g1",2),verified_disconnect=True,
            credential_fingerprint=self.fingerprint));self.assertEqual(old,self.registry.read_generation_lifecycle(self.scope,self.owner.generation))
        self.assertTrue(winner.stop());self.assertEqual(2,len(self.rows()))
        self.assertFalse(winner.stop());self.assertEqual(2,len(self.rows()))
        print("V4_WS_LIFECYCLE_COMPETE",dict(backend=self.engine.dialect.name,bad_acquire_clock_no_history=True,
            actual_competing_socket_one=True,immutable_acquire_once=True,wrong_token_retire0=True,retire_once=True),flush=True)


class WSGenerationNativeCost(SupervisorTest):
    def test_same_native_ingress_cost(self):
        fixed=os.getenv("CC_V4_WS_LINEAGE_FIXED")=="1"
        n=int(os.getenv("CC_V4_PM_LOAD","5"))
        subs=[NativeSubscription(f"S{i:02d}","NASDAQ") for i in range(n)]
        s=self.make(subs=subs);self.assertTrue(s.start(**self.flags))
        keys=[]
        for i in range(n):
            key=s.send_step(now_mono=1+i);self.assertIsNotNone(key);keys.append(key)
            self.assertEqual("ACK",self.feed(s,ack(key),1+i+.1).status)
        sql=[0]
        def statement(*args):sql[0]+=1
        sa.event.listen(self.engine,"before_cursor_execute",statement)
        values=[]
        try:
            for rep in range(20):
                start=perf_counter()
                for i,key in enumerate(keys):
                    quotes=self.feed(s,genuine_native(key,self.now),n+2+rep+i*.01).quotes
                    self.assertEqual(1,len(quotes));self.assertEqual(ClockSource.NATIVE_EXCHANGE,quotes[0].event.clock_source)
                    self.assertEqual(1,(quotes[0].event.observed_at-quotes[0].event.source_at).total_seconds())
                values.append((perf_counter()-start)*1000)
        finally:sa.event.remove(self.engine,"before_cursor_execute",statement)
        self.assertEqual(0,sql[0]);self.assertTrue(s.stop())
        if fixed:
            env=self.registry.read_generation_lifecycle(self.scope,self.owner.generation)["retired"]["native_envelope"]
            self.assertFalse(env["complete"]);self.assertTrue(env["overflow"])
            self.assertEqual(n,len(env["symbols"]));self.assertTrue(all(x["count"]==20 and len(x["witnesses"])==16 for x in env["symbols"]))
        vals=sorted(values);self.assertTrue(all(x>0 and math.isfinite(x) for x in vals))
        print("V4_WS_ACCEPTED_NATIVE_COST",dict(load=n,arm="fixed" if fixed else "old",waves=20,accepted_frames=20*n,
            sql_hot_path=0,mean_ms=statistics.mean(vals),p50_ms=statistics.median(vals),p95_ms=vals[math.ceil(.95*len(vals))-1],
            max_ms=vals[-1],bounded_overflow=fixed,no_speed_claim=True),flush=True)
