"""Validation-only actual isolated KR native BUY typed reader query profile.

Synthetic non-policy binding solely to measure the common reader. No market
strategy, target, SELL, generic retry, optimization, or real KIS. Reuses the
prior original native BUY fixture exactly; US proxy is not relabeled.
"""
from collections import defaultdict
from decimal import Decimal
from hashlib import sha256
from math import ceil
from statistics import mean,median
from time import perf_counter_ns
from unittest.mock import patch
import json
import unittest

import sqlalchemy as sa
import test_tp1_native_buy_enrollment_fixture as fixtures
from tp1_common_typed_contract_bridge import SelectedTypedFixtureEnrollmentProbe,read_typed_enrollment
from tp1_native_buy_enrollment_probe import dg,dump
from trader.compact_core_v4.decision_payload import encode


def profile_binding(ident,bar_digest,style,now,native_kr_proof):
    payload={"fixture_profile_no_market_policy":True,"market":"KR","original_buy_cycle":ident.lifecycle_id,
        "event_digest":bar_digest,"entry_style":style,"decision_at":now.isoformat()}
    base={"sha256":dg({"fixture_profile_noncontract_base":True})}
    envelope=dump(payload)
    return dict(candidate_payload=payload,candidate_sha=dg(payload),base_payload=base,legacy_sha=base["sha256"],
        mode="KR_SELECTIVE",entry_style=style,normalized_style=style,buy_event_digest=bar_digest,
        buy_event_at=now.isoformat(),candidate_lifecycle_id=None,candidate_portfolio_epoch_id=native_kr_proof["portfolio_epoch_id"],
        lifecycle_provenance="UNPROVEN_NATIVE_LIFECYCLE",market_envelope_json=envelope,
        market_envelope_sha=sha256(envelope.encode()).hexdigest())


def profile_builder(*,ident,symbol,claim,ctx,native):
    return profile_binding(ident,encode(claim.item)[1],ctx["style"],ctx["now"],native["_kr_buy_proof"])


def profile_verify_current(binding,**kw):
    return binding==profile_builder(**kw)


def profile_verify_history(binding,*,ctx):
    return binding==profile_binding(ctx.identity,ctx.bar_event_digest,ctx.style,ctx.decision_at,ctx.native_kr_buy_proof)


def stats(values):
    x=sorted(values)
    return dict(n=len(x),mean=round(mean(x),4),p50=round(median(x),4),p95=round(x[ceil(.95*len(x))-1],4),max=round(x[-1],4))


class KRCommonTypedReadProfile(fixtures.AtomicFixtureChecks,unittest.TestCase):
    setUp=fixtures.KRAtomicEnrollment.setUp
    tearDown=fixtures.KRAtomicEnrollment.tearDown
    count=fixtures.KRAtomicEnrollment.count
    make=fixtures.KRAtomicEnrollment.make
    make_ws=fixtures.KRAtomicEnrollment.make_ws
    ws_trade=fixtures.KRAtomicEnrollment.ws_trade
    setup_native_buy=fixtures.KRAtomicEnrollment.setup_native_buy

    def confirm_terminal(self,probe,rt,receipt,expected_dg,notional):
        fixtures.AtomicFixtureChecks.confirm_terminal(self,probe,rt,receipt,expected_dg,notional)
        before=self.original_snapshot(rt)
        table_before=[dict(x) for x in self._all(probe.table)]
        g=rt._gateway;physical=dict(market="KR",account=probe.ident.account_id,symbol=probe.symbol)
        state={"sample":None};starts={};query_profiles=defaultdict(lambda:{"ms":[],"rows":[],"sql":None})
        sample_data={"ONE":[],"TWO":[]}

        def record_start(c,cursor,statement,parameters,context,executemany):
            normalized=" ".join(statement.split())
            starts[id(context)]=(perf_counter_ns(),normalized)

        def record_end(c,cursor,statement,parameters,context,executemany):
            began,sql=starts.pop(id(context));ms=(perf_counter_ns()-began)/1e6
            n=cursor.rowcount
            n=n if type(n) is int and n>=0 else None
            state["sample"].append((sql,ms,n))

        def read():
            result=read_typed_enrollment(conn,runtime=rt,enrollment_table=probe.table,identity=probe.ident,
                symbol=probe.symbol,receipt_digest=receipt,verify_historical_adapter=profile_verify_history)
            self.assertEqual(("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",False,2,Decimal(49),"ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE"),
                (result.status,result.order_authorized,result.verified_applied_qty,result.verified_applied_notional,result.price_basis))
            self.assertEqual(probe.contract_sha,result.candidate_sha)
            self.assertEqual(expected_dg,result.enrollment_digest)
            return result.enrollment_digest

        def sample(label,measured):
            nonlocal conn
            with g.engine.begin() as conn:
                writer=g._locked(conn,g.writer,{k:v for k,v in physical.items() if k!="symbol"},"term")
                custody=g._locked(conn,g.custody,physical,"holding")
                self.assertEqual((1,2,False),(writer["term"],custody["holding"],custody["uncertain"]))
                # Writer/custody acquisition excluded from read-only SQL/elapsed;
                # the same existing transaction and locks span both calls.
                state["sample"]=[]
                sa.event.listen(self.engine,"before_cursor_execute",record_start)
                sa.event.listen(self.engine,"after_cursor_execute",record_end)
                began=perf_counter_ns()
                try:
                    d1=read()
                    if label=="TWO":self.assertEqual(d1,read())
                finally:
                    elapsed=(perf_counter_ns()-began)/1e6
                    sa.event.remove(self.engine,"after_cursor_execute",record_end)
                    sa.event.remove(self.engine,"before_cursor_execute",record_start)
                rows=state["sample"]
                self.assertTrue(rows)
                self.assertTrue(all(x[0].upper().startswith("SELECT") for x in rows))
                if measured:
                    sample_data[label].append(dict(overall_ms=round(elapsed,4),sql=len(rows),
                        dbapi_ms=round(sum(x[1] for x in rows),4),rowcounts=[x[2] for x in rows]))
                    for sql,ms,count in rows:
                        digest=sha256(sql.encode()).hexdigest()[:20]
                        q=query_profiles[(label,digest)]
                        self.assertTrue(q["sql"] in (None,sql))
                        q["sql"]=sql;q["ms"].append(ms);q["rows"].append(count)
                state["sample"]=None
        conn=None
        for i in range(4):
            sample("ONE" if i%2==0 else "TWO",False)
        for i in range(30):
            for label in ("ONE","TWO") if i%2==0 else ("TWO","ONE"):sample(label,True)
        self.assertEqual(before,self.original_snapshot(rt))
        self.assertEqual(table_before,[dict(x) for x in self._all(probe.table)])
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.dispatch_journal))
        profile={k:dict(wall=stats([r["overall_ms"] for r in v]),dbapi=stats([r["dbapi_ms"] for r in v]),
            sql_per_sample=sorted(set(r["sql"] for r in v))) for k,v in sample_data.items()}
        print("COMMON_TYPED_PROFILE_SUMMARY",json.dumps({"market":"KR","native_buy_qty":2,"notional":"49",
            "fixture_nonpolicy":True,"same_writer_invocation":True,"warmup":4,"pairs":30,
            "writer_lock_excluded":True,"sell_posts":0,"original_state_unchanged":True,"results":profile},sort_keys=True))
        for (label,digest),q in sorted(query_profiles.items()):
            vals=q["rows"]
            print("COMMON_TYPED_PROFILE_SQL",json.dumps({"mode":label,"shape":digest,"count":len(vals),"rowcounts":sorted(set(vals),key=str),
                "dbapi_ms":stats(q["ms"]),"sql":q["sql"]},sort_keys=True))
        print("COMMON_TYPED_PROFILE_RAW",json.dumps(sample_data,sort_keys=True))

    def _all(self,table):
        with self.engine.connect() as c:return c.execute(sa.select(table)).mappings().all()

    def test_original_native_kr_terminal_common_read_profile(self):
        def factory(runtime,*,ident,symbol,claim,style):
            return SelectedTypedFixtureEnrollmentProbe(runtime,ident=ident,symbol=symbol,claim=claim,style=style,
                build_adapter=profile_builder,verify_current_adapter=profile_verify_current)
        with patch.object(fixtures,"FixtureEnrollmentProbe",side_effect=factory):
            fixtures.KRAtomicEnrollment.test_kr_actual_new_buy_atomic_enrollment_rollback_replay(self)


if __name__=="__main__":
    unittest.main(verbosity=2)
