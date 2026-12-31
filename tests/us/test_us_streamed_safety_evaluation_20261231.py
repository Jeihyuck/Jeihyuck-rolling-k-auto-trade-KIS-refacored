"""Ordered snapshot evaluation: same PG risk state, fake quotes and route only."""
from __future__ import annotations
import statistics,time,os
from copy import deepcopy
from datetime import timezone
from threading import Event,Lock
from unittest.mock import patch
import pytest
import sqlalchemy as sa

from trader.us.runner.ordered_safety_decisions import OrderedSafetyDecisionStream
from trader.us.pb1.us_exit_engine import prepare_exit_position_snapshots,generate_exit_intents,ExitEvaluationBatchReport
from trader.us.runner.protection_coverage import ProtectionCoverageEvidence
from trader.us.strategy_ownership import exclude_non_standard
from tests.us.test_us_atomic_hwm_noop import (
    fixture_db,seed,pos,persisted,comparable,NOW,SYMS,OLD,
)


def test_ordered_stream_never_publishes_partial_duplicate_reordered_decisions():
    a,b={"symbol":"AAA"},{"symbol":"BBB"}
    seen=[]
    stream=OrderedSafetyDecisionStream(lambda rows:(seen.append(rows[0]["symbol"]) or [{"symbol":rows[0]["symbol"],"side":"SELL"}]))
    stream.observe(a)
    with pytest.raises(RuntimeError,match="INCOMPLETE"):
        stream.finish([a,b])
    with pytest.raises(RuntimeError,match="DUPLICATE"):
        stream.observe(a)
    stream.observe(b)
    with pytest.raises(RuntimeError,match="REORDERED"):
        stream.finish([b,a])
    assert stream.finish([a,b])==[{"symbol":"AAA","side":"SELL"},{"symbol":"BBB","side":"SELL"}]
    assert seen==["AAA","BBB"]
    with pytest.raises(RuntimeError,match="DUPLICATE_OR_CLOSED"):
        stream.observe(b)


def test_evaluation_only_stream_does_not_enable_ready_first_or_change_quote_cohort(monkeypatch):
    monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setenv("WSL_RUN_MARKET","US")
    monkeypatch.setenv("US_ORDER_ARMED","1")
    monkeypatch.setenv("US_EXIT_READY_FIRST_ENABLED","1")
    monkeypatch.setenv("US_EXIT_QUOTE_PREFETCH_ENABLED","1")
    monkeypatch.setenv("US_EXIT_QUOTE_PREFETCH_WORKERS","2")
    monkeypatch.setenv("US_EXIT_QUOTE_PREFETCH_DEADLINE_SEC","0.2")
    # No risk writes in quote-only fault fixture.
    monkeypatch.setattr("trader.us.stop_policy_revision.attach_approved_revisions",lambda p:p)
    positions=[{"symbol":s,"exchange":"NASDAQ","entry_price":0,"strategy_owner":"US_STANDARD"}
               for s in ("SLOW","FAST")]
    class Provider:
        concurrent_price_reads_safe=True
        def __init__(self):
            self.release=Event()
            self.calls=[]
        def get_current_price(self,symbol,exchange):
            self.calls.append(symbol)
            if symbol=="SLOW":
                self.release.wait(timeout=2)
            return {"last":99,"asof_epoch":time.time(),"source":"KIS_LIVE","quality":"FRESH"}
    for enabled in (False,True):
        provider=Provider()
        seen=[]; start=time.monotonic()
        try:
            snapshots=prepare_exit_position_snapshots(deepcopy(positions),provider,NOW,
                **({"on_snapshot_ready":lambda p:seen.append((p["symbol"],time.monotonic()-start)),
                    "evaluation_only_callback":True} if enabled else {}))
        finally:
            provider.release.set()
        assert [p["symbol"] for p in snapshots]==["FAST"]
        assert sorted(provider.calls)==["FAST","SLOW"]
        if enabled:
            assert len(seen)==1 and seen[0][0]=="FAST" and seen[0][1]>=0.18


class NativeQuoteFixture:
    concurrent_price_reads_safe=True
    def __init__(self,prices):
        self.prices=prices
        self.quote_time={}
        self.calls=[]
        self.lock=Lock()
    def get_current_price(self,symbol,exchange):
        with self.lock:
            self.calls.append(symbol)
            self.quote_time[symbol]=time.monotonic()
        return {"last":self.prices[symbol],"asof_epoch":time.time(),"source":"KIS_WEBSOCKET",
                "quality":"FRESH"}


def distribution(xs):
    v=sorted(xs)
    return {"mean":statistics.mean(v),"p50":statistics.median(v),
            "p95":v[(95*len(v)+99)//100-1],"max":max(v)}


def replay(e,symbols,prices,*,enabled,prefetch):
    counts={"sql":0,"checkout":0};observed=[];route=[];orders=[]
    provider=NativeQuoteFixture(prices)
    def count(*a):counts["sql"]+=1;time.sleep(.002)
    def checkout(*a):counts["checkout"]+=1;time.sleep(.001)
    sa.event.listen(e,"before_cursor_execute",count)
    sa.event.listen(e,"checkout",checkout)
    try:
        with patch.dict(os.environ,{"US_EXIT_QUOTE_PREFETCH_ENABLED":prefetch,
                 "US_EXIT_QUOTE_PREFETCH_WORKERS":"4",
                 "US_EXIT_QUOTE_PREFETCH_DEADLINE_SEC":"5",
                 "US_EXIT_READY_FIRST_ENABLED":"1",
                 "US_ATOMIC_HWM_NOOP_ENABLED":"1"}), \
             patch("trader.us.protective_stop_obligation.record_confirmed_stop",return_value=True) as obligations:
            # Include a dedicated holding in caller's source roster, but
            # this path must not evaluate or route it as a standard symbol.
            rows=[dict(pos(s),opened_at=OLD) for s in symbols]+[dict(pos("TQQQ"),strategy_owner="TQQQ_INFINITE",opened_at=OLD)]
            standard=exclude_non_standard(rows)
            assert [p["symbol"] for p in standard]==symbols
            start=time.monotonic()
            coverage=ProtectionCoverageEvidence(rows,authoritative=True,observed_mono=start,env="practice",full_roster=True)
            def on_protection(row,outcome,when):
                observed.append((row["symbol"],outcome,when))
                coverage.evaluated(row,outcome=outcome,completed_mono=when,now_epoch=time.time())
            report=ExitEvaluationBatchReport() if enabled else None
            def evaluate(snapshots):
                return generate_exit_intents([],provider=None,now=NOW,prepared_snapshots=snapshots,
                    include_trend_time=False,on_sell_ready=lambda *a:None,on_protection_evaluated=on_protection,
                    **({"batch_report":report} if report else {}))
            stream=OrderedSafetyDecisionStream(evaluate,on_finish=report.finish) if enabled else None
            snaps=prepare_exit_position_snapshots(standard,provider,NOW,
                **({"on_snapshot_ready":stream.observe,"evaluation_only_callback":True} if stream else {}))
            assert not route  # no early order route
            intents=stream.finish(snaps) if stream else evaluate(snaps)
            if report:
                assert report.closed and report.positions_count==len(symbols)
            # Exact legacy late arbitration order: first safety SELL per
            # symbol, canonical route still called only after full pass.
            for intent in intents:
                if intent.get("side")!="SELL":continue
                ident=(intent["symbol"],intent.get("qty"),intent.get("exit_type"),intent.get("exit_reason"))
                route.append(ident)
                orders.append({"status":"FAKE_ACK","symbol":intent["symbol"],"qty":intent.get("qty")})
            elapsed=(time.monotonic()-start)*1000
            result=coverage.result()
            obligations_count=obligations.call_count
    finally:
        sa.event.remove(e,"before_cursor_execute",count);sa.event.remove(e,"checkout",checkout)
    assert len(provider.calls)==len(symbols) and sorted(provider.calls)==sorted(symbols)
    assert [p["symbol"] for p in snaps]==symbols
    assert [symbol for symbol,_,_ in observed]==symbols
    assert len(route)==len(set(row[0] for row in route))
    assert all(o["symbol"]!="TQQQ" for o in orders)
    ages=[(when-provider.quote_time[symbol])*1000 for symbol,_,when in observed]
    return {"snapshot":[comparable(s) for s in snaps],"state":persisted(e),
            "decisions":[(symbol,outcome) for symbol,outcome,_ in observed],
            "route":route,"fake_ack":orders,"obligations":obligations_count,
            "counts":counts,"elapsed_ms":elapsed,"first_age_ms":ages[0],
            "last_age_ms":ages[-1],"ages_ms":ages,
            "valid_evaluations":sum(x.get("status")=="VALID_EVALUATION" for x in result["evaluations"])}


def test_actual_pg_same_input_safety_stream_timing_and_order_parity():
    with fixture_db() as (e,_):
        # Empty authoritative native order table, not SQL exception fallback.
        with e.begin() as conn:
            conn.execute(sa.text("""CREATE TABLE us_orders (
                id TEXT PRIMARY KEY,symbol TEXT,side TEXT,trade_date DATE,status TEXT,
                dry_run BOOLEAN,trading_epoch_id TEXT,updated_at TIMESTAMPTZ,created_at TIMESTAMPTZ
            )"""))
        for prefetch in ("0","1"):
            for n in (5,10,15):
                symbols=SYMS[:n]
                vals=(121.5,113.0,99.5,92.5,96.5)
                prices={symbol:vals[i%len(vals)] for i,symbol in enumerate(symbols)}
                results={False:[],True:[]}
                for rep in range(22):
                    pair={}
                    # Counterbalance host/DB warmup order.
                    for enabled in ((False,True) if rep%2==0 else (True,False)):
                        seed(e,symbols,high=120.0)
                        pair[enabled]=replay(e,symbols,prices,enabled=enabled,prefetch=prefetch)
                        if rep:results[enabled].append(pair[enabled])
                    a,b=pair[False],pair[True]
                    for k in ("snapshot","state","decisions","route","fake_ack","obligations","counts"):
                        assert a[k]==b[k],k
                    assert len(a["route"])>=1
                deltas=[b['elapsed_ms']-a['elapsed_ms'] for a,b in zip(results[False],results[True])]
                print('US_STREAM_SAFETY_PAIRED_WHOLE_DELTA_MS',{'holdings':n,'prefetch':prefetch,'pairs':len(deltas),'candidate_faster':sum(x<0 for x in deltas),'delta':distribution(deltas)})
                for mode,recs in results.items():
                    print("US_STREAM_SAFETY_SAME_INPUT",{"holdings":n,"prefetch":prefetch,
                         "stream":mode,"samples":len(recs),"sql_ms_delay":2,"checkout_ms_delay":1,
                         "counts":recs[-1]["counts"],"route_count":len(recs[-1]["route"]),
                         "valid_evaluations": [r["valid_evaluations"] for r in recs],
                         "first_decision_quote_age_ms":distribution([r["first_age_ms"] for r in recs]),
                         "last_decision_quote_age_ms":distribution([r["last_age_ms"] for r in recs]),
                         "snapshot_decision_late_fake_route_ms":distribution([r["elapsed_ms"] for r in recs])})


def test_stream_aggregate_quality_report_once_and_partial_never_publishes():
    a,b={"symbol":"AAA"},{"symbol":"BBB"}
    report=ExitEvaluationBatchReport()
    def evaluate(rows):
        report.add(len(rows),0,len(rows),[],[{"symbol":row["symbol"]} for row in rows])
        return []
    stream=OrderedSafetyDecisionStream(evaluate,on_finish=report.finish)
    with patch("trader.us.pb1.us_exit_engine._emit_exit_evaluation_summary") as emit:
        stream.observe(a)
        with pytest.raises(RuntimeError,match="INCOMPLETE"):
            stream.finish([a,b])
        emit.assert_not_called()
        stream.observe(b)
        assert stream.finish([a,b])==[]
        emit.assert_called_once_with(2,0,2,[],[a,b])
        with pytest.raises(RuntimeError,match="FINISHED"):
            report.finish()
