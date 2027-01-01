"""Exact isolated V4 native activity report/receipt baseline, no product change.
Uses current original smoke fixtures, not actual account/log values.
"""
import os,sys,json,hashlib,ipaddress,time
from pathlib import Path
from dataclasses import asdict,fields,replace
from collections import Counter
from decimal import Decimal
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("KIS_ENV")=="practice" and os.getenv("DRY_RUN")=="1" and os.getenv("ALLOW_REAL_ORDER")=="0" and os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1"
def guard(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("No external transport/process")
    if event in {"socket.connect","socket.connect_ex"}:
        addr=args[1]
        if not (isinstance(addr,tuple) and addr[:2]==("127.0.0.1",5432)):raise RuntimeError("Only dedicated local PG permitted")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:raise RuntimeError("No external DNS")
sys.addaudithook(guard)
import sqlalchemy as sa
import test_final_original_order_close as original_close
import test_us_cumulative_receipt_recovery as original_repeat
from trader.compact_core_v4.order_activity_review import inspect_attempt_activity
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),default=str)
def statement_summary(statements):
    # These actual methods only issue simple SELECT/DML statements; classify
    # WITH containing DML conservatively too. No DML hidden inside SQL helpers.
    import re
    counts=Counter();writes=[]
    for sql in statements:
        sql=sql.strip().upper()
        op=sql.split(None,1)[0] if sql else "EMPTY"
        counts[op]+=1
        if op in {"INSERT","UPDATE","DELETE","MERGE","TRUNCATE","CREATE","DROP","ALTER"} or op=="WITH" and re.search(r"\b(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|MERGE\s+INTO)\b",sql):
            writes.append(sql.splitlines()[0][:130])
    return dict(sql=len(statements),verbs=dict(counts),writes=len(writes),write_shapes=writes)
def traced(engine,fn):
    statements=[]
    def track(c,cu,s,p,ctx,m):statements.append(s)
    sa.event.listen(engine,"before_cursor_execute",track)
    start=time.perf_counter_ns()
    try:result=fn()
    finally:sa.event.remove(engine,"before_cursor_execute",track)
    return result,statement_summary(statements)|{"wall_ms":(time.perf_counter_ns()-start)/1e6}
def identity_check():
    db=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    try:
        with db.connect() as c:
            name,user,addr,port=c.execute(sa.text("select current_database(),current_user,host(inet_server_addr()),inet_server_port()")).one()
            assert (name,user,port)==("cc_v4_isolated","postgres",5432)
            ip=ipaddress.IPv4Address(addr)
            assert ip.is_loopback or any(ip in ipaddress.IPv4Network(n) for n in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16"))
            assert c.execute(sa.text("select count(*) from information_schema.tables where table_schema='public'")).scalar_one()==0
    finally:db.dispose()
def exact_apps(f,scope):
    with f.engine.connect() as c:
        rows=c.execute(sa.select(applications).where(applications.c.env=="practice",applications.c.market==scope.market,
             applications.c.account_scope==f.account,applications.c.trading_epoch_id==scope.epoch,
             applications.c.broker_trade_date==scope.trading_date)).mappings().all()
        return sorted([dict(x) for x in rows],key=lambda x:x["settlement_key"])
def summarize(rows):
    return {side:dict(qty=sum(x["applied_qty"] for x in rows if x["side"]==side),notional=str(sum((x["applied_notional"] for x in rows if x["side"]==side),Decimal(0))),orders=sum(x["side"]==side for x in rows)) for side in ("BUY","SELL")}
def close_activity(market):
    f=original_close.FinalOriginalOrderClose("test_us_complete_and_scope_or_missing_page_fails_closed")
    f.setUp()
    try:
        cutoff,bal,orders=f.build(market)
        assert isinstance(orders,FinalOrderSnapshot)
        rows=exact_apps(f,f.s);assert len(rows)==3
        assert all(r["price_status"]=="PRICED" or r["priced_qty"]==r["applied_qty"] for r in rows)
        native=summarize(rows)
        assert Decimal(native["SELL"]["notional"])>0 and Decimal(native["BUY"]["notional"])>0
        for side in ("BUY","SELL"):
            assert native[side]["qty"]==sum(x.filled for x in orders.orders if x.side==side)
            assert Decimal(native[side]["notional"])==sum((x.notional for x in orders.orders if x.side==side),Decimal(0))
        manifest=("buy","sell","final")
        def activity():return inspect_attempt_activity(f.g,f.buy,scope=f.s,attempt_ids=manifest)
        (a,cl),metrics=traced(f.engine,lambda:(activity(),f.check(cutoff,bal,orders)))
        assert metrics["writes"]==0 and cl.state=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR" and a.state=="CONFIRMED_ORDER_ACTIVITY"
        assert a.sell.filled_qty==native["SELL"]["qty"] and a.buy.filled_qty==native["BUY"]["qty"]
        assert a.sell.filled_orders==native["SELL"]["orders"]==2 and a.buy.filled_orders==1
        # Existing reports do not emit a priced amount. This is omission,
        # not a claim that they fabricate zero.
        assert "filled_notional" not in asdict(a.sell) and "filled_notional" not in asdict(cl)
        assert not any("notional" in k or "amount" in k for k in asdict(a.sell))
        original=exact_apps(f,f.s)
        sell=next(x for x in original if x["side"]=="SELL")
        with f.engine.begin() as db:
            db.execute(applications.update().where(applications.c.settlement_key==sell["settlement_key"]).values(applied_notional=sell["applied_notional"]+Decimal(1)))
        (bad_activity,bad_close),bad_metrics=traced(f.engine,lambda:(activity(),f.check(cutoff,bal,orders)))
        assert bad_metrics["writes"]==0 and bad_activity==a
        assert bad_close.state=="REVIEW_REQUIRED" and any("FINAL_NATIVE_PRICED_LEDGER_UNPROVEN" in r.reasons for r in bad_close.symbols),bad_close
        with f.engine.begin() as db:
            db.execute(applications.update().where(applications.c.settlement_key==sell["settlement_key"]).values(applied_notional=sell["applied_notional"]))
        assert exact_apps(f,f.s)==original
        f.restart();assert activity()==a and f.check(cutoff,bal,orders)==cl
        return dict(market=market,synthetic_native_fixture=True,exact_native_economics=native,activity=asdict(a),close=asdict(cl),
                    report_fields_missing_notional=True,corrupted_notional_same_activity=True,
                    existing_close_corruption_detected=True,activity_is_not_amount_proof=True,read_metrics=metrics,bad_read_metrics=bad_metrics,
                    restored_after_restart=True,additional_broker_calls=0)
    finally:f.tearDown()
def stable_snapshot(f):
    tables=(f.g.actions,f.g.attempts,f.g.reservations,f.g.dispatch_journal,f.g.ack_bindings,f.g.custody,f.buy.cash,f.g.receipts,applications,evidence)
    with f.engine.connect() as c:
        return {t.name:sorted((canonical(dict(x)) for x in c.execute(sa.select(t)).mappings().all())) for t in tables}
def repeated():
    f=original_repeat.USRepeatedCumulative("test_distinct_native_witnesses_and_concurrent_exact_notify_then_next_protect")
    f.setUp()
    try:
        f.prepare()
        first=f.runtime.receipt_recovery.current.run_page()
        assert first.attempts and first.attempts[0].status=="APPLIED"
        assert f.fake.requests==["first"]
        before=f.state();snap=stable_snapshot(f)
        assert before[2]==[(5,5,Decimal(480))]
        # Exact same current receipt (receive), historical APPLIED drain,
        # and normal pending workset are measured separately from first apply.
        def duplicate_loop():
            for _ in range(39):
                assert f.receive(f.obs)==f.a
                assert f.runtime.receipts.drain(f.a)=="APPLIED"
                assert not f.runtime.receipt_recovery.current.run_page().attempts
        _,same=traced(f.engine,duplicate_loop)
        assert same["writes"]==0 and stable_snapshot(f)==snap and f.state()==before and f.fake.requests==["first"]
        # Distinct actual source identity, same economics, can retain an audit
        # witness once; never identify it with an exact same raw digest.
        new=replace(f.obs,evidence_digest="separate-synthetic-native-witness",broker_order_no="91")
        def distinct():
            d=f.receive(new);assert d!=f.a
            page=f.runtime.receipt_recovery.current.run_page()
            assert page.attempts and page.attempts[0].status=="APPLIED",page
            return d
        digest,different=traced(f.engine,distinct)
        after=stable_snapshot(f)
        assert f.state()==before and len(after[f.g.receipts.name])==len(snap[f.g.receipts.name])+1 and len(after[evidence.name])==len(snap[evidence.name])+1
        assert f.fake.requests==["first"]
        def duplicate_new():
            for _ in range(39):
                assert f.receive(new)==digest and f.runtime.receipts.drain(digest)=="APPLIED"
                assert not f.runtime.receipt_recovery.current.run_page().attempts
        _,new_same=traced(f.engine,duplicate_new)
        assert new_same["writes"]==0 and stable_snapshot(f)==after and f.state()==before and f.fake.requests==["first"]
        return dict(native_fill_qty=5,native_fill_notional="480",same_raw_repeats=39,same_raw_metrics=same,
                    distinct_native_witness_metrics=different,distinct_economics_unchanged=True,distinct_evidence_added=1,
                    distinct_receipt_added=1,same_new_raw_repeats=39,same_new_metrics=new_same,duplicate_fake=0)
    finally:f.tearDown()
if __name__=="__main__":
    identity_check()
    print("V4_NATIVE_ACTIVITY_BASELINE="+canonical({"source":os.environ["EXACT_SOURCE"],"report_cases":[close_activity("KR"),close_activity("US")],"same_fill_replay":repeated(),
          "formal_acceptance":False,"operating_action":False,"product_source_edits":False}),flush=True)
