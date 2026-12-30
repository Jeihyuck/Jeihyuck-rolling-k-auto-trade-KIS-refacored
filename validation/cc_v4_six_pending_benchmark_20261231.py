"""Validation-only exact V4 source-union native full-path benchmark; no actual broker."""
from __future__ import annotations
import json,os,sys,time
from collections import Counter
from pathlib import Path
from decimal import Decimal
sys.path.insert(0,str(Path.cwd()/"tests"/"compact_core_v4_db"))
def guard(event,args):
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost","::1",None}:
        raise RuntimeError("Network prohibited outside local test fixture")
    if event=="socket.connect" and isinstance(args[1],tuple) and args[1][0] not in {"127.0.0.1","localhost","::1"}:
        raise RuntimeError("External socket prohibited")
sys.addaudithook(guard)
import sqlalchemy as sa
from trader.settlement.schema import applications
from test_kr_new_holding_admission import KRBuyProtectionBridge
from test_us_prepared_lifecycle import PreparedLifecycle
from test_infinite_cycle_close_live_revalidation import KRSharedCash,USSharedCash

def cycle_normal(t):
    proof=t.settled()
    t.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",t.active.refresh_sell_cash(proof))
    prior=t.cash_row()
    t.assertFalse(prior["uncertain"])
    t.assertEqual(5,prior["revision"])
    t.assertEqual(t.prefix+"_CYCLE_COMPLETE_NO_ORDER_AUTHORITY",t.complete(proof))
    t.reopen_cash()
    t.assertEqual(t.prefix+"_CYCLE_CLOSE_ALREADY_PROVEN",t.complete(proof))
    t.assertEqual(prior,t.cash_row())
    t.assertEqual(1,t.count(t.buy.sell_cash_refreshes))
    t.assertEqual(1,t.count(t.closes))
    t.assertEqual(4,t.count(t.g.receipts))
    with t.engine.connect() as c:
        close=dict(c.execute(sa.select(t.closes)).mappings().one())
    t.verify_successor(close)

def snapshot(t):
    def conv(x):
        if isinstance(x,Decimal):return str(x)
        return x
    def query(stmt):
        with t.engine.connect() as c:
            return sorted((tuple(conv(v) for v in row) for row in c.execute(stmt).all()),key=repr)
    return {"applications":query(sa.select(applications.c.market,applications.c.strategy_owner,applications.c.side,
           applications.c.requested_qty,applications.c.applied_qty,applications.c.applied_notional,
           applications.c.priced_qty,applications.c.price_status,applications.c.settlement_status)),
            "cash":query(sa.select(t.buy.cash.c.market,t.buy.cash.c.spendable_micros,t.buy.cash.c.uncertain,t.buy.cash.c.revision)),
            "custody":query(sa.select(t.g.custody.c.market,t.g.custody.c.symbol,t.g.custody.c.holding,t.g.custody.c.orderable,t.g.custody.c.uncertain)),
            "receipt_count":t.count(t.g.receipts),"sell_journal_count":t.count(t.buy.sell_cash_refreshes)}

def reset_independent_pg_fixture():
    # ReservationGatewayContract binds its isolated localhost postgres fixture
    # to a fixed DB name. Its individual tearDown does not drop every runtime
    # metadata table, so a separate arm could inherit a prior synthetic key.
    # Only the CI service is reset between independent fixtures, NEVER within
    # a lifecycle / replay / restart, and never a user-configured database.
    if os.getenv("CC_V4_ISOLATED_PG") != "1":return
    assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1"
    engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    try:
        with engine.begin() as c:
            assert c.exec_driver_sql("SELECT current_database()").scalar_one()=="cc_v4_isolated"
            c.exec_driver_sql("DROP SCHEMA public CASCADE")
            c.exec_driver_sql("CREATE SCHEMA public")
    finally:engine.dispose()


def run(case):
    reset_independent_pg_fixture()
    if case=="kr_full":
        test=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell")
        action=test.test_actual_filled_candidate_protection_reopen_and_single_sell
    elif case.startswith("us_full"):
        n=int(case.replace("us_full",""))
        test=PreparedLifecycle("test_full_lifecycle_"+str(n))
        action=lambda:test.exercise(n)
    elif case=="kr_cycle":
        test=KRSharedCash("test_pb1_and_kodex_cycle_close_revalidation")
        action=lambda:cycle_normal(test)
    elif case=="us_cycle":
        test=USSharedCash("test_pb1_and_tqqq_cycle_close_revalidation")
        action=lambda:cycle_normal(test)
    else:raise RuntimeError("unknown case")
    test.setUp()
    counts=Counter()
    def capture(conn,cursor,stmt,params,ctx,many):
        counts[stmt.strip().split()[0].upper()]+=1
    sa.event.listen(test.engine,"before_cursor_execute",capture)
    try:
        start=time.perf_counter()
        action()
        elapsed=time.perf_counter()-start
        sa.event.remove(test.engine,"before_cursor_execute",capture)
        evidence=snapshot(test)
        print("V4_SIX_NATIVE_BENCH="+json.dumps({"case":case,"rep":int(os.environ["V4_REP"]),
                "elapsed_s":elapsed,"sql":dict(counts),"sql_total":sum(counts.values()),"evidence":evidence},sort_keys=True,default=str))
    finally:
        if sa.event.contains(test.engine,"before_cursor_execute",capture):
            sa.event.remove(test.engine,"before_cursor_execute",capture)
        test.tearDown()
if __name__=="__main__":run(sys.argv[1])
