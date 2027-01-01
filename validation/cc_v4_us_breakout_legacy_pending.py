"""Isolated old V4 pending across product-source restart, permit only.

Producer runs untouched d232, creates actual old cash reservation at 96.35.
Consumer runs candidate source against same disposable PG, no fake/real send,
no receipt or economic change. Any permit/AMBIGUOUS marker is diagnostic.
"""
import os,sys,json
from pathlib import Path
from dataclasses import asdict
from datetime import datetime,timedelta,date
from decimal import Decimal
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["CC_V4_ISOLATED_PG"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external network or process")
sys.addaudithook(guard)
path=Path(os.environ["CHASE_PENDING"]);assert path.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,default=str)
if os.environ["CHASE_PENDING_PHASE"]=="producer":
    import cc_v4_us_breakout_chase_baseline as old
    assert old.ARM=="v4" and not path.exists()
    t=old.CashOnly();t.setUp()
    try:
        case=old.rs[0];assert case["limit"]=="96.35" and case["cross"]
        assert t.exercise(case)=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
        policy=dict(t.policy);lock=policy.pop("prep_lock");policy.pop("holdings");policy.pop("atr_selection")
        policy["snapshot_at"]=policy["snapshot_at"].isoformat();policy["max_snapshot_age"]=policy["max_snapshot_age"].total_seconds()
        with t.engine.connect() as db:
            reservation=dict(db.execute(sa.select(t.buy.reserved)).mappings().one())
            outcome=dict(db.execute(sa.select(t.runtime._buy.outcomes)).mappings().one())
            at=dict(db.execute(sa.select(t.g.attempts)).mappings().one())
            assert at["attempt_state"]=="CREATED"
        assert t.count(t.g.dispatch_journal)==t.count(old.applications)==0
        record=dict(synthetic=True,order_authority=False,scope=asdict(t.us),now=t.now.isoformat(),policy=policy,
            lock=dict(hot=lock.hot,warm=lock.warm,entry_candidates=sorted(lock.entry_candidates),digest=lock.native_lock_digest,verified=lock.verified_native_lock),
            final_symbols=t.final_symbols,identity=asdict(t.inputs["identity"]),symbol=t.symbol,cash_snapshot_id="cash",custody_snapshot_id="snap",
            attempt_id="a",price="96.35",qty=2,reservation=reservation,outcome=outcome)
        path.write_text(canonical(record));print("BREAKOUT_LEGACY_PENDING_CREATED",case["limit"],flush=True)
    finally:
        # Deliberately retain only disposable current isolated DB for the next
        # process/source. No teardown or operation/cash data exported.
        t.engine.dispose();t.doCleanups()
else:
    assert os.environ["CHASE_PENDING_PHASE"]=="consumer"
    import ipaddress
    from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
    from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate,_micros
    from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
    from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
    from trader.compact_core_v4.prep_workset import PrepLockEvidence
    from trader.compact_core_v4.us_atr_evidence import USATRSelection,build_us_atr_pool
    from trader.compact_core_v4.holding_ownership import verify_holdings
    from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
    from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
    from trader.execution_state import SemanticActionIdentity
    from trader.settlement.schema import metadata as settlement_md,applications,evidence
    from test_us_session_gate import plan
    record=json.loads(path.read_text());assert record["synthetic"] and not record["order_authority"] and record["price"]=="96.35"
    engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    runtime=None;g=None
    try:
        with engine.connect() as db:
            actual=db.execute(sa.text("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port()")).one()
            assert actual[0]=="cc_v4_isolated" and actual[1]=="postgres" and actual[3]==5432 and ipaddress.ip_interface(actual[2]).ip.is_private
        g=IsolatedReservationGateway(engine);buy=IsolatedBuyCashGate(g)
        raw=record["scope"];scope=Scope(raw["market"],raw["account"],date.fromisoformat(raw["trading_date"]),raw["epoch"])
        raw_i=dict(record["identity"]);raw_i["trade_date"]=date.fromisoformat(raw_i["trade_date"]);identity=SemanticActionIdentity(**raw_i)
        now=datetime.fromisoformat(record["now"])+timedelta(seconds=1);symbol=record["symbol"]
        work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset({symbol}),frozenset({symbol}))
        runtime=IsolatedUSSessionRuntime(gateway=g,cash_gate=buy,window=plan(scope),workset=work,clock=lambda:now,writer_term=1)
        def rows(table):
            with engine.connect() as db:return list(map(dict,db.execute(sa.select(table).order_by(*list(table.primary_key.columns))).mappings()))
        assert canonical(rows(buy.reserved))==canonical([record["reservation"]])
        assert canonical(rows(runtime._buy.outcomes))==canonical([record["outcome"]])
        assert len(rows(g.attempts))==1 and rows(g.attempts)[0]["attempt_state"]=="CREATED"
        assert rows(g.dispatch_journal)==rows(g.receipts)==rows(g.ack_bindings)==rows(applications)==rows(evidence)==[]
        raw=record["lock"];lock=PrepLockEvidence(scope,tuple(raw["hot"]),tuple(raw["warm"]),frozenset(raw["entry_candidates"]),raw["digest"],raw["verified"])
        holdings=verify_holdings(scope=scope,broker_rows=(),ledger_rows=(),broker_snapshot_complete=True,ledger_scope_verified=True)
        final=tuple(record["final_symbols"])
        atr=USATRSelection(build_us_atr_pool(scope,[dict(symbol=s,atr_pct=.04,atr_status="OK") for s in final],source_digest="b"*64,verified_source=True),final,lock)
        policy=dict(record["policy"]);policy["snapshot_at"]=datetime.fromisoformat(policy["snapshot_at"]);policy["max_snapshot_age"]=timedelta(seconds=policy["max_snapshot_age"])
        policy.update(prep_lock=lock,holdings=holdings,atr_selection=atr)
        reason,_,admission=evaluate_us_frozen_entry_policy(scope=scope,symbol=symbol,style="ENTRY_BREAKOUT",now=now,final_qty=record["qty"],**policy)
        assert reason=="US_NATIVE_POLICY_ADVISORY_ALLOWED"
        with engine.connect() as db:
            positions=db.execute(sa.select(g.custody.c.symbol,g.custody.c.snapshot_id,g.custody.c.revision,g.custody.c.holding,g.custody.c.orderable).where(g.custody.c.market=="US",g.custody.c.account==identity.account_id)).all()
            rev=db.execute(sa.select(buy.cash.c.revision).where(buy.cash.c.market=="US",buy.cash.c.account==identity.account_id)).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,holdings,tuple(sorted(tuple(x) for x in positions)),record["qty"],_micros(Decimal(record["price"]),"USD"),True,"fixture-final-policy",timedelta(seconds=15))
        permit=runtime.arm_buy(identity=identity,symbol=symbol,attempt_id=record["attempt_id"],writer_term=1,custody_snapshot_id=record["custody_snapshot_id"],
            cash_snapshot_id=record["cash_snapshot_id"],verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        # No fake request is invoked. An actual permit arm writes POSSIBLE_SEND;
        # this is a disposable pre-transport safety gap, not a live order.
        assert canonical(rows(buy.reserved))==canonical([record["reservation"]])
        assert canonical(rows(runtime._buy.outcomes))==canonical([record["outcome"]])
        assert rows(g.receipts)==rows(g.ack_bindings)==rows(applications)==rows(evidence)==[]
        state=rows(g.attempts)[0]["attempt_state"];journals=rows(g.dispatch_journal)
        if permit is not None:assert state=="UNRESOLVED" and len(journals)==1 and journals[0]["status"]=="POSSIBLE_SEND"
        else:assert state=="CREATED" and not journals
        print("BREAKOUT_LEGACY_PENDING_REOPEN "+canonical(dict(permit_created=permit is not None,attempt_state=state,
            possible_send_markers=len(journals),price=record["price"],exact_original_reservation_retained=True,
            exact_original_outcome_retained=True,fake_requests=0,actual_orders=0,economics_mutated=False,
            no_durable_pivot_style_fields=True,synthetic=True)),flush=True)
    finally:
        # Old or newly armed fixture remains deliberately unsubmitted; drop
        # only isolated CI schema as original tests do, never operating data.
        if g is not None:
            settlement_md.drop_all(engine)
            if runtime is not None:runtime.metadata.drop_all(engine)
            g.metadata.drop_all(engine)
        engine.dispose()
