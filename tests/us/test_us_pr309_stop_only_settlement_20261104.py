"""PR309: exact KIS-filled US_STANDARD stop (without TP) can settle debt.

Read-only broker stubs. No live KIS, Supabase writes, order submissions or cancels.
"""
from __future__ import annotations

import hashlib
import pytest


ACCOUNT = "practice:123:01"
EPOCH = "epoch-syy"
LIFE = "life-syy"
KEY = "syy-stop-claim"
ORDER_NO = "0000038487"
DEBT = {
    "account_id": ACCOUNT, "trading_epoch_id": EPOCH,
    "strategy_owner": "US_STANDARD", "symbol": "SYY",
    "lifecycle_id": LIFE, "severity": 3, "target_qty": 41,
}


class Row:
    def __init__(self, value):
        self.value = value

    def scalar_one(self):
        return self.value

    def mappings(self):
        return self

    def all(self):
        return self.value


class ReadOnlyConn:
    def __init__(self, *, with_original=True, race=False):
        self.with_original = with_original
        self.race = race
        self.active_checks = 0
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, *unused):
        return False

    def execute(self, stmt, params):
        sql = str(stmt)
        self.statements.append(sql)
        assert params["epoch"] == EPOCH
        assert params["life"] == LIFE
        assert params["account"] == hashlib.sha256(ACCOUNT.encode()).hexdigest()
        if "COUNT(*)" in sql and "exact_original_tp" not in sql:
            self.active_checks += 1
            return Row(1 if self.race and self.active_checks == 2 else 0)
        if "COUNT(*)" in sql:
            return Row(1 if self.with_original else 0)
        assert "f.meta->>'fill_evidence_type'" in sql
        return Row([{
            "trade_date": "2026-11-03", "symbol": "SYY",
            "order_no": ORDER_NO, "qty_requested": 41,
            "qty_filled": 41, "env": "practice",
            "stop_type": "hard_stop_full_exit",
            "profit_capture_stage": "",
            "trading_epoch_id": EPOCH,
        }])


class Engine:
    def __init__(self, conn):
        self.conn = conn

    def connect(self):
        return self.conn


class Broker:
    def __init__(self, *, status="FILLED", filled=41, remaining=0):
        self.status = status
        self.filled = filled
        self.remaining = remaining
        self.requests = []

    def get_fills_by_order_no(self, **kw):
        self.requests.append(kw)
        return {
            "symbol": "SYY", "side": "SELL",
            "order_no": ORDER_NO, "requested_qty": 41,
            "filled_qty": self.filled, "remaining_qty": self.remaining,
            "status": self.status, "filled_qty_present": True,
            "normalization_result": "normalized",
        }


def run_settlement(monkeypatch, broker, *, with_original=True, race=False,
                   balance_authoritative=True, must_skip_balance=False):
    from trader.us.execution import protective_stop_settlement_worker as settler
    from trader.us import protective_stop_obligation as stop
    from trader.us.db import repos
    import trader.us.execution.reconcile as recon
    import trader.account_state as account
    monkeypatch.setattr(settler, "_DEFERRED_SETTLEMENT_CURSOR", 0)
    monkeypatch.setattr(account, "get_account_key", lambda **kw: ACCOUNT)
    monkeypatch.setattr(account, "resolve_env_name", lambda: "practice")
    monkeypatch.setattr(stop, "load_pending_stop_obligations", lambda **kw: [DEBT])
    conn = ReadOnlyConn(with_original=with_original, race=race)
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: Engine(conn))
    def broker_balance(**kwargs):
        if must_skip_balance:
            pytest.fail("unverified original order must skip broker balance")
        return {
            "status": "OK" if balance_authoritative else "ERROR",
            "balance_fetch_status": "OK" if balance_authoritative else "ERROR",
            "authoritative_positions": balance_authoritative,
            "preserve_previous_positions": not balance_authoritative,
            "positions": [],
        }
    monkeypatch.setattr(recon, "reconcile_positions", broker_balance)
    receipts = []
    def satisfy(*, debt, proof):
        from trader.us.protective_stop_obligation import validate_terminal_broker_proof
        assert validate_terminal_broker_proof(debt, proof) is True
        assert proof["terminal_orders"][0]["order_no"] == ORDER_NO
        assert proof["terminal_orders"][0]["filled_qty"] == 41
        assert proof["terminal_orders"][0]["stop_type"] == "hard_stop_full_exit"
        receipts.append(proof)
        return True
    monkeypatch.setattr(stop, "satisfy_stop_obligation_from_broker_proof", satisfy)
    return settler.settle_verified_stop_debts_once(
        provider=broker, trade_date="2026-11-03", limit=1,
    ), receipts, conn


def test_syy_complete_hard_stop_settles_only_after_exact_kis_confirmation(monkeypatch):
    broker = Broker()
    result, receipts, conn = run_settlement(monkeypatch, broker)
    assert result == {"checked": 1, "settled": 1, "blocked": 0, "total_pending": 1}
    assert len(receipts) == 1
    assert broker.requests == [{
        "order_no": ORDER_NO, "symbol": "SYY", "trade_date": "2026-11-03",
    }]
    assert any("c.action=upper(o.meta->>'reason')" in s for s in conn.statements)
    assert any("c.action_state='SATISFIED'" in s for s in conn.statements)


@pytest.mark.parametrize(
    ("status", "filled", "remaining"),
    [("OPEN", 0, 41), ("PARTIALLY_FILLED", 40, 1),
     ("FILLED", 40, 1), ("CANCELLED", 0, 0)],
)
def test_syy_no_terminal_or_incomplete_kis_stays_pending(
    monkeypatch, status, filled, remaining,
):
    result, receipts, _ = run_settlement(
        monkeypatch, Broker(status=status, filled=filled, remaining=remaining),
    )
    assert result["settled"] == 0
    assert result["blocked"] == 1
    assert receipts == []


def test_missing_exact_original_fill_never_probes_balance(monkeypatch):
    result, receipts, _ = run_settlement(
        monkeypatch, Broker(), with_original=False, must_skip_balance=True,
    )
    assert result["settled"] == 0
    assert receipts == []


def test_syy_claim_acquired_during_balance_get_never_settles(monkeypatch):
    result, receipts, conn = run_settlement(
        monkeypatch, Broker(), race=True,
    )
    assert result["settled"] == 0
    assert result["blocked"] == 1
    assert conn.active_checks == 2
    assert receipts == []


def test_non_authoritative_balance_blocks_even_after_kis_order_proof(monkeypatch):
    with pytest.raises(RuntimeError, match="STAGE4_STOP_SETTLEMENT_BALANCE_UNVERIFIED"):
        run_settlement(
            monkeypatch, Broker(), balance_authoritative=False,
        )


def test_original_date_discovery_uses_exact_filled_stop_and_original_claim():
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    paths = [
        root / "trader/us/execution/protective_stop_settlement_worker.py",
        root / "trader/us/execution/stage4_historical_reader.py",
    ]
    for path in paths:
        source = path.read_text(encoding="utf-8")
        for safety_contract in (
            "c.action_key=o.meta->>'execution_action_key'",
            "c.action=upper(o.meta->>'reason')",
            "c.action_state='SATISFIED'",
            "o.status='FILLED'",
            "f.meta->>'fill_evidence_type'",
            "f.meta->>'position_lifecycle_id'=:life",
            "f.meta->>'execution_action_key'=c.action_key",
            "f.trading_epoch_id=o.trading_epoch_id",
            "c.account_id=:account",
        ):
            assert safety_contract in source, (str(path), safety_contract)


def test_tmo_historical_open_one_share_never_terminal_or_claim_release():
    from trader.us.protective_tp_recovery import broker_proves_terminal_after_cancel
    local = {
        "trade_date": "2026-10-30", "order_no": "0000036019",
        "qty_requested": 1, "qty_filled": 0,
    }
    original_kis = {
        "trade_date": "2026-10-30", "order_no": "0000036019",
        "symbol": "TMO", "side": "SELL", "requested_qty": 1,
        "filled_qty": 0, "remaining_qty": 1, "status": "OPEN",
        "filled_qty_present": True, "normalization_result": "normalized",
    }
    assert not broker_proves_terminal_after_cancel(local, original_kis)
    # No claim mutation, cancellation or release is authorized from OPEN proof.


# Close timing and scoped original-day order-book regression.
from types import SimpleNamespace
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.execution import protective_stop_settlement_worker as settler
from trader.us.execution.kis_us_client import KisUSClientError
from trader.us.data_provider import USDataProvider
from trader.us import protective_stop_obligation as stops
from trader.us.db import repos
import trader.account_state as state
from trader.us.execution import reconcile

CLOSE_FIXTURE_DAY="2026-12-23"
CLOSE_FIXTURE_ORIGINAL_DAY="2026-11-03"
CLOSE_FIXTURE_ACCOUNT="practice:fixture:01"

@pytest.fixture
def close_debt_fixture(monkeypatch):
    clock=[100.0]; books=[]; receipts=[]; budgets=[]
    debts=[dict(account_id=CLOSE_FIXTURE_ACCOUNT,trading_epoch_id="epoch",strategy_owner="US_STANDARD",
                symbol=s,lifecycle_id="life-"+s,severity=3,target_qty=1)
           for s in ("AAA","BBB","CCC")]
    day_by={"AAA":CLOSE_FIXTURE_ORIGINAL_DAY,"BBB":CLOSE_FIXTURE_ORIGINAL_DAY,"CCC":"2026-11-04"}
    num_by={"AAA":"000001","BBB":"000002","CCC":"000003"}
    config={"error_dates":set(),"bad_symbols":set(),"elapsed":11.312,"bad_scope":False,"incomplete":False}
    monkeypatch.setattr(worker.time,"monotonic",lambda:clock[0])
    monkeypatch.setattr(settler,"_DEFERRED_SETTLEMENT_CURSOR",0)
    monkeypatch.setattr(state,"get_account_key",lambda **kw:CLOSE_FIXTURE_ACCOUNT)
    monkeypatch.setattr(state,"resolve_env_name",lambda:"practice")
    monkeypatch.setattr(stops,"load_pending_stop_obligations",lambda **kw:debts)
    monkeypatch.setattr(stops,"refresh_soft_stop_fill_progress",lambda **kw:{"updated":0})
    monkeypatch.setattr(worker,"recover_stop_tp_conflicts_once",lambda **kw:{"total":0,"checked":0})
    class Row:
        def __init__(self,value):self.v=value
        def scalar_one(self):return self.v
        def mappings(self):return self
        def all(self):return self.v
    class Conn:
        def __enter__(self):return self
        def __exit__(self,*_):pass
        def execute(self,sql,params):
            s=str(sql)
            if "exact_original_tp" in s:return Row(1)
            if "COUNT(*)" in s:return Row(0)
            sym=params["symbol"]
            return Row([dict(symbol=sym,trade_date=day_by[sym],order_no=num_by[sym],
                             qty_requested=1,qty_filled=1,env="practice",trading_epoch_id="epoch",
                             stop_type="hard_stop_full_exit",profit_capture_stage="")])
    class Engine:
        def connect(self):return Conn()
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda:Engine())
    def balance(**kw):
        # Original Close: settlement fork began 06:06:06.307, first original-day
        # GET 06:06:17.619. Preserve the elapsed time, not inferred cause.
        clock[0]+=config["elapsed"]
        return dict(status="OK",balance_fetch_status="OK",authoritative_positions=True,
                    preserve_previous_positions=False,positions=[])
    monkeypatch.setattr(reconcile,"reconcile_positions",balance)
    def satisfy(*,debt,proof,budget=None):
        assert stops.validate_terminal_broker_proof(debt,proof)
        if budget is not None:
            assert budget.deadline > clock[0]
        receipts.append(debt["symbol"])
        return True
    monkeypatch.setattr(stops,"satisfy_stop_obligation_from_broker_proof",satisfy)
    class Provider(USDataProvider):
        def __init__(self,deadline):
            self._offline=False;self.deadline=deadline
            self._client=SimpleNamespace(_stage_deadline=deadline,_last_us_fills_query_evidence=None)
            self._tick_context=None
        def _get_client(self):return self._client
        def get_order_lookup_provenance(self,trade_date):
            return dict(verified=True,source="kis_authenticated_order_book",market="US",
                        env="practice",query_trade_date=trade_date,
                        account_id=("wrong" if config["bad_scope"] else hashlib.sha256(CLOSE_FIXTURE_ACCOUNT.encode()).hexdigest()))
        def get_today_orders(self,trade_date):
            books.append(trade_date)
            if clock[0]>=self.deadline:raise KisUSClientError("fixture stage deadline")
            if trade_date in config["error_dates"]:raise KisUSClientError("fixture unavailable")
            clock[0]+=1.05
            self._client._last_us_fills_query_evidence=dict(
                complete=not config["incomplete"],us_trade_date=trade_date,
                query_id="fixture",pages=1,all_symbols=True,all_sides=True,
                all_statuses=True,all_exchanges=True)
            result = [dict(symbol=s,side="SELL",order_no=num_by[s],requested_qty=1,
                         filled_qty=0 if s in config["bad_symbols"] else 1,
                         remaining_qty=1 if s in config["bad_symbols"] else 0,
                         status="OPEN" if s in config["bad_symbols"] else "FILLED",
                         normalization_result="normalized",filled_qty_present=True,
                         requested_qty_present=True,remaining_qty_present=True,
                         broker_operation="ORDER",us_trade_date=trade_date)
                    for s,d in day_by.items() if d==trade_date]
            for row in result:
                if row["symbol"] == "BBB":
                    row.update(config.get("invalid_row", {}))
            return result
    class Parent:
        def fork_for_stage(self,*,stage_deadline):
            budgets.append(round(stage_deadline-clock[0],3))
            return Provider(stage_deadline)
    return Parent(),Provider,clock,books,receipts,budgets,config

def test_close_original_timing_leaves_proof_budget(close_debt_fixture):
    parent,_,clock,books,receipts,budgets,config=close_debt_fixture
    worker.report_stop_recovery_at_boundary(provider=parent,trade_date=CLOSE_FIXTURE_DAY,phase="CLOSE")
    assert budgets==[10.0,10.0,45.0]
    assert receipts==["AAA","BBB","CCC"]
    assert books==[CLOSE_FIXTURE_ORIGINAL_DAY,"2026-11-04"]

def test_am_budget_not_extended(close_debt_fixture):
    parent,_,clock,books,receipts,budgets,config=close_debt_fixture
    worker.report_stop_recovery_at_boundary(provider=parent,trade_date=CLOSE_FIXTURE_DAY,phase="AM_START")
    assert budgets==[10.0,10.0,10.0]
    assert receipts==[]

def test_one_failed_original_date_does_not_starve_independent_day(close_debt_fixture):
    _,Provider,clock,books,receipts,_,config=close_debt_fixture
    config["error_dates"]={CLOSE_FIXTURE_ORIGINAL_DAY}
    result=settler.settle_verified_stop_debts_once(provider=Provider(200.0),trade_date=CLOSE_FIXTURE_DAY)
    assert result=={"checked":3,"settled":1,"blocked":2,"total_pending":3}
    assert receipts==["CCC"]
    assert books==[CLOSE_FIXTURE_ORIGINAL_DAY,"2026-11-04"]

def test_shared_original_book_still_checks_each_exact_order(close_debt_fixture):
    _,Provider,clock,books,receipts,_,config=close_debt_fixture
    config["bad_symbols"]={"BBB"}
    result=settler.settle_verified_stop_debts_once(provider=Provider(200.0),trade_date=CLOSE_FIXTURE_DAY)
    assert result=={"checked":3,"settled":2,"blocked":1,"total_pending":3}
    assert receipts==["AAA","CCC"]
    assert books==[CLOSE_FIXTURE_ORIGINAL_DAY,"2026-11-04"]

def test_no_cross_invocation_book_cache(close_debt_fixture):
    _,Provider,clock,books,receipts,_,config=close_debt_fixture
    provider=Provider(250.0)
    for _ in range(2):
        result=settler.settle_verified_stop_debts_once(provider=provider,trade_date=CLOSE_FIXTURE_DAY)
        assert result["settled"]==3
    assert books==[CLOSE_FIXTURE_ORIGINAL_DAY,"2026-11-04"]*2

@pytest.mark.parametrize("fault",["bad_scope","incomplete"])
def test_unverified_book_never_settles(close_debt_fixture,fault):
    _,Provider,_,books,receipts,_,config=close_debt_fixture
    config[fault]=True
    result=settler.settle_verified_stop_debts_once(provider=Provider(200.0),trade_date=CLOSE_FIXTURE_DAY)
    assert result["settled"]==0 and result["blocked"]==3
    assert receipts==[]
    assert books==[CLOSE_FIXTURE_ORIGINAL_DAY,"2026-11-04"]

@pytest.mark.parametrize("bad",[{"side":"BUY"},{"us_trade_date":"2026-11-02"},{"broker_operation":"CANCEL"},{"remaining_qty_present":False},{"filled_qty":2}])
def test_close_native_shared_book_rejects_wrong_receipt(close_debt_fixture,bad):
    _,Provider,_,books,receipts,_,config=close_debt_fixture
    config["invalid_row"]=bad
    result=settler.settle_verified_stop_debts_once(provider=Provider(200.0),trade_date=CLOSE_FIXTURE_DAY)
    assert result["settled"]==2 and result["blocked"]==1
    assert receipts==["AAA","CCC"]
