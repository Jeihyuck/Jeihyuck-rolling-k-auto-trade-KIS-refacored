"""Native read-only DAY audit against SQLite and explicit fake balance replies."""
from datetime import datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa

from tests.kr.test_kr_20261006_execution_convergence import _db, _open_position
from trader.db.schema import schema_for_engine
from trader.kr.day_close_audit import audit
from trader.kr.day_trade_v2 import freeze_plan
from scripts.kr_cross_day_sell_reconcile_close import merge_day_close_debt


AT = datetime(2026, 12, 24, 15, 35, tzinfo=ZoneInfo("Asia/Seoul"))
PLAN = freeze_plan({"trade_horizon": "DAY_TRADE"})
RAW = {"rt_cd": "0", "output1": [], "output2": {"dnca_tot_amt": "100"}}


class FakeBroker:
    CANO = "12345678"
    ACNT_PRDT_CD = "01"

    def __init__(self, raw=None, on_read=None):
        self.raw = RAW if raw is None else raw
        self.on_read = on_read
        self.calls = 0

    def get_balance(self, **kwargs):
        assert kwargs == {"force": True, "return_source": True, "return_raw": True}
        self.calls += 1
        if self.on_read:
            self.on_read()
        return {}, "api", self.raw

    def __getattr__(self, name):
        raise AssertionError("Unexpected broker operation: " + name)


@pytest.fixture
def ledger(monkeypatch):
    monkeypatch.setenv("WSL_RUN_MARKET", "KR")
    monkeypatch.setenv("CANO", FakeBroker.CANO)
    monkeypatch.setenv("ACNT_PRDT_CD", FakeBroker.ACNT_PRDT_CD)
    engine = _db()
    schema = schema_for_engine(engine)

    def add(code, *, day=True, **updates):
        # A pre-existing KODEX PB1 mirror is historical test data, not
        # permission for the live generic importer to create a dedicated row.
        pos = _open_position(engine, code="999999" if code=="122630" else code, qty=7, avg=100.0)
        with engine.begin() as conn:
            conn.execute(sa.update(schema.positions).where(
                schema.positions.c.position_id == pos["position_id"]
            ).values(code=code,entry_exit_plan_json=PLAN if day else {"trade_horizon": "SWING"}, **updates))
    yield engine, schema, add
    engine.dispose()


def run(ledger, broker, **kw):
    engine, schema, _ = ledger
    # Native audit may issue SELECTs only. Mutation injected by the fake
    # broker callback is tested separately as an external concurrent writer.
    return audit(engine=engine, kis=broker, env="practice", now=AT,
                 run_id=kw.pop("run_id", str(uuid4())), **kw)


def test_no_day_obligation_is_not_applicable_and_does_not_fetch_balance(ledger):
    _, _, add = ledger
    add("122630")
    add("108490", day=False)
    broker = FakeBroker()
    result = run(ledger, broker)
    assert result["day_close_state"] == "NOT_APPLICABLE"
    assert result["day_close_pending"] == 0
    assert result["day_close_audit_state"] == "OK"
    assert broker.calls == 0
    assert merge_day_close_debt({"state": "BATCH_WITH_PENDING"}, result)["state"] == "BATCH_WITH_PENDING"


@pytest.mark.parametrize("raw,reason,field", [
    ({**RAW, "ctx_area_nk100": "next-page"}, "KR_DAY_CLOSE_BALANCE_INCOMPLETE", "pagination"),
    ({**RAW, "output2": {}}, "KR_DAY_CLOSE_BALANCE_UNVERIFIED", "balance"),
    ({**RAW, "output1": [{"pdno": "108490", "hldg_qty": "7.5"}]}, "KR_DAY_CLOSE_INVALID_QUANTITY", "hldg_qty"),
    ({**RAW, "output1": [{"pdno": "108490", "hldg_qty": "hidden-secret"}]}, "KR_DAY_CLOSE_INVALID_QUANTITY", "hldg_qty"),
    ({**RAW, "output1": [{"pdno": "108490", "hldg_qty": "7"}] * 2}, "KR_DAY_CLOSE_BALANCE_DUPLICATE", "pdno"),
    ({**RAW, "output1": [{"pdno": "hidden-secret", "hldg_qty": "1"}]}, "KR_DAY_CLOSE_BALANCE_IDENTITY", "pdno"),
])
def test_untrusted_balance_keeps_entire_audit_unverified(ledger, raw, reason, field, caplog):
    _, _, add = ledger
    add("108490")
    run_id = str(uuid4())
    result = run(ledger, FakeBroker(raw), run_id=run_id)
    assert result["day_close_state"] == "DAY_EXIT_UNVERIFIED"
    assert result["day_close_pending"] == 1
    assert result["day_close_audit_state"] == "FAILED"
    assert result["day_close_run_id"] == run_id
    detail = result["day_close_diagnostics"][0]
    assert (detail["reason"], detail["field"], detail["stage"]) == (reason, field, "BROKER_BALANCE")
    assert detail["stack"] and detail["value_type"]
    assert "hidden-secret" not in str(result) + caplog.text
    assert merge_day_close_debt({"state": "BATCH_COMPLETE"}, result)["state"] == "BATCH_WITH_PENDING"


def test_bad_db_clock_holds_affected_symbol_but_checks_other(ledger):
    engine, schema, add = ledger
    add("108490", status="CLOSED", qty=0, closed_ts=AT.replace(tzinfo=None))
    add("028050")
    writes = []
    @sa.event.listens_for(engine, "before_cursor_execute")
    def record(conn, cursor, sql, params, context, executemany):
        if sql.lstrip().upper().startswith(("UPDATE", "INSERT", "DELETE")):
            writes.append(sql)
    raw = {**RAW, "output1": [{"pdno": "028050", "hldg_qty": "7"}]}
    result = run(ledger, FakeBroker(raw))
    assert result["day_close_state"] == "DAY_EXIT_PENDING"
    assert result["day_close_pending"] == 1
    assert result["day_close_audit_state"] == "PARTIAL"
    assert "BROKER_HOLDING_NONZERO:028050" in result["day_close_reasons"]
    detail = result["day_close_diagnostics"][0]
    assert (detail["reason"], detail["code"], detail["field"]) == (
        "KR_DAY_CLOSE_NAIVE_CLOCK", "108490", "closed_ts")
    assert writes == []


def test_multiple_bad_balance_rows_diagnosed_but_no_partial_balance_authority(ledger):
    _, _, add = ledger
    add("108490")
    raw = {**RAW, "output1": [{"pdno": "108490", "hldg_qty": "-1"},
                             {"pdno": "028050", "hldg_qty": "1.2"}]}
    result = run(ledger, FakeBroker(raw))
    assert result["day_close_state"] == "DAY_EXIT_UNVERIFIED"
    assert {d["code"] for d in result["day_close_diagnostics"]} == {"108490", "028050"}


def test_ledger_change_preserves_pending(ledger):
    engine, schema, add = ledger
    add("108490")
    def external_write():
        with engine.begin() as conn:
            conn.execute(sa.update(schema.positions).where(schema.positions.c.code == "108490").values(qty=6))
    result = run(ledger, FakeBroker(on_read=external_write))
    assert result["day_close_state"] == "DAY_EXIT_UNVERIFIED"
    assert result["day_close_pending"] == 1
    detail = result["day_close_diagnostics"][0]
    assert detail["reason"] == "KR_DAY_CLOSE_LEDGER_CHANGED_DURING_AUDIT"


def test_live_account_is_not_touched(ledger):
    engine, _, add = ledger
    add("108490")
    broker = FakeBroker()
    result = audit(engine=engine, kis=broker, env="real", now=AT)
    assert result["day_close_state"] == result["day_close_audit_state"] == "NOT_APPLICABLE"
    assert broker.calls == 0
