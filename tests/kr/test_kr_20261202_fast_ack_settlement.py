from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest

import trader.reconcile_kis as recon
from trader.kr import recovery_scope_20261104 as scope_module


@pytest.fixture
def target_fixture(monkeypatch):
    now = datetime(2026, 12, 2, 10, 2, tzinfo=ZoneInfo("Asia/Seoul"))
    monkeypatch.setattr(recon, "now_kst", lambda: now)
    monkeypatch.setattr(recon, "_resolve_reconcile_run_id", lambda *a: None)
    monkeypatch.setattr(scope_module, "resolve_kr_recovery_scope",
                        lambda **kw: SimpleNamespace(account_key="practice:test:01", trading_epoch_id="epoch"))
    repos = {name: MagicMock() for name in ("OrdersRepo", "FillsRepo", "PositionsRepo",
                                           "LedgerEventsRepo", "ReconcileLogRepo")}
    for name, mock in repos.items():
        monkeypatch.setattr(recon, name, lambda *args, _m=mock, **kwargs: _m)
    kis = MagicMock()
    ctx = SimpleNamespace(env="practice", strategy="pb1_pullback_close", run_id=None)
    target = ("108490", "BUY", "0000014458", "exact-order-key")
    row = {"pdno": "108490", "sll_buy_dvsn_cd": "02", "odno": "0000014458",
           "ord_dt": "20261202", "tot_ccld_qty": "7", "avg_prvs": "304500"}
    return kis, ctx, target, row, repos


@pytest.mark.parametrize("change", [
    {"pdno": "121600"}, {"sll_buy_dvsn_cd": "01"}, {"odno": "0000014459"},
    {"ord_dt": "20261201"}, {"ord_dt": ""}, {"tot_ccld_qty": "0"},
    {"avg_prvs": "0"}, {"pdno": "122630"},
])
def test_fast_probe_never_applies_other_order_or_ack_without_execution(target_fixture, change):
    kis, ctx, target, row, repos = target_fixture
    kis.inquire_daily_ccld.return_value = {"rt_cd": "0", "output1": [{**row, **change}]}
    result = recon.reconcile_today(engine=object(), kis=kis, ctx=ctx, target_ack=target)
    assert result["target_only"] and not result["ok"] and result["fills"] == 0
    kis.inquire_daily_ccld.assert_called_once_with(
        start_date="20261202", end_date="20261202",
        exact_symbol="108490", exact_order_no="0000014458",
    )
    assert all(not repo.mock_calls for repo in repos.values())


@pytest.mark.parametrize("extra", [{"_diag_stub": True}, {"_ccld_status": "TIMEOUT"}, {"rt_cd": "-1"}])
def test_fast_probe_does_not_write_unverified_broker_response(target_fixture, extra):
    kis, ctx, target, row, repos = target_fixture
    kis.inquire_daily_ccld.return_value = {"rt_cd": "0", "output1": [row], **extra}
    result = recon.reconcile_today(engine=object(), kis=kis, ctx=ctx, target_ack=target)
    assert result["reason"] == "KR_TARGET_ACK_BROKER_UNVERIFIED"
    assert all(not repo.mock_calls for repo in repos.values())


def test_fast_probe_requires_exact_durable_client_key(target_fixture):
    kis, ctx, target, row, repos = target_fixture
    kis.inquire_daily_ccld.return_value = {"rt_cd": "0", "output1": [row]}
    repos["OrdersRepo"].get_order_by_kis_odno_scoped.return_value = {
        "client_order_key": "different-key", "strategy": "pb1_pullback_close",
        "position_cycle_id": "cycle", "portfolio_epoch_id": "portfolio",
    }
    with pytest.raises(RuntimeError, match="KR_TARGET_ACK_DURABLE_SOURCE_MISMATCH"):
        recon.reconcile_today(engine=object(), kis=kis, ctx=ctx, target_ack=target)
    repos["OrdersRepo"].upsert_reconciled_order.assert_not_called()
    assert not repos["FillsRepo"].mock_calls and not repos["PositionsRepo"].mock_calls


def test_zero_fill_ack_probe_still_never_writes(target_fixture):
    kis,ctx,target,row,repos=target_fixture
    kis.inquire_daily_ccld.return_value={"rt_cd":"0","output1":[
        {**row,"tot_ccld_qty":"0","avg_prvs":"0","cncl_cfrm_qty":"7","rmn_qty":"0"}]}
    result=recon.reconcile_today(engine=object(),kis=kis,ctx=ctx,target_ack=target)
    assert result["target_only"] and not result["ok"] and result["fills"]==0
    assert all(not repo.mock_calls for repo in repos.values())
