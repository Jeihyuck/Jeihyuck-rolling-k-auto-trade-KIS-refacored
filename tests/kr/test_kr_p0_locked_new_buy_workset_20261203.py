"""KR P0-B: immutable locked new-BUY candidate work reduction."""
from pathlib import Path

from trader.kr.locked_new_buy_workset import locked_new_buy_workset


def test_preserves_prep_order_and_only_skips_explicit_positive_holdings():
    codes = ["111111", "222222", "333333", "444444"]
    remaining, omitted = locked_new_buy_workset(
        codes,
        broker_holdings=[
            {"pdno": "A111111", "hldg_qty": "3"},
            {"pdno": "222222", "hldg_qty": "0"},
            {"pdno": "333333", "hldg_qty": "unknown"},
        ],
        open_orders=[], broker_holdings_verified=True,
    )
    assert remaining == ["222222", "333333", "444444"]
    assert omitted == {"111111": "HELD_BROKER_POSITIVE"}
    assert codes == ["111111", "222222", "333333", "444444"]


def test_pending_buy_only_excluded_when_exact_known_status_and_side():
    codes = ["111111", "222222", "333333", "444444", "555555"]
    remaining, omitted = locked_new_buy_workset(
        codes, broker_holdings=[],
        open_orders=[
            {"code": "111111", "side": "BUY", "status": "SUBMITTED", "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"},
            {"code": "222222", "side": "SELL", "status": "SUBMITTED", "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"},
            {"code": "333333", "side": "BUY", "status": "FILLED", "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"},
            {"code": "444444", "side": "BUY", "status": "UNRESOLVED_ACK", "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"},
            {"code": "555555", "side": "BUY", "status": "ERROR", "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"},
        ],
        account_scope="practice:test:01", trading_epoch_id="epoch-current",
    )
    assert remaining == ["222222", "333333", "555555"]
    assert omitted == {
        "111111": "PENDING_BUY_RECORDED",
        "444444": "PENDING_BUY_RECORDED",
    }


def test_malformed_rows_do_not_authorize_or_remove_candidate():
    codes = ["111111", "222222"]
    assert locked_new_buy_workset(
        codes, broker_holdings=[None, {"pdno": "111111", "hldg_qty": "NaN"}],
        open_orders=[None, {"code": "222222", "side": "BUY", "status": None}],
    ) == (codes, {})


def test_add_path_does_not_inherit_new_entry_exclusions():
    codes = ["111111", "222222"]
    assert locked_new_buy_workset(
        codes,
        broker_holdings=[{"pdno": "111111", "hldg_qty": 2}],
        open_orders=[{"code": "222222", "side": "BUY", "status": "SUBMITTED"}],
        allow_add=True,
    ) == (codes, {})


def test_holdings_take_precedence_over_pending_with_single_reason():
    codes = ["111111"]
    assert locked_new_buy_workset(
        codes, broker_holdings=[{"pdno": "111111", "hldg_qty": 4}],
        broker_holdings_verified=True,
        open_orders=[{"code": "111111", "side": "BUY", "status": "INTENT", "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"}],
        account_scope="practice:test:01", trading_epoch_id="epoch-current",
    ) == ([], {"111111": "HELD_BROKER_POSITIVE"})


def test_runner_integration_maintains_original_locked_scan_and_final_authority():
    engine = (Path(__file__).resolve().parents[2] / "trader" / "pb1_engine.py").read_text("utf-8")
    start = engine.index('if (\n                os.getenv("KR_LOCKED_PREP_UNIVERSE_ENABLED"')
    end = engine.index('scan_source = "final30_locked_hot_warm"', start)
    locked = engine[start:end]
    assert "locked_new_entry_scan_codes" in locked
    assert "locked_new_buy_workset" in locked
    assert "if _locked_scan[\"state\"] == \"PREP_LOCK_SCAN_ACTIVE\"" in locked
    assert "if member[\"code\"] in _work_allowed" in locked
    assert "allow_add=allow_add_to_existing" in locked
    assert "self._compute_candidates_from_codes(scan_input_codes)" in engine
    assert "locked_new_entry_reason" in engine
    assert "broker_holdings_verified=_balance_workset_fresh" in locked


def test_pending_scope_requires_both_current_account_and_current_epoch():
    codes = ["111111", "222222", "333333", "444444"]
    orders = [
        {"code": "111111", "side": "BUY", "status": "ACKED",
         "account_id": "practice:other:01", "trading_epoch_id": "epoch-current"},
        {"code": "222222", "side": "BUY", "status": "CREATED",
         "account_id": "practice:test:01", "trading_epoch_id": "epoch-old"},
        {"code": "333333", "side": "BUY", "status": "UNRESOLVED_ACK",
         "account_id": None, "trading_epoch_id": "epoch-current"},
        {"code": "444444", "side": "BUY", "status": "UNRESOLVED_ACK",
         "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"},
    ]
    assert locked_new_buy_workset(
        codes, broker_holdings=[], open_orders=orders,
        account_scope="practice:test:01", trading_epoch_id="epoch-current",
    ) == (["111111", "222222", "333333"],
          {"444444": "PENDING_BUY_RECORDED"})
    assert locked_new_buy_workset(
        codes, broker_holdings=[], open_orders=orders,
        account_scope="practice:test:01", trading_epoch_id=None,
    ) == (codes, {})


def test_stale_or_unverified_balance_does_not_suppress_work_for_held_symbol():
    codes = ["111111", "222222"]
    broker_rows = [{"pdno": "111111", "hldg_qty": "10"}]
    assert locked_new_buy_workset(
        codes, broker_holdings=broker_rows, open_orders=[],
        broker_holdings_verified=False,
    ) == (codes, {})
    assert locked_new_buy_workset(
        codes, broker_holdings=broker_rows, open_orders=[],
        broker_holdings_verified=True,
    ) == (["222222"], {"111111": "HELD_BROKER_POSITIVE"})


def test_degraded_balance_still_allows_correctly_scoped_pending_buy_skip():
    codes = ["111111"]
    open_orders = [{"code": "111111", "side": "BUY", "status": "UNRESOLVED_ACK",
                   "account_id": "practice:test:01", "trading_epoch_id": "epoch-current"}]
    assert locked_new_buy_workset(
        codes, broker_holdings=[{"pdno": "111111", "hldg_qty": "10"}],
        broker_holdings_verified=False, open_orders=open_orders,
        account_scope="practice:test:01", trading_epoch_id="epoch-current",
    ) == ([], {"111111": "PENDING_BUY_RECORDED"})


def test_original_kis_timestamp_required_not_balance_object_construction_time():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from trader.kr.locked_new_buy_workset import originally_attested_balance_fresh

    now = datetime(2026, 12, 3, 10, 30, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    valid = {"output1": [], "output2": [{"tot_evlu_amt": "1000"}],
             "rt_cd": "0",
             "_kr_verified_fresh_at_kst": (now - timedelta(seconds=10)).isoformat()}
    assert originally_attested_balance_fresh(
        snapshot=valid, freshness_proven=True, now=now,
    )
    assert not originally_attested_balance_fresh(
        snapshot={**valid, "_kr_verified_fresh_at_kst": ""},
        freshness_proven=True, now=now,
    )
    assert not originally_attested_balance_fresh(
        snapshot={**valid, "_kr_verified_fresh_at_kst":
                  (now - timedelta(seconds=21)).isoformat()},
        freshness_proven=True, now=now,
    )
    assert not originally_attested_balance_fresh(
        snapshot=valid, freshness_proven=False, now=now,
    )
    assert not originally_attested_balance_fresh(
        snapshot={**valid, "rt_cd": "1"}, freshness_proven=True, now=now,
    )
