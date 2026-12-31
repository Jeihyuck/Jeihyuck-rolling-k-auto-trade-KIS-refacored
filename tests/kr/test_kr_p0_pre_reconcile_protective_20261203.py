"""Read-only pre-reconcile protective policy, not an independent broker writer."""
from datetime import datetime, timezone
from pathlib import Path
import threading

import trader.kr.pre_reconcile_protective_policy as mod
from trader.kr.opening_bar_contract import KST


def pos(code="000001"):
    return {
        "code":code, "status":"OPEN", "strategy":"pb1_pullback_close",
        "exit_policy_family":"SWING_STAGED_EXIT", "position_cycle_id":"cycle",
        "portfolio_epoch_id":"portfolio", "trading_epoch_id":"epoch",
        "avg_buy_price":100.0, "qty":10, "orderable_qty":10,
        "entry_exit_plan_json":{"exit_policy_family":"SWING_STAGED_EXIT"},
        "position_meta":{"initial_stop_price":93},
    }


def test_snapshot_filters_other_owner_duplicates_and_missing_broker_qty():
    raw=[pos(),pos("122630"),{**pos("000002"),"trading_epoch_id":"old"}]
    holdings=[{"pdno":"000001","hldg_qty":"10"},
              {"pdno":"000002","hldg_qty":"10"}]
    assert [x["code"] for x in mod.owned_stop36_snapshot(
        positions=raw,broker_holdings=holdings,active_trading_epoch="epoch",active_portfolio_epochs={"portfolio"}
    )]==["000001"]
    assert mod.owned_stop36_snapshot(
        positions=[pos()], broker_holdings=holdings+[holdings[0]],
        active_trading_epoch="epoch",active_portfolio_epochs={"portfolio"}
    )==[]
    assert mod.owned_stop36_snapshot(
        positions=[pos()], broker_holdings=holdings,active_trading_epoch="",active_portfolio_epochs={"portfolio"}
    )==[]


def test_same_existing_paper_policy_hard_signal_is_non_authorizing(monkeypatch):
    def verified(quote,code,now):return quote.get("code")==code
    monkeypatch.setattr("trader.kr.executable_quote.verified_price", verified)
    t=datetime(2026,12,3,10,10,tzinfo=KST)
    hit=mod.read_only_policy_signal(
        pos(),now=t,tick_id="run-1",
        read_quote=lambda c: {"code":c,"source":"KIS_WEBSOCKET","last":93},
    )
    assert hit["hard"] is True
    assert hit["is_order_authorization"] is False
    assert "qty" not in hit and "order_id" not in hit
    assert mod.read_only_policy_signal(
        pos(),now=t,tick_id="run-1",
        read_quote=lambda c: {"code":c,"source":"REST","last":93},
    ) is None
    assert mod.read_only_policy_signal(
        pos("122630"),now=t,tick_id="run-1",
        read_quote=lambda c: {"code":c,"source":"KIS_WEBSOCKET","last":90},
    ) is None


def test_observer_cannot_spawn_second_worker_when_first_stuck(monkeypatch):
    from datetime import datetime
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026,12,3,10,20,tzinfo=KST)
    monkeypatch.setattr(mod,"datetime",Clock)
    monkeypatch.setattr(mod,"_SLOT",threading.BoundedSemaphore(1))
    entered,release=threading.Event(),threading.Event()
    def blocked(code):
        entered.set()
        assert release.wait(3)
        return None
    first=mod.PreReconcileProtectiveObserver([pos()],tick_id="run",read_quote=blocked).start()
    assert entered.wait(1)
    second=mod.PreReconcileProtectiveObserver([pos()],tick_id="run").start()
    assert first.started and second._worker is None
    first.close()
    assert mod.PreReconcileProtectiveObserver([pos()],tick_id="run").start()._worker is None
    release.set()
    first._worker.join(timeout=2)
    assert not first._worker.is_alive()


def test_broker_submit_code_not_reachable_from_readonly_worker():
    p=Path(__file__).resolve().parents[2]
    source=(p/"trader/kr/pre_reconcile_protective_policy.py").read_text()
    runner=(p/"trader/pb1_runner.py").read_text()
    assert "evaluate_kr_pb1_paper_stop36(" in source
    assert ".sell_stock_market(" not in source
    assert ".buy_stock(" not in source
    assert "PositionsRepo(engine).list_active_positions_for_exit(" in runner
    assert "PreReconcileProtectiveObserver(" in runner
    assert "[KR_P0][PRE_RECONCILE_POLICY_OBSERVATION]" in runner


def test_ten_eligible_swing_positions_and_policy_missing_are_not_misclassified():
    # Live DB can contain additional POLICY_MISSING owner cycles. The
    # protective-only population, not all positions, is the bounded set.
    raw=[pos(f"{n:06d}") for n in range(1,11)]
    raw.extend([{**pos("000011"),"exit_policy_family":"POLICY_MISSING"},
                {**pos("000012"),"exit_policy_family":"POLICY_MISSING"}])
    broker=[{"pdno":x["code"],"hldg_qty":"10"} for x in raw]
    scoped=mod.owned_stop36_snapshot(positions=raw,broker_holdings=broker,
                                    active_trading_epoch="epoch",active_portfolio_epochs={"portfolio"})
    assert len(scoped)==10
    raw[10]["exit_policy_family"]="SWING_STAGED_EXIT"
    # An 11th actually eligible SWING holding is NOT silently skipped.
    assert mod.owned_stop36_snapshot(positions=raw,broker_holdings=broker,
                                     active_trading_epoch="epoch",active_portfolio_epochs={"portfolio"})==[]


def test_ended_portfolio_epoch_never_contributes_pre_reconcile_policy_signal():
    raw=[pos(),{**pos("000002"),"portfolio_epoch_id":"old-ended-portfolio"}]
    broker=[{"pdno":"000001","hldg_qty":"10"},
            {"pdno":"000002","hldg_qty":"10"}]
    eligible=mod.owned_stop36_snapshot(
        positions=raw, broker_holdings=broker,
        active_trading_epoch="epoch", active_portfolio_epochs={"portfolio"},
    )
    assert [p["code"] for p in eligible]==["000001"]
    assert mod.owned_stop36_snapshot(
        positions=raw,broker_holdings=broker,
        active_trading_epoch="epoch",active_portfolio_epochs=set(),
    ) == []
