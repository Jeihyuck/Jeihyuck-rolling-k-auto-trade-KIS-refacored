"""KR416 concurrent read-only native minute monitor regression."""
from datetime import datetime, timedelta
from pathlib import Path

from trader.kr.minute_event_monitor import LockedMinuteMonitor
from trader.kr.opening_bar_contract import KST

DAY = "2026-12-01"
SCOPE = "practice:12345678:01"


def at(h, m, s=0):
    return datetime(2026, 12, 1, h, m, s, tzinfo=KST)


def verified(symbol, minute):
    return {"code": symbol, "tier": "WARM",
            "bar_ts": minute.isoformat(),
            "is_order_authorization": False, "proof_sha256": "native-verified"}


def test_observes_two_distinct_minutes_while_canonical_tick_is_busy():
    """The independent monitor does not need the canonical loop to poll."""
    bar1, bar2 = at(9, 30), at(9, 31)
    sequence = [
        [verified("000006", bar1)],
        [verified("000006", bar2)],
        [],
    ]
    def reader(**kwargs):
        return sequence.pop(0)
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=reader, clock=lambda: at(9, 32, 10))
    assert monitor.observe_once(at(9, 31, 5)) == 1
    # No canonical buyer wake occurs between these observations.
    assert monitor.observe_once(at(9, 32, 5)) == 1
    stats = monitor.snapshot()
    assert stats["verified"] == 2 and stats["delivered"] == 0
    delivered = monitor.take_fresh(at(9, 32, 10))
    assert [x["bar_ts"] for x in delivered] == [bar1.isoformat(), bar2.isoformat()]
    assert monitor.take_fresh(at(9, 32, 10)) == []
    assert monitor.snapshot()["delivered"] == 2


def test_stale_bar_never_enters_canonical_recheck():
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000001", at(9, 30))])
    monitor.observe_once(at(9, 31, 5))
    assert monitor.take_fresh(at(9, 34)) == []
    assert monitor.snapshot()["expired"] == 1


def test_monitor_never_promotes_out_of_scope_or_order_authority():
    fake = [verified("000006", at(9, 30)),
            {**verified("000007", at(9, 30)), "is_order_authorization": True}]
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: fake)
    assert monitor.observe_once(at(9, 25)) == 0
    assert monitor.observe_once(at(9, 31, 10)) == 1
    rows = monitor.take_fresh(at(9, 31, 10))
    assert len(rows) == 1 and rows[0]["code"] == "000006"
    assert all(x["is_order_authorization"] is False for x in rows)


def test_duplicate_native_bar_not_reprocessed():
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000006", at(9, 30))])
    assert monitor.observe_once(at(9, 31)) == 1
    assert monitor.observe_once(at(9, 31, 1)) == 0
    assert monitor.snapshot()["verified"] == 1


def test_reader_exception_is_no_order_not_fail_open():
    def bad(**kwargs):
        raise ConnectionError("native proof missing")
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE, reader=bad)
    assert monitor.observe_once(at(9, 31)) == 0
    assert monitor.take_fresh(at(9, 31)) == []
    assert monitor.snapshot()["errors"] == 1


def test_runner_monitor_only_assists_serial_writer_and_has_protective_priority():
    monitor = Path("trader/kr/minute_event_monitor.py").read_text()
    runner = Path("trader/pb1_runner.py").read_text()
    quote_wake = Path("trader/kr/quote_wake.py").read_text()
    assert "submit_order" not in monitor and "place_order" not in monitor
    assert "get_intraday_candles_today" not in monitor
    assert "_kr416_monitor.start()" in runner
    assert "_kr416_monitor.stop()" in runner
    assert "tick_total_api_submitted" in runner
    assert "event_to_order_attribution=UNVERIFIED" in runner
    assert "if protective_targets:" in quote_wake
    assert "if minute_probe is not None:" in quote_wake


def test_serial_boundary_coalesces_latest_per_symbol_and_drops_stale_or_wrong_owner():
    from trader.kr.minute_event_monitor import coalesce_fresh_notifications
    events = [
        verified("000006", at(9, 30)),
        verified("000006", at(9, 31)),
        verified("000007", at(9, 31)),
        verified("000008", at(9, 28)),
        verified("000009", at(9, 32)),
        verified("122630", at(9, 31)),
        {**verified("000010", at(9, 31)), "is_order_authorization": True},
        {**verified("000011", at(9, 31)), "tier": "COLD"},
    ]
    selected = coalesce_fresh_notifications(events, now=at(9, 32, 10), date=DAY)
    assert [(row["code"], row["bar_ts"]) for row in selected] == [
        ("000006", at(9, 31).isoformat()), ("000007", at(9, 31).isoformat())]
    assert coalesce_fresh_notifications(events, now=at(15, 5), date=DAY) == []
    assert coalesce_fresh_notifications(events, now=at(9, 32, 10), date="2026-11-30") == []


def test_active_checkpoint_reaches_last_warm_without_increasing_probe_batch():
    from trader.kr.quote_wake import ActiveEntryYield, QuoteWakeState
    state = QuoteWakeState()
    state.locked_minute_monitor = object()
    targets = [{"code": f"{i:06d}", "account_scope": SCOPE,
                "is_order_authorization": False} for i in range(1, 11)]
    visited = []
    def probe(target, now):
        visited.append(target["code"])
        if target["code"] == "000010":
            return {"code": target["code"], "latest_bar_ts": at(9, 30).isoformat(),
                    "is_order_authorization": False}
    active = ActiveEntryYield(state, probe=probe)
    for slot in range(4):
        before = len(visited)
        hit = active.check(targets, now=lambda: at(9, 31, 10),
                           monotonic=lambda: float(slot * 2))
        assert len(visited) - before <= 3
        if hit:
            break
    assert hit["code"] == "000010"
    assert hit["is_order_authorization"] is False
    assert set(visited) == {target["code"] for target in targets}
    assert QuoteWakeState().select_targets(targets, lane="active") == targets[:3]


def test_active_and_idle_round_robin_are_independent():
    from trader.kr.quote_wake import QuoteWakeState
    state = QuoteWakeState()
    state.locked_minute_monitor = object()
    targets = list(range(10))
    assert state.select_targets(targets, lane="active") == [0, 1, 2]
    assert state.select_targets(targets, lane="active") == [3, 4, 5]
    assert state.select_targets(targets, lane="idle") == [0, 1, 2]
    assert state.select_targets(targets, lane="active") == [6, 7, 8]
    assert state.select_targets(targets, lane="active") == [9, 0, 1]


def test_runner_consumes_latest_events_at_tick_boundary_and_not_in_reconcile_fence():
    source = Path("trader/pb1_runner.py").read_text()
    start = source.index("# Also consume events at every normal serial tick boundary")
    end = source.index("_run_once_with_hard_timeout(", start)
    boundary = source[start:end]
    assert 'last_result_status != "BLOCKED_RECONCILE"' in boundary
    assert 'os.getenv("PB1_PENDING_RECONCILE_ONLY", "0") != "1"' in boundary
    assert "_kr416_minute_probe()" in boundary
    assert "_kr416_tick_event = _kr416_pending" in boundary
    assert "_kr416_pending = None" in boundary
    assert '"events": _kr416_tick_event["events"]' in boundary
    idle = source[source.index("_fenced_wakes = _kr_reconcile_fenced_protective_wakes("):]
    assert 'elif (result_status != "BLOCKED_RECONCILE"' in idle


def test_0855_preflight_distinguishes_owner_ipc_from_actual_fresh_book(monkeypatch):
    from scripts import kr_opening_observer as obs
    class ReadOnly:
        env = "practice"
        CANO = "12345678"
        ACNT_PRDT_CD = "01"
        def _inquire_balance_page(self, fk, nk):
            return {"rt_cd": "0", "output1": [], "output2": [{"dnca_tot_amt": "100"}]}
    priority = {"state": "PREP_COLLECTION_ACTIVE", "hot": ["000001"], "warm": ["000006"]}
    kis = ReadOnly()
    health = obs.locked_preopen_transport_health(
        kis=kis, priority=priority, account_scope=SCOPE,
        observed_at=at(8, 55), ws_service=object(), http_enabled=lambda: True,
        read_owner=lambda *a, **kw: (True, None))
    assert health["rest"] == "AUTHENTICATED_GET_OK"
    assert health["ws"] == "OWNER_REACHABLE_BOOK_WAIT"
    assert health["state"] == "DATA_WAIT"
    assert health["order_authorization"] is False
    assert kis._kr_stage_deadline is None
    from trader.kr import executable_quote
    monkeypatch.setattr(executable_quote, "verified_price", lambda *a, **kw: True)
    monkeypatch.setattr(executable_quote, "complete_book", lambda *a, **kw: True)
    health = obs.locked_preopen_transport_health(
        kis=kis, priority=priority, account_scope=SCOPE,
        observed_at=at(8, 55), ws_service=object(), http_enabled=lambda: True,
        read_owner=lambda *a, **kw: (True, {"source": "KIS_WEBSOCKET"}))
    assert health["state"] == "TRANSPORT_READY"
    assert health["order_authorization"] is False


def test_0855_preflight_rejects_stub_wrong_account_and_after_open():
    from scripts import kr_opening_observer as obs
    class Stub:
        env = "practice"
        CANO = "12345678"
        ACNT_PRDT_CD = "01"
        def _inquire_balance_page(self, fk, nk):
            return {"rt_cd": "0", "_diag_stub": True, "output1": [], "output2": [{}]}
    args = dict(kis=Stub(), priority={"state": "PREP_COLLECTION_ACTIVE", "hot": ["000001"], "warm": []},
                account_scope=SCOPE, observed_at=at(8, 55), ws_service=object(),
                read_owner=lambda *a, **kw: (False, None), http_enabled=lambda: True)
    assert obs.locked_preopen_transport_health(**args)["rest"] == "RESPONSE_UNVERIFIED"
    assert obs.locked_preopen_transport_health(**{**args, "observed_at": at(9, 0)})["rest"] == "UNVERIFIED"
    assert obs.locked_preopen_transport_health(**{**args, "account_scope": "practice:99999999:01"})["rest"] == "UNVERIFIED"
    assert obs.locked_preopen_transport_health(**{**args, "http_enabled": lambda: False})["rest"] == "HTTP_DISABLED"


def test_locked_minute_preempt_does_not_drain_and_latches_until_finalize():
    from trader.kr.minute_event_monitor import LockedMinutePreSubmitYield
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000006", at(9, 30))])
    gate = LockedMinutePreSubmitYield(monitor, already_woken=False)
    assert gate.check(now=at(9, 31)) is None
    monitor.observe_once(at(9, 31, 5))
    hit = gate.check(now=at(9, 31, 6))
    assert hit["code"] == "000006" and hit["is_order_authorization"] is False
    assert monitor.snapshot()["delivered"] == 0
    # Do not turn a partial candidate list into an actionable list if the
    # event expires before the outer checkpoint finalizes the current tick.
    assert gate.check(now=at(9, 34)) == hit
    assert monitor.take_fresh(at(9, 31, 7))[0]["code"] == "000006"


def test_locked_minute_preempt_does_not_restart_a_woken_tick_or_use_stale_events():
    from trader.kr.minute_event_monitor import LockedMinutePreSubmitYield
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000006", at(9, 30))])
    monitor.observe_once(at(9, 31, 5))
    assert LockedMinutePreSubmitYield(monitor, already_woken=True).check(now=at(9, 31, 6)) is None
    assert LockedMinutePreSubmitYield(monitor, already_woken=False).check(now=at(9, 34)) is None
    assert monitor.snapshot()["delivered"] == 0


def test_canonical_minute_preempt_is_wired_to_pre_submit_only_and_sell_first():
    from trader.pb1_runner import _kr_active_entry_yield_resume
    source = Path("trader/pb1_engine.py").read_text()
    checkpoint = source.split("    def _kr_pre_submit_checkpoint(self):", 1)[1].split(
        "    def _compute_candidates_from_codes", 1)[0]
    assert checkpoint.index("self._kr_protection_checkpoint()") < checkpoint.index("minute.check(")
    assert "checkpoint=self._kr_pre_submit_checkpoint" in source
    assert "if self._kr_pre_submit_checkpoint():" in source
    assert 'already_woken=bool(os.getenv("KR416_MINUTE_WAKE_JSON"))' in source
    assert "protective_checkpoint=self._kr_protection_checkpoint" in source
    assert "action=END_ENTRY_BEFORE_SUBMIT order_authorization=0" in source
    # The runner's existing clean zero-submit resume guard remains mandatory.
    import inspect
    runner = inspect.getsource(_kr_active_entry_yield_resume)
    assert "_kr_fresh_policy_wait_resume" in runner


def test_production_wait_registry_retains_all_locked_members_without_legacy_expansion():
    from trader.kr.quote_wake import remember_wait_target, QuoteWakeState
    locked, legacy = {}, {}
    for i in range(1, 12):
        target = {"code": f"{i:06d}", "account_scope": SCOPE,
                  "is_order_authorization": False, "revision": 1}
        remember_wait_target(locked, target, locked=True)
        remember_wait_target(legacy, target, locked=False)
    assert list(locked) == [f"{i:06d}" for i in range(1, 11)]
    assert list(legacy) == ["000001", "000002", "000003"]
    remember_wait_target(locked, {**locked["000010"], "revision": 2}, locked=True)
    assert locked["000010"]["revision"] == 2
    remember_wait_target(locked, {"code": "000001", "is_order_authorization": True}, locked=True)
    assert locked["000001"]["is_order_authorization"] is False
    state = QuoteWakeState()
    state.locked_minute_monitor = object()
    assert {t["code"] for _ in range(4) for t in state.select_targets(locked.values(), lane="active")} == set(locked)
    assert "remember_wait_target(" in Path("trader/pb1_engine.py").read_text()

def test_expired_superseded_observation_is_separate_from_latest_missed_deadline():
    sequence = [[verified("000006", at(9, 30))],
                [verified("000006", at(9, 31))],
                [verified("000007", at(9, 31))]]
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: sequence.pop(0))
    monitor.observe_once(at(9, 31, 5))
    monitor.observe_once(at(9, 32, 5))
    monitor.observe_once(at(9, 32, 6))
    assert monitor.take_fresh(at(9, 35)) == []
    stats = monitor.snapshot()
    assert stats["expired"] == 3
    assert stats["expired_superseded"] == 1
    assert stats["expired_latest"] == 2


def test_delivery_wait_time_is_measured_separately_from_bar_age():
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000006", at(9, 30))])
    monitor.observe_once(at(9, 31, 5))
    assert len(monitor.take_fresh(at(9, 31, 8))) == 1
    stats = monitor.snapshot()
    assert stats["delivery_measured"] == 1
    assert stats["delivery_ms_max"] == 3000
    assert stats["delivery_ms_total"] == 3000
