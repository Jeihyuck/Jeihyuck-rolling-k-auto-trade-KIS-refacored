import pytest
from trader import _s03_transport_timing_candidate as m

def test_default_on_only_in_practice_and_explicit_off(monkeypatch):
    m._rows.clear()
    monkeypatch.delenv('CC_V4_TRANSPORT_METRICS',raising=False)
    called=[]
    assert m.invoke('KR',lambda:called.append(42),environment='practice') is None
    assert called == [42] and len(m.snapshot()) == 1
    m._rows.clear()
    monkeypatch.setenv("CC_V4_TRANSPORT_METRICS", "0")
    m.invoke("KR", lambda: called.append(11), environment="practice")
    assert called == [42, 11] and not m.snapshot()
    monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    m.invoke('US',lambda:called.append(43),environment='live')
    m.invoke("US", lambda: called.append(17), environment=None)
    assert called == [42, 11, 43, 17] and not m.snapshot()

def test_capacity_and_no_sensitive_data(monkeypatch):
    m._rows.clear()
    monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    for _ in range(m.CAPACITY+20):
        assert m.invoke('KR',lambda:'FAKE_PRIVATE_BODY',environment='practice')=='FAKE_PRIVATE_BODY'
    states=m.snapshot()
    assert len(states)==m.CAPACITY and 'FAKE_PRIVATE_BODY' not in str(states)
    assert all(state[1:3]==('KR','http_returned') and state[3]>=0 for state in states)

def test_clock_failure_cannot_change_order(monkeypatch):
    monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    monkeypatch.setattr(m,'monotonic_ns',lambda: (_ for _ in ()).throw(RuntimeError('fake clock failure')))
    o=object()
    assert m.invoke('US',lambda:o,environment='practice') is o

def test_lost_reply_is_original_error(monkeypatch):
    m._rows.clear();monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    error=TimeoutError('REDACTED')
    with pytest.raises(TimeoutError) as caught:
        m.invoke('US',lambda: (_ for _ in ()).throw(error),environment='practice')
    assert caught.value is error and list(m.snapshot())[0][1:3]==('US','transport_error')

def test_orders_dont_wait_for_consumer_lock(monkeypatch):
    import threading
    m._rows.clear()
    monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    done=threading.Event()
    outcome=[]
    def fake_transport():
        outcome.append('called')
        return 'original'
    def order_thread():
        outcome.append(m.invoke('US',fake_transport,environment='practice'))
        done.set()
    with m._lock:
        t=threading.Thread(target=order_thread)
        t.start()
        assert done.wait(1), 'telemetry lock blocked order'
        assert not m.snapshot()
    t.join(timeout=1)
    assert outcome==['called','original'] and not m.snapshot()

def test_reader_separates_markets_and_failures(monkeypatch):
    m._rows.clear()
    monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    monkeypatch.setattr(m,'monotonic_ns',iter([10,13,20,30,40,60,70,99]).__next__)
    m.invoke('KR',lambda: True,environment='practice')
    m.invoke('KR',lambda: True,environment='practice')
    m.invoke('US',lambda: True,environment='practice')
    with pytest.raises(ValueError):
        m.invoke('US',lambda: (_ for _ in ()).throw(ValueError('fake sensitive payload')),environment='practice')
    report=m.aggregate_for_review()
    assert report['mode']=='RETAINED_SAMPLE_ONLY'
    assert [(r['market'],r['status'],r['n'],r['p50_ns'],r['p95_ns']) for r in report['stats']]==[
      ('KR','http_returned',2,3,10),('US','http_returned',1,20,20),('US','transport_error',1,29,29)]
    assert 'fake sensitive' not in str(report)


@pytest.mark.parametrize(
    ("market", "file", "order_path", "other_path"),
    [
        ("KR", "trader/kis_wrapper.py", "/uapi/domestic-stock/v1/trading/order-cash",
         "/uapi/domestic-stock/v1/trading/order-rvsecncl"),
        ("US", "trader/us/execution/kis_us_client.py", "/uapi/overseas-stock/v1/trading/order",
         "/uapi/overseas-stock/v1/trading/order-rvsecncl"),
    ],
)
@pytest.mark.parametrize("enabled", [False, True])
def test_native_transport_branch_calls_once(monkeypatch, market, file, order_path, other_path, enabled):
    """Run the actual client branch with an in-process transport, never a broker."""
    import ast
    from pathlib import Path
    from types import SimpleNamespace

    m._rows.clear()
    monkeypatch.setenv("CC_V4_TRANSPORT_METRICS", "1" if enabled else "0")
    source = Path(__file__).resolve().parents[1] / file
    tree = ast.parse(source.read_text(encoding="utf-8"))
    branches = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.If)
        and any(
            isinstance(stmt, ast.ImportFrom)
            and stmt.module == "trader._s03_transport_timing_candidate"
            for stmt in node.body
        )
    ]
    assert len(branches) == 1
    snippet = compile(ast.Module(body=branches, type_ignores=[]), str(source), "exec")
    response = object()
    calls = []

    def fake_http(*args, **kwargs):
        calls.append((args, kwargs))
        return response

    url = "https://not-a-broker.invalid/order"
    for path in (order_path, other_path):
        scope = {
            "self": SimpleNamespace(env="practice", _env="practice",
                                    session=SimpleNamespace(request=fake_http)),
            "requests": SimpleNamespace(post=fake_http),
            "method": "POST", "path": path, "url": url, "request_timeout": 3,
            "timeout": 3, "kwargs": {"json": {"test": True}},
            "headers": {"x-test": "fake"}, "body": {"test": True},
        }
        exec(snippet, scope)
        assert scope["resp"] is response
    expected = ((("POST", url), {"timeout": 3, "json": {"test": True}})
                if market == "KR" else ((url,), {"headers": {"x-test": "fake"},
                                                 "json": {"test": True}, "timeout": 3}))
    assert calls == [expected, expected]
    assert [row[1:3] for row in m.snapshot()] == ([(market, "http_returned")] if enabled else [])


def _fake_us_tick(**_kwargs):
    return m.invoke("US", lambda: {"unchanged": True}, environment="practice")


def _report_line(caplog):
    import json
    marker = "[CC_V4_ORDER_HTTP_TIMING] "
    lines = [row.getMessage() for row in caplog.records if marker in row.getMessage()]
    assert len(lines) == 1
    return json.loads(lines[0].split(marker, 1)[1])


def _perform_kr_tick_and_emit(call):
    # The deployed KR runtime installs a watchdog wrapper. Run whichever
    # watchdog is active, then execute the real enclosing loop's log statement.
    import ast
    from pathlib import Path
    from trader import pb1_runner

    path = Path(pb1_runner.__file__)
    tree = ast.parse(path.read_text(encoding="utf-8"))
    loops = [node for node in ast.walk(tree) if isinstance(node, ast.Try)
             and any(isinstance(stmt, ast.Assign)
                     and isinstance(stmt.value, ast.Call)
                     and isinstance(stmt.value.func, ast.Name)
                     and stmt.value.func.id == "_run_once_with_hard_timeout"
                     for stmt in node.body)]
    assert len(loops) == 1
    emit = [stmt for stmt in loops[0].finalbody if isinstance(stmt, ast.Expr)
            and isinstance(stmt.value, ast.Call) and isinstance(stmt.value.func, ast.Name)
            and stmt.value.func.id == "_emit_s03_report"]
    assert len(emit) == 1
    statement = compile(ast.Module(body=emit, type_ignores=[]), str(path), "exec")
    try:
        return pb1_runner._run_once_with_hard_timeout(timeout_sec=2, call=call)
    finally:
        exec(statement, vars(pb1_runner))


def test_kr_run_once_reports_outside_alarm_without_duplicate(monkeypatch, caplog):
    import logging
    from trader import pb1_runner

    caplog.set_level(logging.INFO)
    m._rows.clear()
    monkeypatch.delenv("CC_V4_TRANSPORT_METRICS", raising=False)
    result = _perform_kr_tick_and_emit(lambda: m.invoke("KR", lambda: "same", environment="practice"))
    assert result == "same"
    assert _report_line(caplog)["stats"][0]["market"] == "KR"
    assert m.take_report("KR") is None


def test_us_child_reports_to_parent_without_changing_result(monkeypatch, caplog):
    import logging
    from trader.us.runner.tick_process import run_tick_in_process

    caplog.set_level(logging.INFO)
    monkeypatch.delenv("CC_V4_TRANSPORT_METRICS", raising=False)
    m._rows.clear()
    default_on = run_tick_in_process(_fake_us_tick, kwargs={}, timeout_sec=3)
    stats = _report_line(caplog)["stats"]
    assert stats[0]["market"] == "US" and stats[0]["n"] == 1
    assert not m.snapshot()
    caplog.clear()
    monkeypatch.setenv("CC_V4_TRANSPORT_METRICS", "0")
    default_off = run_tick_in_process(_fake_us_tick, kwargs={}, timeout_sec=3)
    assert default_on.result == default_off.result == {"unchanged": True}
    assert "[CC_V4_ORDER_HTTP_TIMING]" not in caplog.text


def test_log_write_failure_does_not_change_order_result(monkeypatch):
    from trader import pb1_runner

    def broken_sink(*args, **kwargs):
        raise OSError("fake log failure")

    monkeypatch.delenv("CC_V4_TRANSPORT_METRICS", raising=False)
    monkeypatch.setattr(pb1_runner.logger, "info", broken_sink)
    ret = _perform_kr_tick_and_emit(lambda: m.invoke("KR", lambda: "same", environment="practice"))
    assert ret == "same"


def test_both_markets_logs_are_readable_after_execution(monkeypatch, tmp_path):
    import json
    import logging
    from trader import pb1_runner
    from trader.us.runner import tick_process

    m._rows.clear()
    monkeypatch.delenv("CC_V4_TRANSPORT_METRICS", raising=False)
    target = tmp_path / "wsl-session.log"
    logger = logging.Logger("isolated-session", level=logging.INFO)
    monkeypatch.setattr(pb1_runner, "logger", logger)
    monkeypatch.setattr(tick_process, "logger", logger)
    handler = logging.FileHandler(target, encoding="utf-8")
    logger.addHandler(handler)
    try:
        assert _perform_kr_tick_and_emit(
            lambda: m.invoke("KR", lambda: "TEST_BODY", environment="practice"),
        ) == "TEST_BODY"
        assert tick_process.run_tick_in_process(_fake_us_tick, kwargs={}, timeout_sec=3).result == {"unchanged": True}
    finally:
        logger.removeHandler(handler)
        handler.close()
    raw = target.read_text(encoding="utf-8")
    assert "TEST_BODY" not in raw
    reports = [json.loads(line.split("] ", 1)[1]) for line in raw.splitlines()]
    assert [report["stats"][0]["market"] for report in reports] == ["KR", "US"]
    assert all(report["stats"][0]["n"] == 1 for report in reports)
