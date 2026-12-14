import pytest
from trader import _s03_transport_timing_candidate as m

def test_default_off_and_other_env_not_measured(monkeypatch):
    m._rows.clear()
    monkeypatch.delenv('CC_V4_TRANSPORT_METRICS',raising=False)
    called=[]
    assert m.invoke('KR',lambda:called.append(42),environment='practice') is None
    assert called==[42] and not m.snapshot()
    monkeypatch.setenv('CC_V4_TRANSPORT_METRICS','1')
    m.invoke('US',lambda:called.append(43),environment='live')
    assert called==[42,43] and not m.snapshot()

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
