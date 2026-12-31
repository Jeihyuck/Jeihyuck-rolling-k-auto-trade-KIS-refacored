from trader.kr.runner.trade_session_runner import extract_sell_orders_ack, load_pb1_session_result
from trader.pb1_runner import _write_session_result_file


def test_session_result_file_sell_ack_roundtrip(tmp_path, monkeypatch):
    path = tmp_path / "pb1_result.json"
    monkeypatch.setenv("PB1_SESSION_RESULT_PATH", str(path))

    _write_session_result_file({
        "status": "FAIL_PRECHECK",
        "exit_reason": "missing_db_exact_scored_final30",
        "sell_orders_ack": 1,
        "sell_orders": 1,
        "buy_orders": 0,
    })

    loaded = load_pb1_session_result(path)
    assert loaded["status"] == "FAIL_PRECHECK"
    assert extract_sell_orders_ack(loaded) == 1


def test_same_day_restart_rejects_previous_result_and_accepts_atomic_new_result(tmp_path,monkeypatch):
    from trader.kr.runner.trade_session_runner import _pb1_result_revision,load_current_pb1_session_result
    path=tmp_path/"pb1_result.json"
    monkeypatch.setenv("PB1_SESSION_RESULT_PATH",str(path))
    _write_session_result_file({"status":"OK","sell_orders_ack":7})
    previous=_pb1_result_revision(path)
    assert load_current_pb1_session_result(path,previous)=={}
    _write_session_result_file({"status":"OK","sell_orders_ack":0})
    assert load_current_pb1_session_result(path,previous)["sell_orders_ack"]==0
    path.write_text('{"status":',encoding="utf-8")
    assert load_current_pb1_session_result(path,previous)=={}


def test_failed_atomic_publication_preserves_previous_result(tmp_path,monkeypatch):
    import os
    from trader.kr.runner.trade_session_runner import _pb1_result_revision,load_current_pb1_session_result
    path=tmp_path/"pb1_result.json"
    monkeypatch.setenv("PB1_SESSION_RESULT_PATH",str(path))
    _write_session_result_file({"status":"OK","sell_orders_ack":7})
    previous=_pb1_result_revision(path)
    def fail(*args):
        raise OSError("simulated publication failure")
    monkeypatch.setattr(os,"replace",fail)
    _write_session_result_file({"status":"OK","sell_orders_ack":0})
    assert _pb1_result_revision(path)==previous
    assert load_current_pb1_session_result(path,previous)=={}
    assert load_pb1_session_result(path)["sell_orders_ack"]==7
    assert list(tmp_path.iterdir())==[path]
