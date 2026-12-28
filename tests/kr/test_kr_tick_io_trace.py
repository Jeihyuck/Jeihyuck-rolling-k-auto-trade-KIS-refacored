import json
import threading
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text

from trader.kr import tick_io_trace as io
from trader.kr.sql_tick_trace import KRTickSQLTrace


def test_scope_records_monotonic_http_and_retries_without_secret():
    with patch.object(io,"monotonic",side_effect=[1.,2.,3.,5.,6.,9.]):
        with io.KRTickIOTrace(0.) as trace:
            with io.measure_kr_tick_io("KIS_HTTP","inquire-balance") as sample:
                sample.http_status(200)
            with io.kr_tick_io_wait_reason("HTTP_RETRY"):
                with io.measure_kr_tick_io("KIS_WAIT",io.current_kr_tick_wait_reason()):
                    pass
            with io.measure_kr_tick_io("DB_RETRY_WAIT","private-key-never-record"):
                pass
        assert trace.snapshot()["samples"]==[
            ["KIS_HTTP","inquire-balance",1000.,1000.,"RETURNED",200],
            ["KIS_WAIT","HTTP_RETRY",3000.,2000.,"RETURNED",None],
            ["DB_RETRY_WAIT","OTHER",6000.,3000.,"RETURNED",None]]
        assert "private-key" not in json.dumps(trace.snapshot())
    assert io.current_kr_tick_wait_reason()=="BUDGETED_UNCLASSIFIED"


def test_caps_threads_exception_and_reset():
    class TickTimeoutError(Exception):
        pass
    with io.KRTickIOTrace(io.monotonic(),limit=1) as trace:
        def worker():
            with io.measure_kr_tick_io("KIS_HTTP","inquire-balance"):
                pass
        thread=threading.Thread(target=worker)
        thread.start()
        thread.join()
        with pytest.raises(TickTimeoutError):
            with io.measure_kr_tick_io("KIS_HTTP","inquire-balance"):
                raise TickTimeoutError()
        with io.measure_kr_tick_io("KIS_WAIT","HTTP_RETRY"):
            pass
    with io.measure_kr_tick_io("KIS_HTTP","inquire-balance"):
        pass
    snap=trace.snapshot()
    assert snap["samples"][0][4]=="TIMEOUT"
    assert snap["dropped_starts"]==1
    assert snap["counts"]=={"KIS_HTTP_start":1,"KIS_HTTP_TIMEOUT":1,"KIS_WAIT_start":1}


def test_exact_sql_scope_and_io_are_not_stage_attributed():
    engine=create_engine("sqlite://")
    try:
        with KRTickSQLTrace(engine,origin=io.monotonic()) as trace:
            with io.measure_kr_tick_io("KIS_HTTP","inquire-balance") as sample:
                sample.http_status(429)
                with engine.connect() as conn:
                    assert conn.execute(text("SELECT 1")).scalar()==1
        result=trace.snapshot()
        assert result["io_timing"]["samples"][0][-1]==429
        assert result["stage_attributed"] is False
        assert result["io_timing"]["stage_attributed"] is False
        with io.measure_kr_tick_io("KIS_HTTP","inquire-balance"):
            pass
        assert len(trace.snapshot()["io_timing"]["samples"])==1
    finally:
        engine.dispose()

def test_actual_sleep_helpers_keep_budget_and_retry_behavior(monkeypatch):
    import ast
    import logging
    from pathlib import Path
    from types import SimpleNamespace
    root=Path(__file__).resolve().parents[2]
    def fn(path,name,namespace):
        source=ast.parse((root/path).read_text())
        node=next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name==name)
        exec(compile(ast.Module(body=[node],type_ignores=[]),str(path),"exec"),namespace)
        return namespace[name]
    from typing import Callable, TypeVar
    from sqlalchemy.engine import Engine
    clock=SimpleNamespace(sleep=lambda _:None)
    kr_ns={"time":clock,"logger":logging.getLogger(__name__),
           "kr_tick_remaining_sec":lambda deadline:0.,
           "measure_kr_tick_io":io.measure_kr_tick_io,
           "current_kr_tick_wait_reason":io.current_kr_tick_wait_reason}
    sleep=fn("trader/kis_wrapper.py","_kr_sleep_with_budget",kr_ns)
    retry_ns={"Engine":Engine,"Callable":Callable,"T":TypeVar("T"),
              "time":clock,"logger":logging.getLogger(__name__),
              "_backoff_seconds":lambda attempt:1., "is_transient_db_error":lambda exc:True,
              "measure_kr_tick_io":io.measure_kr_tick_io}
    retry=fn("trader/db/retry.py","run_with_db_retry",retry_ns)

    sleeps=[]
    engine=SimpleNamespace(dispose=lambda:None)
    monkeypatch.setattr(clock,"sleep",lambda duration:sleeps.append(duration))
    attempts=[]
    def work():
        attempts.append(1)
        if len(attempts)==1:
            raise RuntimeError("synthetic transient")
        return 17
    with io.KRTickIOTrace(io.monotonic()) as trace:
        assert sleep(1.) is False
        kr_ns["kr_tick_remaining_sec"]=lambda deadline:10.
        with io.kr_tick_io_wait_reason("HTTP_RETRY"):
            assert sleep(1.) is True
        assert retry(engine,fn=work,operation="load_price_daily")==17
    assert sleeps==[1.,1.]
    assert len(attempts)==2
    assert [(s[0],s[1]) for s in trace.snapshot()["samples"]]==[
        ("KIS_WAIT","HTTP_RETRY"),("DB_RETRY_WAIT","load_price_daily")]
