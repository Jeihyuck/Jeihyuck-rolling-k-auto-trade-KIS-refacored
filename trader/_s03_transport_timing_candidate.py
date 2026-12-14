"""Bounded, practice-only order HTTP timing; no order-side logging."""
from collections import deque
from itertools import count
from threading import Lock
from math import ceil
import os
import json
from time import monotonic_ns
CAPACITY=128
_rows=deque(maxlen=CAPACITY)
_seq=count(1)
_lock=Lock()

def snapshot():
    if not _lock.acquire(blocking=False):
        return ()
    try:
        return tuple(_rows)
    finally:
        _lock.release()

def _aggregate(rows):
    """Called outside order handling; numeric aggregates only, no output I/O."""
    report=[]
    for market in ('KR','US'):
        for state in ('http_returned','transport_error'):
            values=sorted(ns for _,m,o,ns in rows if m==market and o==state)
            if not values: continue
            report.append({'market':market,'status':state,'n':len(values),
                           'p50_ns':values[ceil(len(values)*.5)-1],
                           'p95_ns':values[ceil(len(values)*.95)-1]})
    return {'mode':'RETAINED_SAMPLE_ONLY','capacity':CAPACITY,'stats':report}

def aggregate_for_review():
    return _aggregate(snapshot())


def take_report(market):
    """Drain a process's samples at a completed execution boundary."""
    try:
        if not _lock.acquire(blocking=False):
            return None
        try:
            rows = tuple(row for row in _rows if row[1] == market)
            if not rows:
                return None
            retained = [row for row in _rows if row[1] != market]
            _rows.clear()
            _rows.extend(retained)
        finally:
            _lock.release()
        return _aggregate(rows)
    except Exception:
        return None


def emit_report(logger, report):
    """Use the existing session log; errors must not change execution results."""
    try:
        if report and report["stats"]:
            logger.info("[CC_V4_ORDER_HTTP_TIMING] %s", json.dumps(report, separators=(",", ":")))
    except Exception:
        pass


def _mark(market,outcome,start):
    try:
        end=monotonic_ns()
        if end>=start and _lock.acquire(blocking=False):
            try:
                _rows.append((next(_seq),market,outcome,end-start))
            finally:
                _lock.release()
    except Exception:
        pass

def invoke(market,call,*,environment):
    if environment != 'practice' or os.getenv('CC_V4_TRANSPORT_METRICS', '1') != '1' or market not in {'KR','US'}:
        return call()
    try:
        start=monotonic_ns()
    except Exception:
        return call()
    try:
        result=call()
    except Exception:
        _mark(market,'transport_error',start)
        raise
    _mark(market,'http_returned',start)
    return result
