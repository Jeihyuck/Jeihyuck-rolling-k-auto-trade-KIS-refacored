"""No broker/operating DB: exact backlog SQL against local SQLite."""
import ast
import sqlite3
import logging
import time
from uuid import UUID
from datetime import datetime, timezone, timedelta
from pathlib import Path
from contextlib import closing

SOURCE=Path(__file__).resolve().parents[2]/"trader/kr/fill_evidence_inbox.py"


def helpers():
    tree=ast.parse(SOURCE.read_text())
    names={"pending_backlog_summary","_log_pending_backlog","_backlog_error_reason"}
    nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
    ns={"datetime":datetime,"timezone":timezone,"sqlite3":sqlite3,"logging":logging,"time":time}
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(SOURCE),"exec"),ns)
    return ns


def setup():
    db=sqlite3.connect(":memory:")
    db.execute("CREATE TABLE evidence(digest TEXT PRIMARY KEY, scope TEXT, identity TEXT, raw TEXT, received TEXT, committed TEXT, state TEXT)")
    db.execute("CREATE TABLE replay_retry(digest TEXT PRIMARY KEY, next_attempt TEXT)")
    return db


def test_exact_pending_backlog_scope_age_retry_and_integrity_counts():
    h=helpers();now=datetime(2026,12,28,6,0,tzinfo=timezone.utc)
    with closing(setup()) as db:
        for d,scope,age,state in (("a","current",20,"PENDING"),("b","current",5,"PENDING"),
                ("c","current",1,"PENDING"),("d","other",100,"PENDING"),("e","current",200,"COMMITTED")):
            db.execute("INSERT INTO evidence VALUES(?,?,?,?,?,?,?)",
                (d,scope,"private-identity","private-raw",(now-timedelta(seconds=age)).isoformat(),None,state))
        db.execute("INSERT INTO replay_retry VALUES(?,?)",("b",(now+timedelta(seconds=10)).isoformat()))
        db.execute("INSERT INTO replay_retry VALUES(?,?)",("c","bad-clock"))
        before=db.execute("SELECT * FROM evidence ORDER BY digest").fetchall()
        got=h["pending_backlog_summary"](db,"current",now)
        assert got=={"pending":3,"retry_wait":1,"retry_clock_invalid":1,"other_scope_pending":1,
                     "oldest_age_sec":20.0}
        assert db.execute("SELECT * FROM evidence ORDER BY digest").fetchall()==before


def test_missing_and_future_or_malformed_receive_timestamp_remain_unverified():
    h=helpers();now=datetime(2026,12,28,6,0,tzinfo=timezone.utc)
    with closing(setup()) as db:
        empty=h["pending_backlog_summary"](db,"current",now)
        assert empty=={"pending":0,"retry_wait":0,"retry_clock_invalid":0,"other_scope_pending":0,"oldest_age_sec":None}
        db.execute("INSERT INTO evidence VALUES(?,?,?,?,?,?,?)",("a","current","id","raw","invalid",None,"PENDING"))
        assert h["pending_backlog_summary"](db,"current",now)["oldest_age_sec"] is None
        db.execute("UPDATE evidence SET received=?",((now+timedelta(seconds=3)).isoformat(),))
        assert h["pending_backlog_summary"](db,"current",now)["oldest_age_sec"] is None


def test_failure_reason_whitelist_never_exposes_arbitrary_exception_message():
    h=helpers();reason=h["_backlog_error_reason"]
    assert reason(RuntimeError("KR_INBOX_EVIDENCE_INTEGRITY"))=="KR_INBOX_EVIDENCE_INTEGRITY"
    assert reason(RuntimeError("private-account-example 123"))=="UNCLASSIFIED"
    assert reason(ValueError("private-secret"))=="UNCLASSIFIED"


def test_drain_uses_finally_readonly_diagnostic_and_retains_rethrow():
    tree=ast.parse(SOURCE.read_text())
    drain=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="drain")
    calls={ast.unparse(n.func) for n in ast.walk(drain) if isinstance(n,ast.Call)}
    assert "_log_pending_backlog" in calls
    assert "pending" in calls and "defer_replay" in calls and "mark_committed" in calls
    # A diagnostic must not remove canonical integrity exceptions.
    assert any(isinstance(n,ast.Raise) and n.exc is None for n in ast.walk(drain))

def test_exact_drain_error_logs_scope_backlog_without_consume_or_suppressing_error():
    import sys
    from types import ModuleType,SimpleNamespace
    from unittest.mock import patch
    import unittest
    h=helpers();tree=ast.parse(SOURCE.read_text())
    drain=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="drain")
    stub=ModuleType("trader.reconcile_kis");stub.reconcile_today=lambda **kw:None
    rid="84a9c5f3-90fc-4484-9c7a-3a3e1a8b4d8a"
    for failure in (RuntimeError("KR_INBOX_EVIDENCE_INTEGRITY"),TimeoutError("do not report raw"),
                    KeyboardInterrupt()):
        db=setup();now=datetime.now(timezone.utc)
        db.execute("INSERT INTO evidence VALUES(?,?,?,?,?,?,?)",
            ("a","current","private-identity","private-raw",now.isoformat(),None,"PENDING"))
        def fail(*args,**kwargs):
            raise failure
        h.update({"inbox_path":lambda *a:SimpleNamespace(is_file=lambda:True),
            "scope_key":lambda *a:"current","connect":lambda *a:db,"closing":closing,
            "UUID":UUID,"pending":fail})
        exec(compile(ast.Module(body=[drain],type_ignores=[]),str(SOURCE),"exec"),h)
        with patch.dict(sys.modules,{"trader.reconcile_kis":stub}):
            if isinstance(failure,KeyboardInterrupt):
                with unittest.TestCase().assertRaises(KeyboardInterrupt):
                    h["drain"](engine=None,kis=None,ctx=SimpleNamespace(run_id=rid),scope=None,day=None)
            else:
                with unittest.TestCase().assertLogs(level="INFO") as cap:
                    with unittest.TestCase().assertRaises(type(failure)):
                        h["drain"](engine=None,kis=None,ctx=SimpleNamespace(run_id=rid),scope=None,day=None)
                log=" ".join(cap.output)
                if isinstance(failure,TimeoutError):
                    assert "state=UNVERIFIED reason=TIMEOUT" in log
                    assert "pending=1" not in log
                else:
                    assert "pending=1" in log and "reason=KR_INBOX_EVIDENCE_INTEGRITY" in log
                    assert rid in log
                assert "private-raw" not in log and "private-identity" not in log
