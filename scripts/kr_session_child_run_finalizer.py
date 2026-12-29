"""KR practice AM/PM exact wrapper-return run-ledger cleanup.

No order/fill/claim/balance access. Requires a verified lock and exact
returned-child identity; legacy unlabeled rows are left to stale guard review.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone, timedelta
import json
import sqlalchemy as sa
from trader.kr.session_child_identity import (
    WrapperOwner, returned_marker, verified_wrapper_owner, write_marker,
)

def _datetime_ns(ns):
    return datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(microseconds=ns//1000)

def close_returned_child_runs(engine, *, owner, start_ns, end_ns, child_rc, marker):
    if (not isinstance(owner,WrapperOwner) or owner.session not in {"am","afternoon"}
            or type(child_rc) is not int or not 0<=child_rc<=255
            or type(start_ns) is not int or type(end_ns) is not int
            or not 0<start_ns<=end_ns or end_ns-start_ns>20_000_000_000_000):
        raise ValueError("KR_CHILD_RETURN_WINDOW_INVALID")
    # Marker is reverified by the wrapper entry point; this pure isolated
    # projection also rejects foreign/unproven marker identities.
    if (not isinstance(marker,dict) or marker.get("owner_sha")!=owner.digest or marker.get("session")!=owner.session
            or marker.get("trade_date")!=owner.day or marker.get("wrapper_pid")!=owner.pid
            or type(marker.get("start_realtime_ns")) is not int
            or not start_ns<=marker["start_realtime_ns"]<=end_ns
            or marker.get("state") not in {"STARTED","RETURNED"}):
        raise RuntimeError("KR_CHILD_RETURN_SCOPE_UNVERIFIED")
    from trader.db.schema import schema_for_engine
    table=schema_for_engine(engine).runs
    guard="pb1_am_session_guard" if owner.session=="am" else "pb1_pm_session_guard"
    status="SESSION_CHILD_EXIT_UNVERIFIED" if child_rc else "SESSION_CHILD_RETURNED_OPEN_RUN"
    reason=f"WRAPPER_CHILD_RC_{child_rc}_RUN_NOT_TERMINAL"
    rows=[]
    with engine.begin() as conn:
        query=sa.select(table.c.run_id,table.c.strategy,table.c.status).where(
            table.c.env=="practice",table.c.strategy.in_((guard,"pb1_pullback_close")),
            table.c.started_at>=_datetime_ns(start_ns),table.c.started_at<=_datetime_ns(end_ns),
            table.c.finished_at.is_(None),table.c.status.in_(("STARTED","SESSION_GUARD_STARTED","SESSION_GUARD_RUNNING")),
            *(table.c.config_json[key].as_string()==value for key,value in owner.fields().items()),
        ).limit(1001)
        if engine.dialect.name=="postgresql":
            query=query.with_for_update()
        pending=conn.execute(query).mappings().all()
        if len(pending)>1000:
            raise RuntimeError("KR_CHILD_RETURN_CANDIDATE_BOUND_EXCEEDED")
        for candidate in pending:
            result=conn.execute(sa.update(table).where(
                table.c.run_id==candidate["run_id"],table.c.finished_at.is_(None),
                table.c.status==candidate["status"],
                *(table.c.config_json[key].as_string()==value for key,value in owner.fields().items()),
            ).values(status=status,aborted_reason=reason,finished_at=sa.func.now(),
                     heartbeat_at=sa.func.now(),updated_at=sa.func.now()))
            if result.rowcount==1:
                rows.append({"run_id":str(candidate["run_id"]),"strategy":candidate["strategy"],
                             "previous_status":candidate["status"],"new_status":status})
    return {"status":"RUN_LEDGER_TERMINALIZED_AFTER_CHILD_RETURN","session":owner.session,
            "child_rc":child_rc,"updated_count":len(rows),"updated_runs":rows,
            "execution_truth":"UNVERIFIED","broker_orders_touched":0}

def main(argv=None):
    parser=argparse.ArgumentParser(description="KR returned session child exact liveness finalizer")
    parser.add_argument("--env",choices=["practice"],required=True)
    parser.add_argument("--session",choices=["am","afternoon"],required=True)
    parser.add_argument("--start-ns",type=int,required=True)
    parser.add_argument("--end-ns",type=int,required=True)
    parser.add_argument("--child-rc",type=int,required=True)
    args=parser.parse_args(argv)
    owner=verified_wrapper_owner(args.env,args.session,direct_parent=True)
    if owner is None:
        raise RuntimeError("KR_CHILD_RETURN_EXCLUSIVE_WRAPPER_LOCK_UNVERIFIED")
    marker=returned_marker(owner,start_ns=args.start_ns,end_ns=args.end_ns,child_rc=args.child_rc)
    from trader.db.engine import get_engine
    report=close_returned_child_runs(get_engine(),owner=owner,start_ns=args.start_ns,end_ns=args.end_ns,
                                     child_rc=args.child_rc,marker=marker)
    write_marker(owner.session,dict(marker,state="RETURNED",child_rc=args.child_rc,end_realtime_ns=args.end_ns))
    print(json.dumps(report,ensure_ascii=False,sort_keys=True))
    return 0

if __name__=="__main__":
    raise SystemExit(main())
