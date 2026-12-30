"""One HMM possible-submit incident: read-only native broker candidate report.

No ACK was received. Even a unique exact-looking broker row is not original
order attribution and must not release the UNRESOLVED_ACK or authorize repair.
Only bounded original-day GET evidence is collected on the practice PC.
"""
from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path
from contextlib import redirect_stdout, redirect_stderr
import io
import json
import logging
import os
import re
import tarfile
from urllib.parse import urlsplit

from scripts.kr_nano_historical_preview_close import REQUIRED, KST, _regular_bytes

DAY=date(2026,12,15)
CODE="011200"
QTY=53
PRE_QTY=107
RESIDUAL=54
STAGE="KR_PAPER_SOFT_STOP_PARTIAL_1"
ACTION="SELL:SWING_STAGED_EXIT:"+STAGE
KEY=f"practice:pb1_pullback_close:{DAY}:{CODE}:EXIT:SELL:exit:close:1"
ARCHIVE=Path("/tmp/nullim-dual-agent-kr-logs-20261215-160017.tar.gz")
ARCHIVE_SHA="7d3fd9324e35a68088580328235d7f58c5af49b39fe2b15abccc4fa2f67f0d24"
MEMBER="./runtime/logs/kr/2026-12-15/am/am-20261214T235515-410-20982.log"
LOG_SHA="6741cbf82225c4df706b934d2bddee0313f49396c96601dafbf3646ec10fa3cc"
MAX_BYTES=120_000_000
PUBLIC_ERRORS=frozenset({
    "PRACTICE_CLOSE_NO_TRADE_CONTRACT_REQUIRED", "EFFECTIVE_KIS_PRACTICE_ENDPOINT_REQUIRED",
    "EXPECTED_POSTGRESQL_READONLY_ENGINE", "CLOSE_MAINTENANCE_WINDOW_REQUIRED", "PRACTICE_ONLY",
    "EXACT_HMM_ORDER_UNPROVEN", "EXACT_HMM_ATTEMPT_UNPROVEN", "EXACT_HMM_POSITION_UNPROVEN",
    "EXACT_HMM_ECONOMICS_UNPROVEN", "ORIGINAL_ARCHIVE_HASH_MISMATCH", "ORIGINAL_LOG_PARENT_SCOPE_UNPROVEN",
    "ORIGINAL_HMM_LOG_UNPROVEN", "ORIGINAL_HMM_SUBMIT_TRACE_UNPROVEN", "ORIGINAL_HMM_BOOK_INCOMPLETE",
    "ORIGINAL_HMM_BOOK_INVALID", "ORIGINAL_SOURCE_NOT_BOUNDED_REGULAR_FILE", "ORIGINAL_SOURCE_CHANGED",
})


def _digest(value):
    return sha256(json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()).hexdigest()


def _object(value):
    out=json.loads(value) if isinstance(value,str) else value
    if not isinstance(out,dict):raise ValueError("EXACT_HMM_ORDER_UNPROVEN")
    return out


def _time(value):
    dt=datetime.fromisoformat(str(value))
    if dt.tzinfo is None or dt.utcoffset() is None:raise ValueError("EXACT_HMM_ORDER_UNPROVEN")
    return dt.astimezone(KST)


def _quantity(value):
    n=Decimal(str(value))
    if not n.is_finite() or n<0 or n!=n.to_integral_value():raise ValueError("ORIGINAL_HMM_BOOK_INVALID")
    return int(n)


def _read_source(root, mail_archive=ARCHIVE):
    if mail_archive.exists() or mail_archive.is_symlink():
        raw=_regular_bytes(mail_archive,MAX_BYTES)
        if sha256(raw).hexdigest()!=ARCHIVE_SHA:raise ValueError("ORIGINAL_ARCHIVE_HASH_MISMATCH")
        with tarfile.open(fileobj=io.BytesIO(raw),mode="r:gz") as archive:
            members=[m for m in archive.getmembers() if m.name==MEMBER]
            if len(members)!=1 or not members[0].isfile() or not 0<members[0].size<=MAX_BYTES:
                raise ValueError("ORIGINAL_HMM_LOG_UNPROVEN")
            with archive.extractfile(members[0]) as f:raw=f.read(MAX_BYTES+1)
            if len(raw)!=members[0].size:raise ValueError("ORIGINAL_HMM_LOG_UNPROVEN")
    else:
        root=Path(root).resolve(strict=True)
        path=root/MEMBER.removeprefix("./")
        if path.parent.resolve(strict=True)!=path.parent:raise ValueError("ORIGINAL_LOG_PARENT_SCOPE_UNPROVEN")
        raw=_regular_bytes(path,MAX_BYTES)
    return raw


def _source_proof(raw,old):
    if len(raw)>MAX_BYTES or sha256(raw).hexdigest()!=LOG_SHA:raise ValueError("ORIGINAL_HMM_LOG_UNPROVEN")
    lines=raw.decode("utf-8").splitlines()
    starts=[i for i,l in enumerate(lines) if "[SELL_SUBMIT_START]" in l and f"code={CODE} " in l
            and f"order_id={old['order_id']} " in l and f"client_key={KEY} " in l]
    if len(starts)!=1:raise ValueError("ORIGINAL_HMM_SUBMIT_TRACE_UNPROVEN")
    start=starts[0]
    flags=(
        lambda l:"[ORDER_SENT]" in l and f"code={CODE} side=SELL qty={QTY} " in l and "ord_dvsn=01" in l,
        lambda l:"[NO_BLIND_RETRY]" in l and "effective_attempts=1 " in l,
        lambda l:"[NATIVE_HTTP_START]" in l and f"side=SELL code={CODE} " in l,
        lambda l:"[KR_KIS_HTTP][ATTEMPT]" in l and "method=POST endpoint=order-cash " in l,
        lambda l:"[KR_KIS_HTTP][NETWORK_ERROR]" in l and "endpoint=order-cash " in l,
        lambda l:"[ORDER_SUBMIT_UNRESOLVED]" in l and f"code={CODE} side=SELL " in l and "action=NO_RESUBMIT" in l and "Read timed out" in l,
        lambda l:"[SELL_SUBMIT_RETURN]" in l and f"code={CODE} " in l and f"order_id={old['order_id']} " in l and "ack_observed=0 " in l,
        lambda l:"[PB1][EXIT][UNRESOLVED_ACK]" in l and f"key={KEY} " in l and "KEEP_TP_PENDING_BLOCK_RESUBMIT" in l,
    )
    window=lines[start+1:start+100]
    found=[[i for i,l in enumerate(window) if f(l)] for f in flags]
    if any(len(x)!=1 for x in found):raise ValueError("ORIGINAL_HMM_SUBMIT_TRACE_UNPROVEN")
    ix=[x[0] for x in found]
    if ix!=sorted(set(ix)):raise ValueError("ORIGINAL_HMM_SUBMIT_TRACE_UNPROVEN")
    rid=re.search(r"\brid=([^\s]+)",window[ix[3]])
    if rid is None or f"rid={rid[1]} " not in window[ix[4]]:
        raise ValueError("ORIGINAL_HMM_SUBMIT_TRACE_UNPROVEN")
    return _digest([lines[start],*[window[i] for i in ix]])


def _context(engine,kis):
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.account_state import get_account_key
    from trader.db.trading_epoch import active_trading_epoch_id
    s=schema_for_engine(engine);o=s.orders;f=s.fills;p=s.positions
    a=s.execution_claims;t=s.execution_attempts
    account=get_account_key(env="practice",kis=kis)
    scope_hash=sha256(account.encode()).hexdigest()
    with engine.connect() as conn:
        epoch=active_trading_epoch_id(conn,env="practice",account_id=account,required=True)
        rows=conn.execute(sa.select(o).where(o.c.env=="practice",o.c.strategy=="pb1_pullback_close",
            o.c.code==CODE,o.c.side=="SELL",o.c.client_order_key==KEY)).mappings().all()
        if len(rows)!=1:raise ValueError("EXACT_HMM_ORDER_UNPROVEN")
        old=dict(rows[0]);req=_object(old["request_json"]);res=_object(old["response_json"])
        if (old["status"]!="UNRESOLVED_ACK" or old["qty"]!=QTY or old["stage"]!=STAGE or old["ord_type"]!="MARKET"
                or not epoch or old["trading_epoch_id"]!=epoch or not old["portfolio_epoch_id"] or not old["position_cycle_id"]
                or any(old.get(k) for k in ("acked_at","kis_odno","broker_order_id"))
                or res.get("broker_submit") is not True or res.get("reconcile_required") is not True
                or res.get("msg_cd")!="BROKER_SUBMIT_OUTCOME_UNKNOWN" or "Read timed out" not in str(res.get("msg1"))
                or req.get("strategy_owner")!="PB1" or req.get("semantic_action")!=ACTION
                or req.get("position_lifecycle_id")!=old["position_cycle_id"]
                or tuple(_quantity(req.get(k)) for k in ("pre_order_holding_qty","pre_order_orderable_qty",
                    "requested_qty","submitted_qty"))!=(PRE_QTY,PRE_QTY,QTY,QTY)):
            raise ValueError("EXACT_HMM_ORDER_UNPROVEN")
        intent=_time(req["order_intent_ts"]);created=_time(old["created_at"]);marked=_time(old["submitted_at"])
        # Actual b08c7594 wrote submitted_at AFTER the timeout, not when HTTP
        # began. Treat intent → marker as a conservative window, never the
        # precise native send clock.
        if not (intent.date()==created.date()==marked.date()==DAY and intent<=created<=marked
                and 0<(marked-intent).total_seconds()<=60):
            raise ValueError("EXACT_HMM_ORDER_UNPROVEN")
        pairs=conn.execute(sa.select(a,t).select_from(t.join(a,t.c.action_key==a.c.action_key))
            .where(t.c.client_order_key==KEY)).mappings().all()
        if len(pairs)!=1:raise ValueError("EXACT_HMM_ATTEMPT_UNPROVEN")
        row=pairs[0]
        if (row[a.c.env]!="practice" or row[a.c.market]!="KR" or row[a.c.account_id]!=scope_hash
                or row[a.c.trading_epoch_id]!=epoch or row[a.c.strategy_owner]!="PB1"
                or row[a.c.lifecycle_id]!=old["position_cycle_id"] or row[a.c.action]!=ACTION
                or row[a.c.target_qty]!=QTY or str(row[a.c.trade_date])!=DAY.isoformat()
                or row[a.c.action_state]!="UNCERTAIN" or row[a.c.active_attempt_id]!=row[t.c.attempt_id]
                or row[a.c.claim_conflicts]!=0 or row[a.c.cumulative_filled_qty] not in (None,0)
                or row[a.c.remaining_target_qty] not in (None,QTY)
                or row[t.c.attempt_state]!="UNRESOLVED" or row[t.c.authoritative] is not False
                or row[t.c.requested_qty]!=QTY or row[t.c.cumulative_filled_qty] not in (None,0)):
            raise ValueError("EXACT_HMM_ATTEMPT_UNPROVEN")
        positions=conn.execute(sa.select(p).where(p.c.env=="practice",p.c.strategy=="pb1_pullback_close",
            p.c.code==CODE,p.c.status=="OPEN")).mappings().all()
        if (len(positions)!=1 or positions[0]["qty"]!=RESIDUAL or any(positions[0][k]!=old[k] for k in
                    ("position_cycle_id","portfolio_epoch_id","trading_epoch_id"))):
            raise ValueError("EXACT_HMM_POSITION_UNPROVEN")
        fills=conn.execute(sa.select(f).where(f.c.env=="practice",f.c.code==CODE,
            f.c.position_cycle_id==old["position_cycle_id"])).mappings().all()
        if (len(fills)!=1 or fills[0]["side"]!="BUY" or fills[0]["qty"]!=PRE_QTY
                or not fills[0]["kis_odno"] or not fills[0]["order_id"]
                or fills[0]["order_id"]==old["order_id"]
                or any(fills[0][k]!=old[k] for k in ("portfolio_epoch_id","trading_epoch_id")) or
                _object(fills[0]["fill_meta_json"]).get("evidence_kind")!="KIS_ORDER_CUMULATIVE_EXECUTION"):
            raise ValueError("EXACT_HMM_ECONOMICS_UNPROVEN")
    return old,intent,marked,scope_hash


def _result(state,**fields):
    return dict(state=state,code=CODE,original_date=DAY.isoformat(),requested_qty=QTY,
        original_ack_observed=False,identity_link_proven=False,recovery_authorized=False,
        resend_authorized=False,database_modified=False,actual_order_sent=False,**fields)


def _book_candidate(payload,old,intent,marked,scope_hash,source_digest):
    # All rows were obtained through the existing exact paginated reader
    # with the worker's mandatory ALL exchange and no-fail-open environment.
    if (not isinstance(payload,dict) or payload.get("_sep29_complete") is not True
            or str(payload.get("rt_cd"))!="0" or type(payload.get("_sep29_pages")) is not int
            or not 1<=payload["_sep29_pages"]<=20 or not isinstance(payload.get("output1"),list)
            or any(payload.get(k) for k in ("_stub","_diag_stub","synthetic","_kis_disabled","_ccld_status"))):
        raise ValueError("ORIGINAL_HMM_BOOK_INCOMPLETE")
    rows=payload["output1"];sells=[];related=[]
    for row in rows:
        if not isinstance(row,dict) or any(row.get(k) for k in ("_stub","_diag_stub","synthetic","_kis_disabled")):
            raise ValueError("ORIGINAL_HMM_BOOK_INVALID")
        symbol=str(row.get("pdno") or "").removeprefix("A")
        if not re.fullmatch(r"[0-9]{6}",symbol):raise ValueError("ORIGINAL_HMM_BOOK_INVALID")
        if symbol!=CODE:continue
        if row.get("ord_dt")!=DAY.strftime("%Y%m%d") or row.get("sll_buy_dvsn_cd") not in ("01","02"):
            raise ValueError("ORIGINAL_HMM_BOOK_INVALID")
        if row.get("sll_buy_dvsn_cd")=="01":sells.append(row)
        for k in ("orgn_odno","orgn_ord_no","original_order_no","rvse_cncl_dvsn_cd"):
            if str(row.get(k) or "").strip().strip("0"):related.append(row)
    summary=dict(pages=payload["_sep29_pages"],same_symbol_sell_count=len(sells),scope="ORIGINAL_DAY_ALL_VENUES")
    if related:return _result("CORRECTION_CHAIN_UNPROVEN",**summary)
    if not sells:return _result("NO_NATIVE_SELL_ROW_IDENTITY_UNKNOWN",**summary)
    if len(sells)!=1:return _result("MULTIPLE_NATIVE_SELL_ROWS_AMBIGUOUS",**summary)
    row=sells[0]
    native_no=str(row.get("odno") or "").strip()
    if not re.fullmatch(r"[0-9]{10}",native_no) or int(native_no)<=0:
        raise ValueError("ORIGINAL_HMM_BOOK_INVALID")
    native_time=datetime.strptime(DAY.strftime("%Y%m%d")+str(row.get("ord_tmd")),"%Y%m%d%H%M%S").replace(tzinfo=KST)
    if (row.get("ord_dvsn_cd")!="01" or _quantity(row.get("ord_qty"))!=QTY
            or not intent.replace(microsecond=0)<=native_time<=marked):
        return _result("NATIVE_SELL_SCOPE_TIME_TYPE_MISMATCH",**summary)
    qty=_quantity(row.get("tot_ccld_qty"));amount=_quantity(row.get("tot_ccld_amt"))
    remaining=_quantity(row.get("rmn_qty"));cancelled=_quantity(row.get("cncl_cfrm_qty"));rejected=_quantity(row.get("rjct_qty"))
    summary.update(native_order_time=native_time.isoformat(),native_filled_qty=qty,native_notional_krw=amount,
        native_remaining_qty=remaining,native_cancelled_qty=cancelled,native_rejected_qty=rejected)
    if qty!=QTY or amount<=0 or remaining!=0 or cancelled!=0 or rejected!=0 or row.get("cncl_yn")!="N":
        return _result("NATIVE_PARTIAL_OR_NONFULL_TERMINAL_UNPROVEN",**summary)
    # Digest is candidate evidence only, expressly not an approval digest.
    # Bind full paginated rows and exact native ID without displaying either.
    digest=_digest({"version":1,"scope":scope_hash,"epoch":old["trading_epoch_id"],
        "cycle":old["position_cycle_id"],"order_id":old["order_id"],"key":KEY,"day":DAY.isoformat(),
        "intent":intent.isoformat(),"timeout_marker":marked.isoformat(),"source":source_digest,
        "exchange_scope":"ALL","page_count":payload["_sep29_pages"],"book":rows,"candidate":row})
    return _result("UNLINKED_NATIVE_FULL_FILL_CANDIDATE_ONLY",candidate_evidence_sha256=digest,**summary)


def run_preview(*,engine,kis,root,now=None,source_reader=_read_source):
    from trader.kr.runtime_integrity_20260929 import _daily_ccld_all_pages_for_date
    stamp=now or datetime.now(KST)
    if (stamp.tzinfo is None or stamp.utcoffset() is None or stamp.astimezone(KST).date()<=DAY
            or stamp.astimezone(KST).time()<time(15,15)):
        raise ValueError("CLOSE_MAINTENANCE_WINDOW_REQUIRED")
    if str(getattr(kis,"env","")).lower()!="practice":raise ValueError("PRACTICE_ONLY")
    old,intent,marked,scope_hash=_context(engine,kis)
    source=_source_proof(source_reader(root),old)
    try:
        payload=_daily_ccld_all_pages_for_date(kis,DAY)
    except RuntimeError as exc:
        if str(exc) in ("KR_DAILY_CCLD_NOT_AUTHORITATIVE","KR_DAILY_CCLD_ROWS_INVALID",
                "KR_DAILY_CCLD_PAGINATION_UNKNOWN","KR_DAILY_CCLD_CURSOR_MISSING",
                "KR_DAILY_CCLD_PAGINATION_STALLED","KR_DAILY_CCLD_PAGINATION_INCOMPLETE"):
            raise ValueError("ORIGINAL_HMM_BOOK_INCOMPLETE") from exc
        raise
    return _book_candidate(payload,old,intent,marked,scope_hash,source)


def _worker():
    engine=None;result=None;rc=0
    try:
        if any(os.getenv(k)!=v for k,v in REQUIRED.items()):
            raise ValueError("PRACTICE_CLOSE_NO_TRADE_CONTRACT_REQUIRED")
        from settings import API_BASE_URL,KIS_ENV
        url=urlsplit(str(API_BASE_URL))
        if KIS_ENV!="practice" or url.scheme!="https" or url.hostname!="openapivts.koreainvestment.com":
            raise ValueError("EFFECTIVE_KIS_PRACTICE_ENDPOINT_REQUIRED")
        from trader.db.engine import get_engine
        from trader.kis_wrapper import KisAPI
        engine=get_engine()
        if engine.dialect.name!="postgresql":raise ValueError("EXPECTED_POSTGRESQL_READONLY_ENGINE")
        result=run_preview(engine=engine.execution_options(postgresql_readonly=True),
            kis=KisAPI(kis_env="practice"),root=Path.cwd())
    except Exception as exc:
        reason=str(exc) if isinstance(exc,ValueError) and str(exc) in PUBLIC_ERRORS else "SOURCE_UNAVAILABLE"
        result=_result("BLOCKED_NO_UNPROVEN_RELEASE",reason=reason);rc=2
    finally:
        if engine is not None:
            try:engine.dispose()
            except Exception:
                result=_result("BLOCKED_NO_UNPROVEN_RELEASE",reason="SOURCE_UNAVAILABLE");rc=2
    return result,rc


def main():
    previous=logging.root.manager.disable
    try:
        logging.disable(logging.CRITICAL)
        with open(os.devnull,"w",encoding="utf-8") as sink,redirect_stdout(sink),redirect_stderr(sink):
            result,rc=_worker()
    finally:logging.disable(previous)
    print("[KR_HMM_HISTORICAL_PREVIEW] "+json.dumps(result,ensure_ascii=True,sort_keys=True),flush=True)
    return rc


if __name__=="__main__":raise SystemExit(main())
