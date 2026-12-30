"""One-case read-only post-close preview using the existing exact repair.

The operating PC owns original KIS GET access. This worker cannot apply a
repair: it has no approval argument and never passes a digest to the repair.
Its only public output is a narrowly scoped status and the approval digest.
"""
from __future__ import annotations

from contextlib import contextmanager, redirect_stdout, redirect_stderr
from datetime import date, datetime, time
from hashlib import sha256
import io
import json
import logging
import os
from pathlib import Path
import re
import stat
import tarfile
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

DAY = date(2026,12,8)
CODE = "121600"
QTY = 9
KEY = f"practice:pb1_pullback_close:{DAY}:{CODE}:EXIT:SELL:exit:close:1"
MEMBER = "./runtime/logs/kr/2026-12-08/am/am-20261207T235516-435-25865.log"
ARCHIVE = Path("/tmp/nullim-dual-agent-kr-logs-20261208-160016.tar.gz")
ARCHIVE_SHA = "84724e155a1c01babf4ffbc4ac911f8379f9513b113c1ed05cd47d8b14aee2c3"
SKIP_SHA = "cb261bf4253aa42e8f8370848edc4f1e799f88513c4441240a0ceb944eb31517"
KST = ZoneInfo("Asia/Seoul")
REQUIRED = {"KIS_ENV":"practice","STRATEGY_ENV":"practice","PB1_SESSION":"close",
            "WSL_RUN_SESSION":"close","WSL_RUN_MARKET":"KR","NO_TRADE":"1",
            "DISABLE_REAL_TRADING":"1","DRY_RUN":"1","DISABLE_LIVE_TRADING":"1",
            "LIVE_TRADING_ENABLED":"0","KR_LIVE_TRADING_ENABLED":"0","KR_ORDER_ARMED":"0","ALLOW_REAL_ORDER":"0",
            "KIS_CCLD_EXCG_ID_DVSN_CD":"ALL","KIS_CCLD_FAIL_OPEN":"0"}


def _regular_bytes(path, maximum):
    # Never follow a symbolic link or scan arbitrary files. Detect a source
    # changing while copied; no new operational source is created.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd,"rb") as stream:
        before=os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or not 0<before.st_size<=maximum:
            raise ValueError("ORIGINAL_SOURCE_NOT_BOUNDED_REGULAR_FILE")
        body=stream.read(maximum+1)
        after=os.fstat(stream.fileno())
    if (len(body)!=before.st_size or len(body)>maximum or
        (before.st_size,before.st_mtime_ns,before.st_ctime_ns)!=(after.st_size,after.st_mtime_ns,after.st_ctime_ns)):
        raise ValueError("ORIGINAL_SOURCE_CHANGED")
    return body


# Public report codes are explicit literals from this wrapper and the exact
# historical repair implementation. A syntactically valid uppercase string
# may still be a private broker token/account/order identifier.
PUBLIC_ERROR_CODES = frozenset({
    "ACTIVE_EPOCH_CHANGED",
    "ACTIVE_EPOCH_UNPROVEN",
    "APPROVED_PREVIEW_CHANGED",
    "CLOSE_MAINTENANCE_WINDOW_REQUIRED",
    "DURABLE_PROOF_READBACK_FAILED",
    "EFFECTIVE_KIS_PRACTICE_ENDPOINT_REQUIRED",
    "EXACT_CASE_NOT_UNIQUE",
    "EXACT_CASE_STATUS_UNPROVEN",
    "EXACT_REPAIR_ROW_CHANGED",
    "EXPECTED_POSTGRESQL_READONLY_ENGINE",
    "HISTORICAL_DAY_REQUIRED",
    "LOCAL_EVIDENCE_CHANGED",
    "LOCAL_RETRY_IDENTITY_OR_ACK_UNPROVEN",
    "LOCAL_ROW_NOT_UNIQUE",
    "NEW_CYCLE_BUY_NATIVE_ECONOMICS_UNPROVEN",
    "NEW_CYCLE_BUY_UNPROVEN",
    "NEW_CYCLE_UNPROVEN",
    "OLD_CYCLE_NOT_EXACTLY_SETTLED",
    "OLD_EXPIRED_SCOPE_UNPROVEN",
    "ORIGINAL_ARCHIVE_HASH_MISMATCH",
    "ORIGINAL_ARCHIVE_MEMBER_INCOMPLETE",
    "ORIGINAL_ARCHIVE_MEMBER_SCOPE",
    "ORIGINAL_ARCHIVE_MEMBER_UNPROVEN",
    "ORIGINAL_ARCHIVE_MEMBER_UNREADABLE",
    "ORIGINAL_BASELINE_UNPROVEN",
    "ORIGINAL_BROKER_SUBMIT_CONTRADICTION",
    "ORIGINAL_EXECUTION_CLAIM_CONTRADICTION",
    "ORIGINAL_KIS_ADDITIONAL_OR_MISSING_SELL",
    "ORIGINAL_KIS_BOOK_DATE_MISMATCH",
    "ORIGINAL_KIS_BOOK_INCOMPLETE",
    "ORIGINAL_KIS_BOOK_ROW_INVALID",
    "ORIGINAL_KIS_BOOK_SIDE_UNVERIFIED",
    "ORIGINAL_KIS_BOOK_SYMBOL_UNVERIFIED",
    "ORIGINAL_KIS_RETRY_NOTIONAL_MISMATCH",
    "ORIGINAL_KIS_RETRY_NOT_EXACT_TERMINAL",
    "ORIGINAL_LOCAL_FILL_CONTRADICTION",
    "ORIGINAL_LOG_PARENT_SCOPE_UNPROVEN",
    "ORIGINAL_NO_SEND_CANDIDATE_UNPROVEN",
    "ORIGINAL_NO_SEND_COMPLETION_MISSING",
    "ORIGINAL_POSITIVE_SKIP_HASH_MISMATCH",
    "ORIGINAL_PRETRADE_SEQUENCE_ORDER",
    "ORIGINAL_PRETRADE_SEQUENCE_UNPROVEN",
    "ORIGINAL_RETRY_IDENTITY_UNPROVEN",
    "ORIGINAL_RETRY_KEY_INVALID",
    "ORIGINAL_RETRY_ORDER_ID_MISSING",
    "ORIGINAL_RETRY_SUBMIT_UNPROVEN",
    "ORIGINAL_SOURCE_CHANGED",
    "ORIGINAL_SOURCE_NOT_BOUNDED_REGULAR_FILE",
    "POST_CLOSE_ONLY",
    "PRACTICE_CLOSE_NO_TRADE_CONTRACT_REQUIRED",
    "PRACTICE_ONLY",
    "PREVIEW_RESULT_UNPROVEN",
    "RETRY_ECONOMICS_UNPROVEN",
    "RETRY_FILL_NOT_EXACT_NATIVE",
    "RETRY_FILL_NOT_UNIQUE",
    "REVIEWED_PROOF_CHANGED",
    "REVIEWED_PROOF_DISAPPEARED",
})


@contextmanager
def _private_source_archive(root, old, mail_archive=ARCHIVE):
    from trader.kr.historical_pretrade_sell_repair import (MAX_LOG_BYTES, read_am_archive, archive_pretrade_proof)
    # Prefer the already-received, reproducible mail archive. The home PC
    # may no longer retain /tmp across reboot; fall back to its exact same-day
    # local log, never to a fabricated log or to an arbitrary date/symbol.
    with TemporaryDirectory(prefix="kr-nano-preview-") as work:
        candidate=Path(work)/"original.tar.gz"
        if mail_archive.exists() or mail_archive.is_symlink():
            body=_regular_bytes(mail_archive,MAX_LOG_BYTES)
            if sha256(body).hexdigest()!=ARCHIVE_SHA:
                raise ValueError("ORIGINAL_ARCHIVE_HASH_MISMATCH")
            candidate.write_bytes(body)
        else:
            root=Path(root).resolve(strict=True)
            path=root/MEMBER.removeprefix("./")
            if path.parent.resolve(strict=True)!=path.parent:
                raise ValueError("ORIGINAL_LOG_PARENT_SCOPE_UNPROVEN")
            raw=_regular_bytes(path,MAX_LOG_BYTES)
            with tarfile.open(candidate,"w:gz") as arc:
                obj=tarfile.TarInfo(MEMBER);obj.size=len(raw);obj.mode=0o600
                arc.addfile(obj,io.BytesIO(raw))
        text,_=read_am_archive(candidate,MEMBER,DAY)
        if archive_pretrade_proof(old,text)["positive_skip_sha256"]!=SKIP_SHA:
            raise ValueError("ORIGINAL_POSITIVE_SKIP_HASH_MISMATCH")
        yield candidate


def _result(state, **fields):
    return {"state":state,"code":CODE,"original_date":DAY.isoformat(),"qty":QTY,
            "database_modified":False,"actual_order_sent":False,**fields}


def run_preview(*, engine, kis, root, now=None, source_provider=_private_source_archive):
    """Preview only. Injected source provider is for isolated tests, not CLI."""
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.kr.historical_pretrade_sell_repair import (durable_no_send_proof_matches,
        recover_historical_pretrade_sell)
    stamp=now or datetime.now(KST)
    if (stamp.tzinfo is None or stamp.utcoffset() is None or
        stamp.astimezone(KST).date()<=DAY or stamp.astimezone(KST).time()<time(15,15)):
        # The scheduled CLOSE child can finish before 15:30. Preview is
        # read-only; the existing core's *apply* remains POST_CLOSE_ONLY.
        raise ValueError("CLOSE_MAINTENANCE_WINDOW_REQUIRED")
    if str(getattr(kis,"env","")).lower()!="practice":raise ValueError("PRACTICE_ONLY")
    schema=schema_for_engine(engine);o=schema.orders
    with engine.connect() as conn:
        matching=conn.execute(sa.select(o).where(o.c.env=="practice",o.c.strategy=="pb1_pullback_close",
            o.c.client_order_key==KEY,o.c.code==CODE,o.c.side=="SELL",o.c.stage=="FULL_EXIT",o.c.qty==QTY)).mappings().all()
    if len(matching)!=1:raise ValueError("EXACT_CASE_NOT_UNIQUE")
    old=dict(matching[0])
    if durable_no_send_proof_matches(old):
        # Existing precise local marker only; not a new runtime acceptance.
        return _result("EXACT_REPAIR_MARKER_PRESENT_NO_NEW_ACTION")
    if old.get("status")!="EXPIRED":raise ValueError("EXACT_CASE_STATUS_UNPROVEN")
    with source_provider(root,old) as path:
        # No approved_preview_sha256, ever. The exact core independently
        # validates active account/cycle, original local chain and all-day
        # KIS CCLD GET pages and returns approval evidence only.
        result=recover_historical_pretrade_sell(engine=engine,kis=kis,order_id=str(old["order_id"]),
            archive_path=path,member=MEMBER,now=stamp)
    digest=result.get("preview_sha256")
    if (result.get("state") not in ("PREVIEW_READY_NO_DB_CHANGE","EXACT_HISTORICAL_NO_SEND_ALREADY_REPAIRED")
        or result.get("database_modified") is not False or result.get("actual_order_sent") is not False
        or result.get("code")!=CODE or result.get("qty")!=QTY or result.get("original_date")!=DAY.isoformat()
        or not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{64}",digest)):
        raise ValueError("PREVIEW_RESULT_UNPROVEN")
    return _result(result["state"],preview_sha256=digest)


def _run_worker():
    result=None;engine=None;rc=0
    try:
        if any(os.getenv(k)!=v for k,v in REQUIRED.items()):
            raise ValueError("PRACTICE_CLOSE_NO_TRADE_CONTRACT_REQUIRED")
        from settings import API_BASE_URL,KIS_ENV
        url=urlsplit(str(API_BASE_URL))
        if KIS_ENV!="practice" or url.scheme!="https" or url.hostname!="openapivts.koreainvestment.com":
            raise ValueError("EFFECTIVE_KIS_PRACTICE_ENDPOINT_REQUIRED")
        from trader.db.engine import get_engine
        from trader.kis_wrapper import KisAPI
        # Read-only transaction option applies to all SELECTs made by the
        # existing preview implementation. Never create or alter DB schema.
        engine=get_engine()
        if engine.dialect.name!="postgresql":raise ValueError("EXPECTED_POSTGRESQL_READONLY_ENGINE")
        read_engine=engine.execution_options(postgresql_readonly=True)
        result=run_preview(engine=read_engine,kis=KisAPI(kis_env="practice"),root=Path.cwd())
    except Exception as exc:
        # Do not echo broker response, account, original order ID or paths.
        reason=str(exc) if isinstance(exc,ValueError) and str(exc) in PUBLIC_ERROR_CODES else "SOURCE_UNAVAILABLE"
        result=_result("BLOCKED_NO_UNPROVEN_RELEASE",reason=reason);rc=2
    finally:
        if engine is not None:
            try:engine.dispose()
            except Exception:
                result=_result("BLOCKED_NO_UNPROVEN_RELEASE",reason="SOURCE_UNAVAILABLE");rc=2
    return result,rc


def main():
    # The existing KIS/HTTP library can log request URLs/account identifiers
    # on transport failure. This child is included in automatic log mail.
    # Suppress all dependency logging and prints before importing it, then
    # emit only the scoped whitelisted result. Never mail a raw exception.
    previous=logging.root.manager.disable
    try:
        logging.disable(logging.CRITICAL)
        with open(os.devnull,"w",encoding="utf-8") as sink,redirect_stdout(sink),redirect_stderr(sink):
            result,rc=_run_worker()
    finally:
        logging.disable(previous)
    print("[KR_NANO_HISTORICAL_PREVIEW] "+json.dumps(result,ensure_ascii=True,sort_keys=True),flush=True)
    return rc

if __name__=="__main__":raise SystemExit(main())
