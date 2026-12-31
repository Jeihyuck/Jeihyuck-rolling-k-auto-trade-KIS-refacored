"""US read-only KIS WebSocket collector, isolated from trading tick processes.

This process has no broker order routes and communicates through short-lived
Unix domain socket requests. It must never run as a thread in a forked parent.
The collector is opt-in until deployed and measured in the real WSL environment.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import os
import stat
from pathlib import Path
import socket
import subprocess
import sys
import time
import uuid

logger = logging.getLogger(__name__)
_MAX_MESSAGE_BYTES = 4096
_MAX_REPLY_BYTES = 8192
_MAX_NATIVE_BATCH_REPLY_BYTES = 16384
_MAX_NATIVE_GENERATION_LEN = 128
_LAST_START_REQUEST: subprocess.Popen | None = None


def enabled() -> bool:
    if os.getenv("US_PREP_SCAN_NO_WS") == "1":
        return False
    return str(os.getenv("US_WS_COLLECTOR_ENABLED", "0")).lower() in {"1", "yes", "true", "on"}


def _account_identity(env: str) -> str:
    from trader.account_state import get_account_key
    account = str(get_account_key(env=env) or "").strip()
    if not account:
        raise RuntimeError("cannot isolate WS collector without account identity")
    return hashlib.sha256((str(env).lower() + ":" + account).encode()).hexdigest()[:24]


def socket_path(env: str) -> Path:
    """Use a short, private AF_UNIX path; repo paths may exceed sun_path.

    Linux AF_UNIX socket names have a 108-byte sun_path including NUL.
    Do not place the socket beneath a long WSL checkout path.
    """
    root = Path("/tmp") / f"usws-{os.getuid()}"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = root.lstat()
    if (not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) & 0o077):
        raise RuntimeError("US_WS_COLLECTOR_SOCKET_DIRECTORY_UNSAFE")
    path = root / ("us-ws-" + _account_identity(env) + ".sock")
    if len(os.fsencode(str(path))) >= 108:
        raise RuntimeError("US_WS_COLLECTOR_SOCKET_PATH_TOO_LONG")
    return path


def _send_request(env: str, payload: dict, *, timeout_sec: float,
                  total_budget: bool = False) -> dict | None:
    path = socket_path(env)
    if not path.exists():
        return None
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        timeout = max(0.01, min(float(timeout_sec), 1.0))
        # Optional best-effort reads must not keep a caller waiting across
        # multiple slow partial reads. Preserve ordinary quote IPC's
        # existing behavior unless the caller explicitly requests a total budget.
        deadline = (time.monotonic() + timeout
                    if total_budget or payload.get("cmd") == "PRIORITIZE_HOLDINGS" else None)
        def set_timeout():
            if deadline is None:
                conn.settimeout(timeout)
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("bounded collector IPC deadline")
            conn.settimeout(remaining)
        set_timeout()
        conn.connect(str(path))
        payload = {**payload, "identity": _account_identity(env), "env": str(env)}
        data = json.dumps(payload, separators=(",", ":")).encode()
        if len(data) > _MAX_MESSAGE_BYTES:
            return None
        if deadline is not None:
            set_timeout()
        conn.sendall(data + b"\n")
        chunks = bytearray()
        reply_limit = (_MAX_NATIVE_BATCH_REPLY_BYTES if payload.get('cmd')=='QUOTE_MANY' and payload.get('require_native_clock') is True else _MAX_REPLY_BYTES)
        while len(chunks) < reply_limit:
            if deadline is not None:
                set_timeout()
            part = conn.recv(min(1024, reply_limit - len(chunks)))
            if not part:
                break
            chunks.extend(part)
            if b"\n" in part:
                break
        if b"\n" not in chunks:
            return None
        row = json.loads(bytes(chunks).split(b"\n", 1)[0])
        return row if isinstance(row, dict) else None


_MISS_REASONS = frozenset({
    "SUBSCRIPTION_DISABLED", "NOT_SUBSCRIBED", "SUBSCRIBE_PENDING",
    "NO_FIRST_QUOTE", "QUOTE_STALE", "QUOTE_CLOCK_INVALID",
    "COLLECTOR_DISCONNECTED", "WS_NOT_CONNECTED", "APPKEY_BUSY",
    "EXCHANGE_MISMATCH", "EXCHANGE_UNVERIFIED", "SUBSCRIPTION_LIMIT",
    "NO_FRESH_QUOTE",
})


def get_quote(symbol: str, exchange: str, *, env: str, max_age_sec: float = 15,
              timeout_sec: float = 0.18, diagnostics: dict | None = None,
              total_budget: bool = False) -> dict | None:
    """Return a fresh collector quote; optional per-call miss evidence is not price truth.

    The diagnostic result uses this same bounded IPC reply. No new network
    call, shared mutable last-error state, or freshness extension is needed.
    """
    def miss(reason):
        if diagnostics is not None:
            diagnostics["reason"] = reason
        return None

    if not enabled():
        return miss("COLLECTOR_DISABLED")
    try:
        result = _send_request(env, {
            "cmd": "QUOTE", "symbol": str(symbol).upper(), "exchange": str(exchange).upper(),
            "max_age_sec": min(30.0, max(0.05, float(max_age_sec))),
        }, timeout_sec=timeout_sec, **({"total_budget": True} if total_budget else {}))
        if not result:
            return miss("COLLECTOR_UNAVAILABLE")
        if result.get("status") != "OK":
            reason = result.get("reason")
            return miss(reason if isinstance(reason, str) and reason in _MISS_REASONS
                        else "COLLECTOR_REPLY_UNVERIFIED")
        quote = result.get("quote")
        if not isinstance(quote, dict):
            return miss("QUOTE_INVALID")
        received = float(quote.get("received_at") or 0)
        now = time.time()
        if received <= 0 or received > now + 1:
            return miss("QUOTE_CLOCK_INVALID")
        if now - received > max_age_sec:
            return miss("QUOTE_STALE")
        if not result.get("generation"):
            return miss("GENERATION_UNVERIFIED")
        import math
        last = float(quote.get("last") or 0)
        if not math.isfinite(last) or last <= 0 or quote.get("stale") or quote.get("suspect"):
            return miss("QUOTE_INVALID")
        if diagnostics is not None:
            diagnostics["reason"] = "OK"
        return {**quote, "collector_generation": result["generation"],
                "source": "KIS_WEBSOCKET_COLLECTOR"}
    except (OSError, ValueError, RuntimeError, TypeError, AttributeError, OverflowError) as exc:
        logger.debug("[US_WS_COLLECTOR][FALLBACK] symbol=%s type=%s", symbol, type(exc).__name__)
        return miss("COLLECTOR_IPC_FAILED")


def get_quotes_many(pairs: list[tuple[str, str]], *, env: str, max_age_sec: float = 5,
                    timeout_sec: float = .2, require_native_clock: bool = False) -> dict:
    """One bounded read-only IPC round trip for up to 16 requested pairs.

    Never invent quotes or combine generations. A partial response is usable
    only for the exact requested pair and independently fresh quote.
    """
    if not enabled() or not 1 <= len(pairs) <= 16:
        return {}
    try:
        normalized = [(str(s).strip().upper(), str(e).strip().upper()) for s,e in pairs]
        if (len(set(normalized)) != len(normalized)
                or any(not s or not e or len(s)>16 or len(e)>12 for s,e in normalized)):
            return {}
        reply = _send_request(env, {"cmd":"QUOTE_MANY",
            "pairs":[{"symbol":s,"exchange":e} for s,e in normalized],
            "max_age_sec":min(30.,max(.05,float(max_age_sec))),**({"require_native_clock":True} if require_native_clock else {})},timeout_sec=timeout_sec,**({"total_budget":True} if require_native_clock else {}))
        if not reply or reply.get("status")!="OK" or not reply.get("generation"):
            return {}
        connection=reply.get("ws_connection_generation")
        if require_native_clock and (not isinstance(connection,str) or not 1<=len(connection)<=_MAX_NATIVE_GENERATION_LEN or not connection.strip() or connection.upper()=="UNVERIFIED" or not isinstance(reply["generation"],str) or len(reply["generation"])>_MAX_NATIVE_GENERATION_LEN):
            return {}
        rows=reply.get("quotes")
        if not isinstance(rows,list) or len(rows)>len(normalized):
            return {}
        result={}
        seen=set()
        import math
        for row in rows:
            pair=(row.get("symbol"),row.get("exchange"))
            if pair not in normalized or pair in seen:
                return {}
            seen.add(pair)
            q=row.get("quote")
            if not isinstance(q,dict):
                continue
            received=float(q.get("received_at") or 0)
            last=float(q.get("last") or 0)
            if (not math.isfinite(last) or last<=0 or not 0<=time.time()-received<=max_age_sec
                    or q.get("stale") or q.get("suspect")):
                continue
            normalized_quote={**q,"source":"KIS_WEBSOCKET_COLLECTOR","collector_generation":reply["generation"]}
            if require_native_clock:
                from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
                if not proven_native_us_collector_quote(normalized_quote,symbol=pair[0],exchange=pair[1],
                    expected_collector_generation=reply["generation"],expected_connection_generation=connection,
                    max_age_sec=max_age_sec):continue
            result[pair]=normalized_quote
        return result
    except (OSError,ValueError,RuntimeError,TypeError,AttributeError,OverflowError):
        return {}


def subscribe_many(pairs: list[tuple[str, str]], *, env: str,
                   timeout_sec: float = 0.5) -> bool:
    """Best-effort READ-ONLY subscription warmup, never a quote/order truth.

    Does not return prices. A failed, late or stale collector is handled by
    the unchanged fresh-quote and REST fallback in USDataProvider.
    """
    if not enabled() or not pairs:
        return False
    normalized = []
    seen = set()
    for symbol, exchange in pairs:
        pair = (str(symbol).strip().upper(), str(exchange).strip().upper())
        if not pair[0] or not pair[1] or len(pair[0]) > 16 or pair in seen:
            continue
        seen.add(pair)
        normalized.append({"symbol": pair[0], "exchange": pair[1]})
        if len(normalized) >= 16:
            break
    if not normalized:
        return False
    try:
        result = _send_request(
            env, {"cmd": "SUBSCRIBE_MANY", "pairs": normalized},
            timeout_sec=min(0.8, max(0.05, timeout_sec)),
        )
        ok = bool(
            result and result.get("status") == "OK"
            and int(result.get("subscribed") or 0) == len(normalized)
            and result.get("generation")
        )
        if not ok:
            logger.info(
                "[US_WS_COLLECTOR][SUBSCRIBE_MANY_MISS] requested=%d response=%s",
                len(normalized), str((result or {}).get("status") or "NO_REPLY"),
            )
        return ok
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        logger.info("[US_WS_COLLECTOR][SUBSCRIBE_MANY_FALLBACK] reason=%s", type(exc).__name__)
        return False


def prioritize_holdings(pairs: list[tuple[str, str]], *, env: str,
                        timeout_sec: float = 0.12) -> bool:
    """Best-effort bounded priority request; not broker ACK or price truth."""
    if env != "practice" or not enabled() or not 1 <= len(pairs) <= 40:
        return False
    normalized = []
    symbols = set()
    for raw_symbol, raw_exchange in pairs:
        symbol = str(raw_symbol).strip().upper()
        exchange = str(raw_exchange).strip().upper()
        if (not symbol or not exchange or len(symbol) > 16 or len(exchange) > 12
                or symbol in symbols):
            return False
        symbols.add(symbol)
        normalized.append({"symbol": symbol, "exchange": exchange})
    try:
        reply = _send_request(
            env, {"cmd": "PRIORITIZE_HOLDINGS", "pairs": normalized},
            timeout_sec=min(0.15, max(0.01, float(timeout_sec))),
        )
        return bool(reply and reply.get("status") == "OK"
                    and reply.get("generation")
                    and reply.get("prioritized") == len(normalized))
    except (OSError, ValueError, RuntimeError, TypeError, AttributeError, OverflowError):
        return False


def _reply(request: dict, *, env: str, generation: str, service) -> dict:
    if request.get("identity") != _account_identity(env) or request.get("env") != env:
        return {"status": "DENIED"}
    if str(request.get("cmd") or "") == "HEALTH":
        stats = service.stats() if callable(getattr(service, "stats", None)) else {}
        # Only safe readiness indicators; neither credentials nor raw WS
        # errors nor any account identifier are sent over the IPC endpoint.
        return {
            "status": "OK", "generation": generation, "collector": "READ_ONLY",
            "process": "STARTED",
            "approval_obtained": bool(stats.get("approval_obtained")),
            "ws_connected": bool(stats.get("connected")),
            "requested_subscriptions": int(stats.get("subscriptions") or 0),
            "broker_subscription_acks": int(stats.get("broker_subscription_acks") or 0),
            "received_symbols": int(stats.get("quotes") or 0),
            "last_received_age_sec": stats.get("last_received_age_sec"),
            "stage": (
                "PRICE_RECEIVED" if stats.get("quotes_received")
                else "SUBSCRIPTION_ACKED_AWAITING_PRICE"
                    if int(stats.get("broker_subscription_acks") or 0) > 0
                else "CONNECTED_AWAITING_SUBSCRIPTION_ACK" if stats.get("connected")
                else "APPROVAL_OBTAINED_CONNECTING" if stats.get("approval_obtained")
                else "PROCESS_READY_WS_CONNECTING"
            ),
        }
    if request.get("cmd") == "PRIORITIZE_HOLDINGS":
        # Only data collection priority in the same account, never an order.
        if env != "practice":
            return {"status": "DENIED"}
        pairs = request.get("pairs")
        if not isinstance(pairs, list) or not 1 <= len(pairs) <= 40:
            return {"status": "BAD_REQUEST"}
        valid = []
        symbols = set()
        for item in pairs:
            if not isinstance(item, dict):
                return {"status": "BAD_REQUEST"}
            symbol = str(item.get("symbol") or "").strip().upper()
            exchange = str(item.get("exchange") or "").strip().upper()
            if (not symbol or not exchange or len(symbol) > 16 or len(exchange) > 12
                    or symbol in symbols):
                return {"status": "BAD_REQUEST"}
            symbols.add(symbol)
            valid.append((symbol, exchange))
        promote = getattr(service, "prioritize_us_holdings", None)
        accepted = bool(callable(promote) and promote(valid))
        return {"status": "OK" if accepted else "PRIORITY_UNAVAILABLE",
                "generation": generation, "prioritized": len(valid) if accepted else 0,
                "collector": "READ_ONLY"}
    if request.get("cmd") == "SUBSCRIBE_MANY":
        pairs = request.get("pairs")
        if not isinstance(pairs, list) or not 1 <= len(pairs) <= 16:
            return {"status": "BAD_REQUEST"}
        valid = []
        for item in pairs:
            if not isinstance(item, dict):
                return {"status": "BAD_REQUEST"}
            symbol = str(item.get("symbol") or "").strip().upper()
            exchange = str(item.get("exchange") or "").strip().upper()
            if not symbol or not exchange or len(symbol) > 16 or len(exchange) > 12:
                return {"status": "BAD_REQUEST"}
            valid.append((symbol, exchange))
        accepted = 0
        for symbol, exchange in valid:
            if service.subscribe_us(symbol, exchange) is not False:
                accepted += 1
        return {"status": "OK" if accepted == len(valid) else "SUBSCRIPTION_DISABLED",
                "generation": generation, "subscribed": accepted,
                "collector": "READ_ONLY"}
    if request.get("cmd") == "QUOTE_MANY":
        pairs=request.get("pairs")
        if not isinstance(pairs,list) or not 1<=len(pairs)<=16:
            return {"status":"BAD_REQUEST"}
        normalized=[]
        for item in pairs:
            if not isinstance(item,dict):
                return {"status":"BAD_REQUEST"}
            s=str(item.get("symbol") or "").strip().upper()
            e=str(item.get("exchange") or "").strip().upper()
            if not s or not e or len(s)>16 or len(e)>12 or (s,e) in normalized:
                return {"status":"BAD_REQUEST"}
            normalized.append((s,e))
        age=max(.05,min(float(request.get("max_age_sec") or 5),30.))
        quotes=[]
        strict=request.get("require_native_clock",False)
        if type(strict) is not bool:return {"status":"BAD_REQUEST"}
        connection=getattr(service,"_connection_generation",None) if strict else None
        if strict and (not isinstance(connection,str) or not 1<=len(connection)<=_MAX_NATIVE_GENERATION_LEN or not connection.strip() or connection.upper()=="UNVERIFIED" or not isinstance(generation,str) or not 1<=len(generation)<=_MAX_NATIVE_GENERATION_LEN):
            return {"status":"MISS","generation":generation,"quotes":[]}
        for s,e in normalized:
            if service.subscribe_us(s,e) is False:
                continue
            read_pair = getattr(service, "get_us_quote_with_status", None)
            quote = (read_pair(s, e, max_age_sec=age)[0] if callable(read_pair)
                     else service.get_fresh_quote("US", s, max_age_sec=age))
            if isinstance(quote,dict):
                # Bound response size; never return arbitrary provider metadata.
                if strict:
                    from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
                    native={**quote,"source":"KIS_WEBSOCKET_COLLECTOR","collector_generation":generation}
                    if not proven_native_us_collector_quote(native,symbol=s,exchange=e,expected_collector_generation=generation,
                        expected_connection_generation=connection,max_age_sec=age):continue
                    keys=("last","bid","ask","received_at","stale","suspect","market","symbol","exchange","quality",
                          "source_identity","ws_connection_generation","native_exchange_epoch","native_exchange_time_source",
                          "native_local_date","native_local_time","native_kst_date","native_kst_time")
                    allowed={k:quote.get(k) for k in keys}
                    for n in ("last","bid","ask","received_at","native_exchange_epoch"):allowed[n]=float(allowed[n])
                    for n in ("stale","suspect"):allowed[n]=bool(allowed[n])
                    if any(isinstance(v,str) and len(v)>_MAX_NATIVE_GENERATION_LEN for v in allowed.values()):continue
                else:allowed={k:quote.get(k) for k in ("last","received_at","stale","suspect")}
                quotes.append({"symbol":s,"exchange":e,"quote":allowed})
        if strict and getattr(service,"_connection_generation",None)!=connection:
            return {"status":"MISS","generation":generation,"quotes":[]}
        return {"status":"OK","generation":generation,"quotes":quotes,"collector":"READ_ONLY",
                **({"ws_connection_generation":connection} if strict else {})}
    if request.get("cmd") != "QUOTE":
        return {"status": "BAD_REQUEST"}
    symbol = str(request.get("symbol") or "").strip().upper()
    exchange = str(request.get("exchange") or "").strip().upper()
    if not symbol or not exchange or len(symbol) > 32:
        return {"status": "BAD_REQUEST"}
    # Subscription happens only in this independent process, never in the tick.
    subscription_allowed = service.subscribe_us(symbol, exchange)
    if subscription_allowed is False:
        return {"status": "MISS", "generation": generation, "quote": None,
                "reason": "SUBSCRIPTION_DISABLED"}
    max_age = max(0.05, min(float(request.get("max_age_sec") or 15), 30))
    read_pair = getattr(service, "get_us_quote_with_status", None)
    if callable(read_pair):
        quote, reason = read_pair(symbol, exchange, max_age_sec=max_age)
        if quote:
            reason = ""
    else:
        # Compatibility for read-only test/older service implementations.
        # Global stats cannot prove a symbol-specific cause.
        quote = service.get_fresh_quote("US", symbol, max_age_sec=max_age)
        stats = service.stats() if callable(getattr(service, "stats", None)) else {}
        reason = ""
        if not quote:
            reason = (
                "WS_NOT_CONNECTED" if stats.get("connected") is False
                else "NO_FRESH_QUOTE"
            )
    return {"status": "OK" if quote else "MISS", "generation": generation,
            "quote": quote, "reason": reason}


def _handle(conn: socket.socket, *, env: str, generation: str, service) -> None:
    conn.settimeout(0.4)
    data = bytearray()
    while len(data) < _MAX_MESSAGE_BYTES:
        part = conn.recv(min(512, _MAX_MESSAGE_BYTES - len(data)))
        if not part:
            return
        data.extend(part)
        if b"\n" in part:
            break
    if b"\n" not in data:
        return
    request={}
    try:
        request = json.loads(bytes(data).split(b"\n", 1)[0])
        reply = _reply(request, env=env, generation=generation, service=service)
    except (ValueError, TypeError, RuntimeError) as exc:
        reply = {"status": "ERROR", "reason": type(exc).__name__}
    message = json.dumps(reply, separators=(",", ":"), default=str).encode()
    reply_limit=(_MAX_NATIVE_BATCH_REPLY_BYTES if isinstance(request,dict) and request.get("cmd")=="QUOTE_MANY" and request.get("require_native_clock") is True else _MAX_REPLY_BYTES)
    if len(message) <= reply_limit - 1:
        conn.sendall(message + b"\n")


def serve(*, env: str, parent_pid: int, service=None, max_seconds: float | None = None) -> int:
    import time as _time
    if service is None:
        from trader.marketdata.kis_ws_price import get_kis_ws_price_service
        service = get_kis_ws_price_service()
    if not enabled() or not service.network_allowed("US"):
        logger.info("[US_WS_COLLECTOR][START_SKIPPED] reason=SUBSCRIPTION_DISABLED")
        return 0
    path = socket_path(env)
    lock_path = path.with_suffix(".lock")
    start = _time.monotonic()
    generation = uuid.uuid4().hex
    with lock_path.open("a+") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0  # Existing account-scoped collector retains ownership.
        # Only the lock owner may replace a stale socket.
        path.unlink(missing_ok=True)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
            server.bind(str(path))
            os.chmod(path, 0o600)
            server.listen(16)
            server.settimeout(0.4)
            logger.info("[US_WS_COLLECTOR][START] generation=%s parent_pid=%d", generation, parent_pid)
            try:
                while True:
                    if parent_pid > 1 and os.getppid() != parent_pid:
                        return 0
                    if max_seconds is not None and _time.monotonic() - start >= max_seconds:
                        return 0
                    try:
                        conn, _ = server.accept()
                    except socket.timeout:
                        continue
                    with conn:
                        try:
                            _handle(conn, env=env, generation=generation, service=service)
                        except (OSError, ValueError) as exc:
                            logger.debug("[US_WS_COLLECTOR][CLIENT_ERROR] err=%s", exc)
            finally:
                path.unlink(missing_ok=True)


def ensure_started(*, env: str, offline: bool = False) -> subprocess.Popen | None:
    """Start collector from the session parent; do not fork its WS threads."""
    global _LAST_START_REQUEST
    if offline or not enabled():
        return None
    try:
        health = _send_request(env, {"cmd": "HEALTH"}, timeout_sec=0.15)
        if health and health.get("status") == "OK":
            return None
        if _LAST_START_REQUEST is not None:
            _previous_exit = _LAST_START_REQUEST.poll()
            if _previous_exit is None:
                logger.warning(
                    "[US_WS_COLLECTOR][HEALTH_UNAVAILABLE_CHILD_ALIVE] pid=%d "
                    "action=REST_FALLBACK_NO_DUPLICATE_SPAWN",
                    _LAST_START_REQUEST.pid,
                )
                return None
            logger.warning(
                "[US_WS_COLLECTOR][EARLY_EXIT] pid=%d exit_code=%s "
                "action=RESTART_WITH_NEW_GENERATION",
                _LAST_START_REQUEST.pid, _previous_exit,
            )
            _LAST_START_REQUEST = None
        # The child is explicitly an isolated no-orders WS price reader.
        # Do not edit the parent trading flags, nor override explicit offline
        # or KIS HTTP shutdown flags.
        child_env = {**os.environ, "US_WS_COLLECTOR_ROLE": "READ_ONLY"}
        process = subprocess.Popen(
            [sys.executable, "-m", "trader.marketdata.us_ws_collector",
             "--env", env, "--parent-pid", str(os.getpid())],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, close_fds=True, start_new_session=True,
            env=child_env,
        )
        _LAST_START_REQUEST = process
        logger.info("[US_WS_COLLECTOR][START_REQUEST] pid=%d", process.pid)
        return process
    except (OSError, RuntimeError) as exc:
        logger.warning("[US_WS_COLLECTOR][START_FAIL] err=%s action=REST_FALLBACK", exc)
        return None


def _record_child_failure(exc: BaseException) -> None:
    """Write bounded, non-secret crash evidence even with child stderr closed."""
    try:
        root = Path(__file__).resolve().parents[2] / "runtime" / "logs" / "us"
        root.mkdir(parents=True, exist_ok=True)
        path = root / "ws-collector-exit.jsonl"
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        fd = os.open(path, flags, 0o600)
        try:
            meta = os.fstat(fd)
            if meta.st_uid != os.getuid() or stat.S_IMODE(meta.st_mode) & 0o077:
                return
            item = {
                "event": "US_WS_COLLECTOR_CHILD_EXIT",
                "pid": os.getpid(),
                "exception_type": type(exc).__name__,
                "errno": exc.errno if isinstance(exc, OSError) else None,
                "socket_path_bytes": (
                    len(os.fsencode(str(Path("/tmp") / f"usws-{os.getuid()}"
                                         / ("us-ws-" + "x" * 24 + ".sock"))))
                ),
            }
            os.write(fd, (json.dumps(item) + "\n").encode())
        finally:
            os.close(fd)
    except (OSError, ValueError, TypeError):
        pass


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="practice", choices=["practice", "real"])
    parser.add_argument("--parent-pid", type=int, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        return serve(env=args.env, parent_pid=args.parent_pid)
    except Exception as exc:
        _record_child_failure(exc)
        logger.error("[US_WS_COLLECTOR][CHILD_EXIT] type=%s errno=%s",
                     type(exc).__name__, getattr(exc, "errno", None))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
