from __future__ import annotations

import logging
import os
from typing import Optional, Tuple

import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, OperationalError, ProgrammingError, StatementError, TimeoutError as SATimeoutError

logger = logging.getLogger(__name__)

POSTGRES_PREFIXES = ("postgres://", "postgresql://", "postgresql+", "postgres+")
DB_URL_KEYS = (
    "PBCORE_DB_URL",
    "DATABASE_URL",
)
DB_CONNECT_TIMEOUT_SEC_DEFAULT = 5
DB_LOCK_TIMEOUT_MS_DEFAULT = 5000
DB_STATEMENT_TIMEOUT_MS_DEFAULT = 15000
DB_IDLE_IN_TX_SESSION_TIMEOUT_MS_DEFAULT = 15000


def _redact_url(url: str) -> str:
    # user:pass@host 형태에서 pass 노출 방지
    if "@" in url:
        left = url.split("@", 1)[0]
        return f"{left}@***"
    return (url[:24] + "***") if len(url) > 24 else (url + "***")


def _pick_db_url() -> Tuple[str, str]:
    for key in DB_URL_KEYS:
        v = (os.getenv(key) or "").strip()
        if v:
            return v, key
    return "", ""


def _describe_db_url(url: str) -> Tuple[str, str]:
    try:
        parsed = make_url(url)
    except Exception:
        return "", ""
    drivername = parsed.drivername or ""
    base = drivername.split("+", 1)[0] if drivername else ""
    return drivername, base


def _normalize_db_url(url: str) -> str:
    url = (url or "").strip()
    if not url:
        return url

    # SQLAlchemy 기본 드라이버(psycopg2) 경로를 피하고 psycopg3로 강제
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg://", 1)
    elif url.startswith("postgres://"):
        url = url.replace("postgres://", "postgresql+psycopg://", 1)

    # Supabase pooler/pgBouncer 대비: sslmode=require 기본 보장
    if url.startswith("postgresql+psycopg://") and "sslmode=" not in url.lower():
        url += ("&" if "?" in url else "?") + "sslmode=require"

    return url


def get_db_url() -> str:
    raw = (os.getenv("PBCORE_DB_URL") or os.getenv("DATABASE_URL") or "").strip()
    url = raw
    if not url:
        raise RuntimeError(
            "Postgres DB URL missing. "
            "Set PBCORE_DB_URL (preferred) or DATABASE_URL."
        )
    if not url.startswith(POSTGRES_PREFIXES):
        raise RuntimeError(f"postgres-only: invalid scheme for DB URL { _redact_url(url)}")
    return url


def _is_postgres_url(db_url: str) -> bool:
    drivername, base_driver = _describe_db_url(db_url)
    return bool(base_driver == "postgresql" or drivername.startswith("postgres"))


def _apply_postgres_timeout_options(connect_args: dict, *, lock_connection: bool = False) -> dict:
    if lock_connection:
        lock_timeout_ms = int(os.getenv("DB_LOCK_CONN_LOCK_TIMEOUT_MS", os.getenv("DB_LOCK_TIMEOUT_MS", str(DB_LOCK_TIMEOUT_MS_DEFAULT))))
        statement_timeout_ms = int(os.getenv("DB_LOCK_CONN_STATEMENT_TIMEOUT_MS", "0"))
        idle_in_tx_timeout_ms = int(os.getenv("DB_LOCK_CONN_IDLE_IN_TX_SESSION_TIMEOUT_MS", "0"))
    else:
        lock_timeout_ms = int(os.getenv("DB_LOCK_TIMEOUT_MS", str(DB_LOCK_TIMEOUT_MS_DEFAULT)))
        statement_timeout_ms = int(os.getenv("DB_STATEMENT_TIMEOUT_MS", str(DB_STATEMENT_TIMEOUT_MS_DEFAULT)))
        idle_in_tx_timeout_ms = int(
            os.getenv(
                "DB_IDLE_IN_TX_SESSION_TIMEOUT_MS",
                str(DB_IDLE_IN_TX_SESSION_TIMEOUT_MS_DEFAULT),
            )
        )
    pg_options = [
        f"-c lock_timeout={lock_timeout_ms}",
        f"-c statement_timeout={statement_timeout_ms}",
        f"-c idle_in_transaction_session_timeout={idle_in_tx_timeout_ms}",
    ]
    existing_options = str(connect_args.get("options", "") or "").strip()
    connect_args["options"] = " ".join([opt for opt in [existing_options, *pg_options] if opt]).strip()
    logger.info(
        "[DB][CONNECT_ARGS][TIMEOUTS] lock_connection=%s connect_timeout=%s lock_timeout_ms=%s statement_timeout_ms=%s idle_in_tx_timeout_ms=%s",
        int(bool(lock_connection)),
        connect_args.get("connect_timeout"),
        lock_timeout_ms,
        statement_timeout_ms,
        idle_in_tx_timeout_ms,
    )
    return connect_args


def _connect_args_for_db_url(db_url: str, *, lock_connection: bool = False) -> dict:
    """
    Supabase pooler(6543, PgBouncer) 환경에서 psycopg3 prepared statement 충돌 방지.
    - psycopg3 문서: PgBouncer/풀러 사용 시 prepared statements 비활성화 권고
      -> prepare_threshold=None
    """
    connect_timeout = os.getenv("DB_CONNECT_TIMEOUT_SEC") or os.getenv("DB_CONNECT_TIMEOUT") or str(DB_CONNECT_TIMEOUT_SEC_DEFAULT)
    connect_args: dict = {
        "connect_timeout": int(connect_timeout),
        "keepalives": int(os.getenv("DB_KEEPALIVES", "1")),
        "keepalives_idle": int(os.getenv("DB_KEEPALIVES_IDLE", "30")),
        "keepalives_interval": int(os.getenv("DB_KEEPALIVES_INTERVAL", "10")),
        "keepalives_count": int(os.getenv("DB_KEEPALIVES_COUNT", "5")),
    }
    if _is_postgres_url(db_url):
        connect_args = _apply_postgres_timeout_options(connect_args, lock_connection=lock_connection)

    app_name = (
        os.getenv("DB_APPLICATION_NAME")
        or os.getenv("PGAPPNAME")
        or f"pb1-{os.getenv('GITHUB_WORKFLOW', 'local')}-{os.getenv('GITHUB_JOB', 'job')}-{os.getenv('GITHUB_RUN_ID', 'no_run')}-{os.getenv('GITHUB_RUN_ATTEMPT', '0')}"
    )
    connect_args["application_name"] = app_name
    logger.info(
        "[DB][CONNECT_ARGS][APP] application_name=%s",
        app_name,
    )

    # 강제 플래그가 있으면 최우선
    if os.getenv("DB_DISABLE_PREPARED_STATEMENTS", "0") in {"1", "true", "TRUE"}:
        connect_args["prepare_threshold"] = None
        logger.info("[DB][CONNECT_ARGS][PREPARED] prepared_disabled=%s", int(connect_args.get("prepare_threshold") is None))
        return connect_args

    # URL 기반 자동 감지
    if "pooler.supabase.com" in (db_url or "") or ":6543" in (db_url or ""):
        connect_args["prepare_threshold"] = None
    logger.info("[DB][CONNECT_ARGS][PREPARED] prepared_disabled=%s", int(connect_args.get("prepare_threshold") is None))
    return connect_args


def make_engine() -> sa.Engine:
    url = _normalize_db_url(get_db_url())
    try:
        # SQLAlchemy 엔진 생성 (psycopg v3 지원)
        connect_args = _connect_args_for_db_url(url)
        engine = sa.create_engine(
            url,
            connect_args=connect_args,
            execution_options={"compiled_cache": None},
            pool_pre_ping=True,
            pool_reset_on_return="rollback",
            pool_recycle=int(os.getenv("DB_POOL_RECYCLE", "1800")),
            pool_size=int(os.getenv("DB_POOL_SIZE", "5")),
            max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "10")),
            pool_timeout=int(os.getenv("DB_POOL_TIMEOUT", "10")),
            future=True,
        )
        if _is_postgres_url(url):
            @sa.event.listens_for(engine, "begin")
            def _set_local_timeouts(conn):
                from trader.db.transaction_guards import (
                    KR_PB1_LOCAL_GUCS_SQL, kr_practice_tick_guard_batch_enabled,
                )
                batch = kr_practice_tick_guard_batch_enabled(conn.dialect)
                try:
                    if batch:
                        # One statement, same transaction-local values. The
                        # read-specific later SET LOCAL overrides stay unchanged.
                        conn.exec_driver_sql(KR_PB1_LOCAL_GUCS_SQL).close()
                    else:
                        conn.exec_driver_sql("SET LOCAL lock_timeout = '5s'")
                        conn.exec_driver_sql("SET LOCAL statement_timeout = '15s'")
                        conn.exec_driver_sql("SET LOCAL idle_in_transaction_session_timeout = '15s'")
                except Exception as exc:
                    logger.warning("[DB][TIMEOUTS][SET_LOCAL_FAIL] err=%s", exc)
                    if batch:
                        # Do not proceed unguarded or retry inside an aborted
                        # PostgreSQL transaction. The existing caller may retry
                        # the whole transaction on a clean connection.
                        raise
        return engine
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "Postgres driver missing. Install psycopg[binary]. "
            "Ensure psycopg is installed."
        ) from exc


def connection_has_active_transaction(conn) -> bool:
    try:
        in_transaction = getattr(conn, "in_transaction", None)
        if callable(in_transaction):
            return bool(in_transaction())
    except Exception:
        return False
    return False


def _is_connection_poison_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return any(
        token in msg
        for token in (
            "connection in transaction status active",
            "can't change 'autocommit'",
            "can't change autocommit",
            "server closed the connection",
            # psycopg3/Supabase can drop TLS mid-query. The SQLAlchemy
            # pooled connection is no longer usable; dispose before retrying
            # the NEXT independent read. Never fail-open an order/claim check.
            "ssl connection has been closed unexpectedly",
            "ssl connection closed unexpectedly",
            "connection closed unexpectedly",
            "ssl syscall error",
            "connection already closed",
            "terminating connection",
            "statement timeout",
            "lock timeout",
            "pool timeout",
            "can't reconnect until invalid transaction is rolled back",
            "pendingrollbackerror",
        )
    )


def dispose_engine_safely(engine: "sa.Engine | None" = None, *, reason: str = "") -> None:
    target = engine
    if target is None:
        try:
            target = get_engine()
        except Exception:
            target = None

    if target is None:
        return

    try:
        logger.warning("[DB][ENGINE][DISPOSE] reason=%s", reason or "unknown")
        target.dispose()
    except Exception as exc:
        logger.warning(
            "[DB][ENGINE][DISPOSE][FAIL] reason=%s err_type=%s err=%s",
            reason or "unknown",
            type(exc).__name__,
            exc,
        )


def _env_flag(name: str, default: bool = False) -> bool:
    raw = str(os.getenv(name, "1" if default else "0") or "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _is_krx_context() -> bool:
    """현재 실행 컨텍스트가 한국장(KRX) 인지 판정."""
    values = [
        os.getenv("PB1_MARKET_SCOPE"),
        os.getenv("MARKET"),
        os.getenv("EXCHANGE"),
        os.getenv("TRADE_MARKET"),
    ]
    joined = " ".join(str(v or "").strip().lower() for v in values)
    workflow = str(os.getenv("GITHUB_WORKFLOW") or "").strip().lower()

    if any(token in joined for token in ["krx", "korea", "domestic"]):
        return True
    # "kr" 단독 매칭은 단어 경계에서만 허용
    if " kr " in f" {joined} ":
        return True
    if "trade am" in workflow or "trade pm" in workflow or "trade close" in workflow or "afternoon" in workflow:
        return True

    return False


def _iter_exception_chain(exc: BaseException):
    """Yield wrapper/original exceptions once, including SQLAlchemy/DBAPI causes."""
    seen: set[int] = set()
    stack = [exc]
    while stack:
        current = stack.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        for attr in ("orig", "__cause__", "__context__"):
            nested = getattr(current, attr, None)
            if isinstance(nested, BaseException) and id(nested) not in seen:
                stack.append(nested)


def _is_runner_tick_timeout(exc: BaseException) -> bool:
    """Recognize KR tick watchdog timeouts even after driver/SQLAlchemy wrapping."""
    for current in _iter_exception_chain(exc):
        name = current.__class__.__name__
        msg = str(current)
        if (
            name == "TickTimeoutError"
            or "tick_hard_timeout" in msg
            or ("timeout_sec=" in msg and "last_stage=" in msg)
        ):
            return True
    return False


def _krx_db_fail_open_enabled(default: bool = False) -> bool:
    """KRX 컨텍스트에서 DB read fail-open 활성화 여부."""
    if not _is_krx_context():
        return False
    return _env_flag("KRX_DB_READ_FAIL_OPEN", default=default)


def safe_read_mappings(
    engine: sa.Engine,
    stmt,
    *,
    op_name: str,
    fail_open: bool = False,
) -> tuple[list[dict], bool]:
    try:
        # Do not switch a pooled psycopg connection to AUTOCOMMIT here.
        # A tick timeout can return a DBAPI connection whose transaction state
        # is still ACTIVE; changing isolation/autocommit on that connection
        # raises ProgrammingError before our poison/fail-open logic can run.
        # A normal Connection context gives SELECTs a short transaction that is
        # rolled back on close and works with pool_reset_on_return="rollback".
        with engine.connect() as conn:
            logger.info(
                "[DB][READ][PATH] op=%s active_tx=%s safe_mode=connect_only",
                op_name,
                int(connection_has_active_transaction(conn)),
            )
            # read query 직전에 statement_timeout / lock_timeout 명시적 재설정
            # (Supabase/PgBouncer pool connection에서 session options가 안 먹는 경우 방어)
            read_timeout_ms = int(
                os.getenv("DB_READ_STATEMENT_TIMEOUT_MS", os.getenv("DB_STATEMENT_TIMEOUT_MS", "15000"))
            )
            lock_timeout_ms = int(
                os.getenv("DB_READ_LOCK_TIMEOUT_MS", os.getenv("DB_LOCK_TIMEOUT_MS", "5000"))
            )
            dialect_name = str(getattr(getattr(conn, "dialect", None), "name", "") or getattr(getattr(engine, "dialect", None), "name", "") or "").lower()
            is_pg = dialect_name.startswith("postgres") or str(getattr(engine, "url", "")).startswith(("postgres://", "postgresql://", "postgresql+"))
            timeouts_applied = False
            if is_pg:
                try:
                    # Transaction-local only: on rollback/timeout the pool
                    # must not retain a mutated session setting. Never switch
                    # a busy psycopg connection to AUTOCOMMIT to set timeouts.
                    conn.exec_driver_sql(f"SET LOCAL statement_timeout = {max(1, read_timeout_ms)}")
                    conn.exec_driver_sql(f"SET LOCAL lock_timeout = {max(1, lock_timeout_ms)}")
                    timeouts_applied = True
                    logger.info(
                        "[DB][READ][TIMEOUTS_APPLIED] op=%s lock_timeout_ms=%s statement_timeout_ms=%s",
                        op_name,
                        lock_timeout_ms,
                        read_timeout_ms,
                    )
                except Exception as _tset_exc:
                    tick_timeout = _is_runner_tick_timeout(_tset_exc)
                    poison = tick_timeout or _is_connection_poison_error(_tset_exc)
                    logger.warning(
                        "[DB][READ][TIMEOUT_SET][FAIL] op=%s err_type=%s tick_timeout=%s poison=%s err=%s",
                        op_name,
                        type(_tset_exc).__name__,
                        int(tick_timeout),
                        int(poison),
                        _tset_exc,
                    )
                    if poison:
                        dispose_engine_safely(
                            engine,
                            reason=f"safe_read_mappings:{op_name}:timeout_set:{type(_tset_exc).__name__}",
                        )
                        if tick_timeout:
                            raise RuntimeError(
                                f"tick_hard_timeout_wrapped op={op_name} "
                                f"cause={type(_tset_exc).__name__}: {_tset_exc}"
                            ) from _tset_exc
                        raise

            # Both limits are SET LOCAL and automatically discarded by the
            # connection context rollback (including on a tick watchdog abort).
            # Explicit RESET in an already-poisoned transaction can re-poison
            # pooled connections and has no benefit here.
            rows = conn.execute(stmt).mappings().all()

            logger.info(
                "[DB][READ][OK] op=%s rows=%s fail_open=%s",
                op_name,
                len(rows),
                int(bool(fail_open)),
            )
            return [dict(row) for row in rows], False

    except (
        OperationalError,
        ProgrammingError,
        DBAPIError,
        SATimeoutError,
        StatementError,
    ) as exc:
        tick_timeout = _is_runner_tick_timeout(exc)
        poison = tick_timeout or _is_connection_poison_error(exc)
        logger.exception(
            "[DB][READ][FAIL] op=%s fail_open=%s poison=%s tick_timeout=%s err_type=%s err=%s",
            op_name,
            int(bool(fail_open)),
            int(bool(poison)),
            int(bool(tick_timeout)),
            type(exc).__name__,
            exc,
        )

        if poison:
            logger.warning(
                "[DB][READ][POISON] op=%s action=dispose_engine err_type=%s",
                op_name,
                type(exc).__name__,
            )
            dispose_engine_safely(engine, reason=f"safe_read_mappings:{op_name}:{type(exc).__name__}")

        if tick_timeout:
            krx_fail_open = bool(fail_open) or _krx_db_fail_open_enabled(default=False)
            logger.error(
                "[DB][READ][TICK_TIMEOUT_WRAPPED] op=%s fail_open=%s krx=%s err_type=%s",
                op_name,
                int(bool(krx_fail_open)),
                int(_is_krx_context()),
                type(exc).__name__,
            )
            if krx_fail_open:
                return [], True
            raise RuntimeError(
                f"tick_hard_timeout_wrapped op={op_name} cause={type(exc).__name__}: {exc}"
            ) from exc

        if fail_open:
            logger.warning("[DB][READ][FAIL_OPEN] op=%s -> returning []", op_name)
            return [], True

        raise

    except Exception as exc:
        # TickTimeoutError(SIGALRM 기반) 처리 — KRX 한국장 한정 fail-open
        # BaseException / KeyboardInterrupt / SystemExit은 여기서 잡지 않음
        if _is_runner_tick_timeout(exc):
            krx_fail_open = bool(fail_open) or _krx_db_fail_open_enabled(default=False)
            # traceback_seen 방지: logger.exception() 대신 logger.error() 사용
            logger.error(
                "[DB][READ][TICK_TIMEOUT] op=%s fail_open=%s krx=%s err_type=%s err=%s",
                op_name,
                int(bool(krx_fail_open)),
                int(_is_krx_context()),
                type(exc).__name__,
                exc,
            )
            dispose_engine_safely(engine, reason=f"safe_read_mappings:{op_name}:TickTimeoutError")
            if krx_fail_open:
                logger.warning("[DB][READ][FAIL_OPEN] op=%s tick_timeout -> returning []", op_name)
                return [], True
        raise


# 싱글톤 엔진 인스턴스
_engine_instance: Optional[sa.Engine] = None


def get_engine() -> sa.Engine:
    """DB 엔진 싱글톤 getter - 모든 코드에서 통일해서 사용."""
    global _engine_instance
    if _engine_instance is None:
        _engine_instance = make_engine()
    return _engine_instance


def detach_inherited_pool_for_tick_child() -> None:
    """A forked Tick must not read, reset or close the parent's DBAPI sockets.

    Replacing the pool in the child's private address space preserves the
    existing Engine (and sessionmaker bindings). close=False is essential:
    disposing inherited DBAPI connections would affect the parent process.
    No URL lookup or connection occurs when the parent never made an engine.
    """
    engine = _engine_instance
    if engine is not None:
        engine.dispose(close=False)


# ✅ 호환성 레이어: 일부 스크립트에서 SessionLocal/get_db를 기대할 수 있음
from sqlalchemy.orm import sessionmaker, Session
from typing import Generator
from contextlib import contextmanager

_SessionLocal = None


def _get_session_local():
    """SessionLocal 지연 초기화."""
    global _SessionLocal
    if _SessionLocal is None:
        _SessionLocal = sessionmaker(bind=get_engine(), autocommit=False, autoflush=False)
    return _SessionLocal


def SessionLocal():
    """SessionLocal factory (호환성용)."""
    return _get_session_local()()


def get_db() -> Generator[Session, None, None]:
    """FastAPI 스타일 DB 세션 generator (호환성용)."""
    session_factory = _get_session_local()
    db = session_factory()
    try:
        yield db
    finally:
        db.close()


@contextmanager
def session_scope() -> Generator[Session, None, None]:
    """Context manager 스타일 DB 세션 (호환성용)."""
    session_factory = _get_session_local()
    session = session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
