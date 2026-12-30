"""PB1 economic write boundary for the independent KR Infinite symbol.

Scope is the established practice PB1 owner only. Classification is diagnostic:
even missing/conflicting ownership evidence never grants PB1 write authority.
"""
from __future__ import annotations

import logging
from datetime import datetime
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)


def reserved_pb1_symbol(*, env, strategy, code):
    return (str(env or "").lower() == "practice"
            and str(strategy or "") == "pb1_pullback_close"
            and str(code or "").strip().removeprefix("A").zfill(6) == "122630")


def classify_close_custody(*, engine, configured_account, epoch, native_evidence):
    """Return only the safe read-only projection; never a mirror repair permit."""
    result = {"status": "OWNERSHIP_CONFLICT", "reason": "FRESH_SCOPED_BROKER_PROOF_REQUIRED",
              "qty": None, "physical_custody_count": None}
    if not isinstance(native_evidence, dict) or not epoch:
        return result
    try:
        from trader.kr.infinite.readonly_custody_projection import read_common_dedicated_holding
        out = read_common_dedicated_holding(
            engine=engine, broker_snapshot=native_evidence.get("raw_snapshot"),
            source=native_evidence.get("source"),
            broker_account=native_evidence.get("broker_account"),
            configured_account=configured_account, audited_epoch=epoch,
            original_at=native_evidence.get("original_at"),
            observed_now=datetime.now(ZoneInfo("Asia/Seoul")),
        )
        projection = out.get("common_readonly_holding")
        if (isinstance(projection, dict) and projection.get("owner") == "KR_INFINITE"
                and type(projection.get("qty")) is int and projection["qty"] > 0
                and projection.get("physical_custody_count") == 1
                and projection.get("order_authorization") is False
                and projection.get("pb1_economic_write") is False):
            return {"status": "DEDICATED_AGGREGATE_CORROBORATED_READONLY",
                    "reason": out.get("reason"), "qty": projection["qty"],
                    "physical_custody_count": 1, "source": "KIS_NATIVE_AND_KR_INFINITE_LEDGER"}
        result["reason"] = out.get("reason") or result["reason"]
    except Exception as exc:
        result["reason"] = "DEDICATED_PROOF_UNAVAILABLE:" + type(exc).__name__
    return result
