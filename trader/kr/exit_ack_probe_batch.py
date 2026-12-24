"""Defer only optional GET/settlement probes, never SELL submissions or ACK writes."""
from __future__ import annotations

from contextlib import contextmanager
import logging
import math
import os

LOG = logging.getLogger(__name__)


@contextmanager
def exit_ack_probe_batch(engine, positions, *, remaining):
    """Single canonical exit-pass owner; no new writer, thread, or API budget."""
    codes = [str(p.get("code") or "").strip().zfill(6) for p in positions]
    enabled = (
        os.getenv("KR_DEFER_SELL_ACK_PROBES", "1") == "1"
        and getattr(engine, "_kr_fast_ack_settlement_enabled", False) is True
        and engine.env == "practice"
        and engine.STRATEGY_NAME == "pb1_pullback_close"
        and not engine.dry_run and engine.intended_live and not engine.force_block_live
        and engine.window_internal in {"morning", "day"}
        and len(codes) >= 2 and len(set(codes)) == len(codes)
        and all(len(code) == 6 and code.isascii() and code.isdigit()
                and int(code) > 0 and code != "122630" for code in codes)
        and getattr(engine, "_kr_exit_ack_probe_batch", None) is None
    )
    if not enabled:
        yield
        return
    pending: dict[str, dict] = {}
    engine._kr_exit_ack_probe_batch = (set(codes), pending)
    try:
        yield
    except BaseException:
        # The accepted order is already durable. No probe during exception
        # unwind; the existing exact collector/reconciler owns recovery.
        LOG.warning("[KR_LATENCY][SELL_ACK_BATCH_ABORT] pending=%s action=KEEP_DURABLE_ACK", len(pending))
        raise
    else:
        engine._kr_exit_ack_probe_batch = None
        for target in pending.values():
            try:
                left = float(remaining())
                if math.isnan(left) or left <= 5.0:
                    LOG.info("[KR_LATENCY][SELL_ACK_BATCH_DEFERRED] code=%s action=KEEP_DURABLE_ACK_LOW_BUDGET",
                             target["code"])
                    continue
                engine._try_kr_fast_ack_settlement(**target)
            except Exception:
                LOG.exception("[KR_LATENCY][SELL_ACK_BATCH_DEFERRED] code=%s action=KEEP_DURABLE_ACK",
                              target["code"])
    finally:
        engine._kr_exit_ack_probe_batch = None


def dispatch_sell_ack_probe(engine, *, code, kis_odno, client_key, expected_order_id,
                            persisted_order_id, cooldown_until, reconcile_required):
    """After exact ACK commit; keep synchronous behavior for unproven/risk cases."""
    target = {"code": code, "side": "SELL", "kis_odno": kis_odno, "client_key": client_key}
    batch = getattr(engine, "_kr_exit_ack_probe_batch", None)
    symbol = str(code or "").strip().zfill(6)
    odno = str(kis_odno or "").strip()
    if (batch is not None and symbol in batch[0]
            and expected_order_id and persisted_order_id
            and str(expected_order_id) == str(persisted_order_id)
            and client_key and odno.isascii() and odno.isdigit() and int(odno) > 0
            and not cooldown_until and not reconcile_required):
        pending = batch[1]
        if symbol not in pending:
            pending[symbol] = target
            LOG.info("[KR_LATENCY][SELL_ACK_PROBE_DEFERRED] code=%s action=AFTER_SERIAL_SELL_PASS", symbol)
            return
        if pending[symbol] == target:
            return
    engine._try_kr_fast_ack_settlement(**target)
