"""Offline staging candidate for one confirmed paper-stop remainder."""
import hashlib
import json
from typing import NamedTuple

class Selection(NamedTuple):
    key: str | None
    blocked: bool

def choose_remainder_key(*, env, strategy, stage, symbol, account_scope,
                         cycle, epoch, rows, qty, holding, sellable):
    if (env, strategy, stage) != ("practice","pb1_pullback_close","FULL_EXIT"):
        return Selection(None, False)
    partials = [r for r in rows if r.get("strategy") == strategy and
                str(r.get("code","")).zfill(6) == symbol and
                r.get("stage") == "KR_PAPER_SOFT_STOP_PARTIAL_1"]
    if not partials:
        return Selection(None, False)
    if not all(isinstance(x,str) and x.strip() for x in (account_scope,cycle,epoch)):
        return Selection(None, True)
    if any(not r.get("position_cycle_id") or not r.get("trading_epoch_id") for r in partials):
        return Selection(None, True)
    matching = [r for r in partials if (r["position_cycle_id"],r["trading_epoch_id"]) == (cycle,epoch)]
    if not matching:
        return Selection(None, False)
    if len(matching) != 1:
        return Selection(None, True)
    prior = matching[0]
    if prior.get("status") != "FILLED" or not (prior.get("kis_odno") or prior.get("broker_order_id")):
        return Selection(None, True)
    raw = prior.get("request_json")
    try:
        meta = json.loads(raw) if isinstance(raw,str) else raw
        if not isinstance(meta,dict) or meta.get("strategy_owner") not in ("PB1","KR_STANDARD"):
            return Selection(None,True)
        before, sent = int(meta["pre_order_holding_qty"]),int(meta["submitted_qty"])
        if not (0 < sent < before and int(prior["qty"]) == sent and
                0 < qty == holding == sellable == before - sent):
            return Selection(None,True)
    except (KeyError,TypeError,ValueError,OverflowError):
        return Selection(None,True)
    prefix = "kr-paper-stop-final:"
    existing_keys = [str(r.get("client_order_key") or "") for r in rows
                 if r.get("position_cycle_id") == cycle and r.get("trading_epoch_id") == epoch
                 and r.get("stage") == "FULL_EXIT"]
    if any(not key.startswith(prefix) for key in existing_keys):
        return Selection(None,True)
    payload = json.dumps([env,account_scope,strategy,symbol,cycle,epoch,stage],
                         separators=(",", ":")).encode()
    return Selection(prefix + hashlib.sha256(payload).hexdigest(),False)
