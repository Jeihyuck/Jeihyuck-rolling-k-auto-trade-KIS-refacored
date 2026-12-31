"""Isolated KR native protection owner on the exact shared audited scheduler.

The KR runtime remains sole policy/reservation authority. No live source,
minute generation, BUY policy or production deployment. Entry callers keep
the original independent lane, and KODEX is never routed through PB1.
"""
from dataclasses import asdict
from datetime import datetime
from hashlib import sha256
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity,exit_stage_for_reason
from trader.kr.pb1_stability import normalize_sell_reason_family
from trader.kr_price_utils import normalize_kr_etf_order_price
from .decision_events import Lane,ClockSource
from .decision_payload import encode
from .kr_session_runtime import IsolatedKRSessionRuntime
from .kr_pb1_native_proposal import kr_proof_digest
from .kr_infinite_protection import _json,ACTION as KODEX_FIRST,FINAL_ACTION as KODEX_FINAL,REASONS as KODEX_FIRST_REASONS
from .kr_tp_stage_ledger import STAGES,RUNNER_STAGES
from .isolated_us_session_driver import _IsolatedOwnedProtectionDriver


def _sha(s):
    return isinstance(s,str) and len(s)==64 and all(c in "0123456789abcdef" for c in s)


def _identity(row,claim,owner):
    """Exact existing semantic action+attempt lineage; historical, not SEND."""
    try:
        ident=SemanticActionIdentity(row["env"],row["account"],row["market"],row["epoch"],
            row["owner"],row["cycle"],row["action"],row["trade_date"],row["action_instance"])
        if (ident.env!="practice" or ident.market!="KR" or ident.account_id!=sha256(claim.scope.account.encode()).hexdigest()
                or ident.trading_epoch_id!=claim.scope.epoch or ident.strategy_owner!=owner
                or ident.trade_date!=claim.scope.trading_date or ident.action_key!=row["action_key"]
                or row["attempt_action"]!=ident.action_key or type(row["attempt_no"]) is not int or row["attempt_no"]<=0):
            return None
        return ident
    except (ValueError,TypeError,KeyError,AttributeError):return None


def _sell_semantics(p,ident,owner):
    # Bind the same original proposer stage and quantity geometry, not just
    # a coherent hash over arbitrary rewritten evidence.
    if (type(p["holding"]) is not int or type(p["orderable"]) is not int
            or type(p["qty"]) is not int or not 0<p["qty"]<=p["orderable"]<=p["holding"]):return False
    if owner=="PB1":
        if ident.action!=f'SELL:{normalize_sell_reason_family(p["reason"])}:{p["stage"]}':return False
        if p["stage"].startswith("KR_US_"):
            stage=p["stage"].removeprefix("KR_US_")
            return (stage in STAGES+RUNNER_STAGES and p["reason"]=="KR_TAKE_PROFIT_"+stage
                    and _sha(p["contract_sha"]) and _sha(p["stage_ledger_digest"]))
        return (p["reason"] in ("EXIT_HARD_STOP","KR_PB1_SOFT_STOP_3PCT")
                and p["stage"]==exit_stage_for_reason(p["reason"],requested_sell_qty=p["qty"],broker_qty_before=p["holding"])
                and p["contract_sha"] is None and p["stage_ledger_digest"] is None)
    if p["native_lifecycle"]!=ident.lifecycle_id or p["order_type"]!="MARKET" or p["contract_sha"] is not None or p["stage_ledger_digest"] is not None:return False
    if ident.action==KODEX_FIRST:
        return p["stage"]=="KR_INFINITE_INITIAL_EXIT" and p["reason"] in KODEX_FIRST_REASONS and "prior_exit_digest" not in p
    return (ident.action==KODEX_FINAL and p["stage"]=="KR_INFINITE_FINAL_EXIT" and p["reason"]=="TAKE_PROFIT_TP2"
            and p["qty"]==p["holding"] and _sha(p.get("prior_exit_digest")))


def _sell_link(row,claim,term,digest,owner):
    try:
        p=row["sell_proof"];ident=_identity(row,claim,owner)
        return (ident is not None and p["kind"]==("KR_PB1_NATIVE_PROTECTION_V2" if owner=="PB1" else "KR_INFINITE_NATIVE_PROTECTION_V1")
            and _sell_semantics(p,ident,owner)
            and p["action_key"]==ident.action_key==row["sell_action"]==row["sell_res_action"]
            and p["symbol"]==claim.item.event.symbol==row["sell_res_symbol"]
            and p["cycle"]==ident.lifecycle_id and isinstance(p["native_lifecycle"],str) and p["native_lifecycle"]
            and isinstance(p["portfolio_epoch"],str) and p["portfolio_epoch"] and _sha(p["policy_digest"])
            and p["event_id"]==claim.identity and p["event_digest"]==digest==row["sell_digest"]
            and kr_proof_digest(p)==row["sell_proof_digest"]
            and row["attempt_id"]==row["sell_attempt"]==row["sell_res_attempt"] and row["attempt_id"] is not None
            and row["attempt_client"]==row["sell_client"]==row["sell_res_client"]
            and type(p["qty"]) is int and p["qty"]>0 and p["qty"]==row["sell_qty"]==row["sell_res_qty"]==row["attempt_qty"]
            and row["target_qty"]>=p["qty"] and row["sell_res_market"]=="KR" and row["sell_res_account"]==ident.account_id
            and row["sell_res_term"]==term and p["order_type"] in ("MARKET","LIMIT")
            and datetime.fromisoformat(p["quote_deadline"])>=claim.item.event.observed_at)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def _buy_semantics(d,claim):
    if (type(d["holding"]) is not int or type(d["orderable"]) is not int
            or not 0<=d["orderable"]<=d["holding"] or type(d["unit_no"]) is not int or d["unit_no"]<=0
            or not all(type(d[x]) is int and d[x]>=0 for x in ("price_micros","fee_micros","available_micros","unit_budget_micros","remaining_capital_micros"))
            or d["price_micros"]<=0 or not all(_sha(d[x]) for x in ("cycle_digest","cash_digest","policy_digest"))
            or not isinstance(d["portfolio_epoch_id"],str) or not d["portfolio_epoch_id"]
            or d["native_reason"] not in ("NEW_CYCLE_BUY","RECOVERY_PROBE","ADAPTIVE_ADD_BUY")):return False
    q=claim.item.quote
    prices={normalize_kr_etf_order_price(float(p),side="BUY")[0]*1_000_000 for p in (q.last,q.ask) if p is not None}
    return (d["price_micros"] in prices and d["qty"]*d["price_micros"]<=min(d["unit_budget_micros"],d["remaining_capital_micros"])
            and d["qty"]*d["price_micros"]+d["fee_micros"]<=d["available_micros"])


def _buy_link(row,claim,term,digest):
    """Existing exact KODEX ADD reservation only; no fill or order inference."""
    try:
        p=row["buy_proof"];d=p["data"];ident=_identity(row,claim,"KR_INFINITE")
        return (ident is not None and p["kind"] in ("KR_INFINITE_NATIVE_ADD_V1","KR_INFINITE_NATIVE_ADD_V2")
            and kr_proof_digest(d)==p["digest"]==row["buy_evidence"]
            and d["identity"]==_json(asdict(ident)) and d["scope"]==_json(asdict(claim.scope))
            and _buy_semantics(d,claim)
            and d["symbol"]=="122630"==claim.item.event.symbol==row["buy_res_symbol"]
            and d["event_id"]==claim.identity and d["event_digest"]==digest==row["buy_digest"]
            and ident.action==f'BUY:KR_INFINITE:UNIT:{d["unit_no"]}' and d["trade_date"]==claim.scope.trading_date.isoformat()
            and ident.action_key==row["buy_action"]==row["buy_res_action"]
            and row["attempt_id"]==row["buy_attempt"]==row["buy_res_attempt"] and row["attempt_id"] is not None
            and row["attempt_client"]==row["buy_client"]==row["buy_res_client"]
            and type(d["qty"]) is int and d["qty"]>0 and d["qty"]==row["buy_qty"]==row["buy_res_qty"]==row["attempt_qty"]
            and row["target_qty"]==d["qty"] and row["buy_res_market"]=="KR" and row["buy_res_account"]==ident.account_id
            and row["buy_res_epoch"]==claim.scope.epoch and row["buy_res_term"]==term
            and row["buy_currency"]==row["buy_res_currency"]=="KRW"
            and d["price_micros"]==row["buy_price"]==row["buy_res_price"]
            and d["fee_micros"]==row["buy_fee"]==row["buy_res_fee"]
            and row["buy_res_amount"]==d["qty"]*d["price_micros"]+d["fee_micros"]
            and row["buy_res_amount"]<=d["available_micros"]
            and datetime.fromisoformat(d["quote_deadline"])>=claim.item.event.observed_at)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def exact_kr_completion(rt,claim,term):
    """Read-only exact linked native reservation diagnostic, never new authority.

    Current KR no-order rows also store blocked/unproven reasons and do not
    carry no canonical native evidence except a separately sealed ordinary
    PB1 threshold HOLD. Unverified outcomes remain explicitly unknown.
    """
    event=claim.item.event
    if (claim.scope!=rt._scope or claim.scope.market!="KR" or event.scope!=claim.scope
            or claim.lane not in (Lane.PB1_PROTECTION,Lane.INFINITE_PROTECTION)
            or event.source_id!="KR_WS_SHARED" or event.clock_source is not ClockSource.NATIVE_EXCHANGE
            or not _lane_matches_symbol(claim)):
        return "KR_EXACT_NATIVE_EVENT_UNPROVEN"
    ib=rt._inbox;e=ib.events;g=rt._gateway;a=g.actions;t=g.attempts
    s=rt._sell.outcomes;b=rt._buy.outcomes;r=g.reservations;br=rt._cash_gate.reserved
    body,digest=encode(claim.item)
    with ib.engine.connect() as db:
        row=db.execute(sa.select(e.c.state,e.c.no_order_reason,
            e.c.coverage_proof,e.c.coverage_digest,
            s.c.identity.label("sell_event"),s.c.digest.label("sell_digest"),s.c.action_key.label("sell_action"),
            s.c.qty.label("sell_qty"),s.c.attempt_id.label("sell_attempt"),s.c.client_key.label("sell_client"),
            s.c.native_kr_proof.label("sell_proof"),s.c.native_kr_proof_digest.label("sell_proof_digest"),
            r.c.attempt_id.label("sell_res_attempt"),r.c.action_key.label("sell_res_action"),r.c.requested.label("sell_res_qty"),
            r.c.client_key.label("sell_res_client"),r.c.market.label("sell_res_market"),r.c.account.label("sell_res_account"),
            r.c.symbol.label("sell_res_symbol"),r.c.writer_term.label("sell_res_term"),
            b.c.identity.label("buy_event"),b.c.digest.label("buy_digest"),b.c.native_evidence.label("buy_evidence"),
            b.c.action_key.label("buy_action"),b.c.attempt_id.label("buy_attempt"),b.c.client_key.label("buy_client"),
            b.c.qty.label("buy_qty"),b.c.price_micros.label("buy_price"),b.c.fee_micros.label("buy_fee"),b.c.currency.label("buy_currency"),
            br.c.attempt_id.label("buy_res_attempt"),br.c.action_key.label("buy_res_action"),br.c.client_key.label("buy_res_client"),
            br.c.market.label("buy_res_market"),br.c.account.label("buy_res_account"),br.c.epoch.label("buy_res_epoch"),
            br.c.symbol.label("buy_res_symbol"),br.c.writer_term.label("buy_res_term"),br.c.qty.label("buy_res_qty"),
            br.c.price_micros.label("buy_res_price"),br.c.fee_micros.label("buy_res_fee"),br.c.currency.label("buy_res_currency"),
            br.c.reserved_micros.label("buy_res_amount"),br.c.native_infinite_buy_proof.label("buy_proof"),
            t.c.attempt_id,t.c.action_key.label("attempt_action"),t.c.client_order_key.label("attempt_client"),
            t.c.requested_qty.label("attempt_qty"),t.c.attempt_no,
            a.c.action_key,a.c.env,a.c.account_id.label("account"),a.c.market,a.c.trading_epoch_id.label("epoch"),
            a.c.strategy_owner.label("owner"),a.c.lifecycle_id.label("cycle"),a.c.action,a.c.action_instance,a.c.trade_date,a.c.target_qty
            ).select_from(e.outerjoin(s,s.c.identity==e.c.identity).outerjoin(b,b.c.identity==e.c.identity)
                .outerjoin(r,r.c.attempt_id==s.c.attempt_id).outerjoin(br,br.c.attempt_id==b.c.attempt_id)
                .outerjoin(t,t.c.attempt_id==sa.func.coalesce(s.c.attempt_id,b.c.attempt_id)).outerjoin(a,a.c.action_key==t.c.action_key)
            ).where(e.c.identity==claim.identity,e.c.lane_key==ib.key(claim.scope,claim.lane),e.c.symbol==event.symbol,
                e.c.payload==body,e.c.digest==digest)).mappings().one_or_none()
    if row is None:return "KR_EXACT_EVENT_UNPROVEN"
    if row["state"]=="NO_ORDER":
        if row["sell_event"] is not None or row["buy_event"] is not None:return "KR_CONFLICTING_DECISION_HEALTH_UNVERIFIED"
        reason=row["no_order_reason"]
        if claim.lane is Lane.PB1_PROTECTION:
            from .kr_native_hold_health import valid_native_threshold_hold,HEALTH
            if valid_native_threshold_hold(row["coverage_proof"],row["coverage_digest"],claim,term,reason,digest):return HEALTH
        if reason in ("KR_NATIVE_PROTECTION_NOT_TRIGGERED","KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED","KR_INF_NATIVE_PRICE_WAIT_BOTH"):
            return "KR_NO_ORDER_HEALTH_UNVERIFIED:"+reason
        return "KR_BLOCKED_OR_UNPROVEN_DECISION"
    if row["state"]!="DONE":return "CLAIM_UNRESOLVED"
    if row["sell_event"] is not None and row["buy_event"] is None:
        owner="PB1" if claim.lane is Lane.PB1_PROTECTION else "KR_INFINITE"
        if _sell_link(row,claim,term,digest,owner):return "EXACT_SELL_RESERVATION_LINK"
    if row["buy_event"] is not None and row["sell_event"] is None and claim.lane is Lane.INFINITE_PROTECTION:
        if _buy_link(row,claim,term,digest):return "EXACT_DEDICATED_BUY_RESERVATION_LINK"
    return "KR_DONE_WITHOUT_EXACT_NATIVE_LINK"


def _lane_matches_symbol(claim):
    symbol=claim.item.event.symbol
    return ((symbol=="122630" and claim.lane is Lane.INFINITE_PROTECTION)
            or (symbol!="122630" and claim.lane is Lane.PB1_PROTECTION))


class IsolatedKRSessionDriver(_IsolatedOwnedProtectionDriver):
    """Exact KR owner; shared pacing, stop, source and receipt health fences."""
    _runtime_type=IsolatedKRSessionRuntime
    _market="KR"
    _dedicated_symbol="122630"
    _additional_completion_health=frozenset({"CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED"})
    _urgent_expected=frozenset({"holdings","position","native_tick_id","native_price_field",
        "max_quote_age","verified_quote_owner","verified_native_policy","order_type"})

    def _protection_gate(self):return self._rt._protection
    def _source_clock(self):return self._rt._protection.clock()

    def _claim_urgent(self,symbol,inputs):
        return self._bridge.claim_urgent_native_kr_hard_stop(symbol,term=self._term,**inputs)

    def _exact_completion(self,claim):
        return exact_kr_completion(self._rt,claim,self._term)
