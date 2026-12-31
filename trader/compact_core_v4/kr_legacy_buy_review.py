"""Read-only legacy KR PB1 BUY replay review (#486), not an import path.

Source adapters must attest complete, consistent legacy DB and original KIS
book snapshots. A result only describes an already-applied original order.
No database connection, claim release, reclassification, cost correction,
new fill, or trading authority. Unproven histories remain review-required.
"""
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
from hashlib import sha256
import json
from zoneinfo import ZoneInfo

from .decision_events import Scope
from .kr_buy_native_amount import native_kr_buy_observation
from .kr_sell_native_amount import _exact_decimal, _order_no
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict


def _digest(value):
    return sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()


def _entry_hash(request):
    # Native legacy kr_buy_entry_contract_v1 payload, JSON fields only.
    return _digest({key:request.get(key) for key in (
        "entry_exit_plan","pre_order_holding_qty","requested_qty","submitted_qty","balance_snapshot_id",
        "client_order_key","position_cycle_id","portfolio_epoch_id","trading_epoch_id")})


@dataclass(frozen=True)
class LegacyBuySnapshot:
    scope: Scope
    portfolio_epoch: str
    verified_complete: bool
    orders: tuple[dict,...]
    fills: tuple[dict,...]
    positions: tuple[dict,...]
    trading_epoch: dict
    portfolio: dict
    digest: str


def legacy_snapshot_digest(snapshot):
    return _digest([snapshot.orders,snapshot.fills,snapshot.positions,snapshot.trading_epoch,snapshot.portfolio])


@dataclass(frozen=True)
class LegacyBuyReview:
    state: str
    reason: str
    quantity: int=0
    notional: Decimal=Decimal(0)
    fee: Decimal=Decimal(0)
    tax: Decimal=Decimal(0)


def _display_matches(price, derived):
    p=_exact_decimal(price)
    if p<=0:return False
    unit=Decimal(1).scaleb(min(0,p.normalize().as_tuple().exponent))
    return p in (derived,Decimal(str(float(derived))),derived.quantize(unit,rounding=ROUND_DOWN),
                 derived.quantize(unit,rounding=ROUND_HALF_UP))


def review_legacy_kr_buy(*,scope,identity,symbol,order_id,client_key,broker_order_no,requested_qty,book,snapshot):
    def fail(reason):return LegacyBuyReview("REVIEW_REQUIRED",reason)
    try:
        if (not isinstance(scope,Scope) or scope.market!="KR" or not isinstance(identity,SemanticActionIdentity)
                or identity.account_id!=sha256(scope.account.encode()).hexdigest()
                or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
                or "unknown" in scope.account.split(":")
                or not isinstance(snapshot,LegacyBuySnapshot) or snapshot.scope!=scope
                or snapshot.verified_complete is not True or snapshot.digest!=legacy_snapshot_digest(snapshot)
                or not isinstance(snapshot.portfolio_epoch,str) or not snapshot.portfolio_epoch):
            return fail("LEGACY_SCOPE_OR_SNAPSHOT_UNPROVEN")
        if not all(isinstance(rows,tuple) and all(isinstance(r,dict) for r in rows)
                   for rows in (snapshot.orders,snapshot.fills,snapshot.positions)):
            return fail("LEGACY_SCOPE_OR_SNAPSHOT_UNPROVEN")
        common=dict(env="practice",account_id=scope.account,status="ACTIVE")
        if (any(snapshot.trading_epoch.get(k)!=v for k,v in (common|dict(trading_epoch_id=scope.epoch)).items())
                or any(snapshot.portfolio.get(k)!=v for k,v in (common|dict(trading_epoch_id=scope.epoch,
                    portfolio_epoch_id=snapshot.portfolio_epoch,strategy="pb1_pullback_close")).items())):
            return fail("LEGACY_EPOCH_OWNERSHIP_UNPROVEN")
        obs=native_kr_buy_observation(identity=identity,symbol=symbol,attempt_id=order_id,
             client_key=client_key,broker_order_no=broker_order_no,requested_qty=requested_qty,book=book)
        qty,amount=obs.cumulative_qty,obs.cumulative_notional
        original=next(r for r in book.rows if _order_no(r.get("odno"))==broker_order_no)
        # Restrict first migration slice to one terminal, fully applied BUY.
        # No partial/cancel, pyramid, or closing position inference.
        if qty!=requested_qty:return fail("LEGACY_NOT_FULLY_FILLED")
        orders=[r for r in snapshot.orders if r.get("order_id")==order_id or r.get("kis_odno")==broker_order_no
                or r.get("broker_order_id")==broker_order_no]
        if len(orders)!=1:return fail("LEGACY_ORDER_NOT_UNIQUE")
        o=orders[0]
        fields=dict(order_id=order_id,env="practice",code=symbol,market=o.get("market"),side="BUY",kis_odno=broker_order_no,
            trading_epoch_id=scope.epoch,portfolio_epoch_id=snapshot.portfolio_epoch,position_cycle_id=identity.lifecycle_id)
        if (o.get("market") not in ("KOSPI","KOSDAQ") or any(o.get(k)!=v for k,v in fields.items()) or o.get("broker_order_id")!=broker_order_no
                or o.get("strategy")!="pb1_pullback_close" or o.get("status")!="FILLED"
                or _exact_decimal(o.get("qty"))!=qty or o.get("client_order_key")!=client_key):
            return fail("LEGACY_ORDER_IDENTITY_UNPROVEN")
        at=datetime.fromisoformat(o["submitted_at"].replace("Z","+00:00"))
        if at.tzinfo is None or at.astimezone(ZoneInfo("Asia/Seoul")).date()!=scope.trading_date:
            return fail("LEGACY_ORIGINAL_DATE_UNPROVEN")
        req=o["request_json"];ack=o["response_json"]
        contract=_entry_hash(req)
        plan=req["entry_exit_plan"]
        if (req.get("entry_contract_version")!="kr_buy_entry_contract_v1" or req.get("entry_contract_sha256")!=contract
                or req.get("strategy_owner")!="PB1" or not isinstance(plan,dict) or not plan
                or req.get("client_order_key")!=client_key or req.get("position_cycle_id")!=identity.lifecycle_id
                or req.get("portfolio_epoch_id")!=snapshot.portfolio_epoch or req.get("trading_epoch_id")!=scope.epoch
                or _exact_decimal(req.get("pre_order_holding_qty"))!=0
                or _exact_decimal(req.get("requested_qty"))!=qty or _exact_decimal(req.get("submitted_qty"))!=qty
                or ack.get("_kr_buy_entry_contract",{}).get("entry_contract_sha256")!=contract):
            return fail("LEGACY_ENTRY_CONTRACT_UNPROVEN")
        fill_id=f"KR_KIS_CUM:{identity.account_id}:{scope.trading_date:%Y%m%d}:{broker_order_no}:{symbol}:BUY"
        derived=amount/Decimal(qty)
        if ("broker_cumulative_evidence_type" not in ack or ack["broker_cumulative_evidence_type"] is not None
                or ack.get("applied_broker_fill_ids")!=[fill_id] or _exact_decimal(ack.get("confirmed_fill_qty"))!=qty
                or _exact_decimal(ack.get("confirmed_fill_notional"))!=amount
                or _exact_decimal(ack.get("confirmed_fill_price")) not in (derived,Decimal(str(float(derived))))):
            return fail("LEGACY_ORDER_WATERMARK_CONFLICT")
        fills=[r for r in snapshot.fills if r.get("order_id")==order_id or r.get("broker_fill_id")==fill_id
               or r.get("trade_id")==fill_id or r.get("kis_odno")==broker_order_no]
        if len(fills)!=1:return fail("LEGACY_FILL_NOT_UNIQUE")
        f=fills[0];meta=f["fill_meta_json"];raw=f["raw_json"]["kis_response"]
        if (any(f.get(k)!=v for k,v in fields.items()) or f.get("broker_fill_id")!=fill_id or f.get("trade_id")!=fill_id
                or meta.get("evidence_kind")!="KIS_ORDER_CUMULATIVE_EXECUTION"
                or meta.get("fill_source")!="daily_ccld_order_cumulative" or _exact_decimal(f.get("qty"))!=qty
                or raw.get("odno")!=broker_order_no or raw.get("pdno")!=symbol or raw.get("sll_buy_dvsn_cd")!="02"
                or raw.get("ord_dt")!=scope.trading_date.strftime("%Y%m%d") or raw.get("ord_tmd")!=original.get("ord_tmd")
                or _exact_decimal(raw.get("tot_ccld_qty"))!=qty or _exact_decimal(raw.get("tot_ccld_amt"))!=amount
                or not _display_matches(raw.get("avg_prvs"),derived) or not _display_matches(f.get("price"),derived)):
            return fail("LEGACY_FILL_PROOF_CONFLICT")
        fee,tax=_exact_decimal(f.get("fee")),_exact_decimal(f.get("tax"))
        positions=[p for p in snapshot.positions if p.get("position_cycle_id")==identity.lifecycle_id]
        if len(positions)!=1:return fail("LEGACY_POSITION_NOT_UNIQUE")
        position=positions[0];entry=position["entry_meta_json"]
        if (any(position.get(k)!=fields[k] for k in ("env","code","market","trading_epoch_id","portfolio_epoch_id","position_cycle_id"))
                or position.get("strategy")!="pb1_pullback_close" or position.get("position_origin")!="SYSTEM"
                or entry.get("entry_contract_sha256")!=contract or entry.get("entry_exit_plan_sha256")!=_digest(plan)
                or entry.get("source_buy_order_id")!=order_id or position.get("entry_exit_plan_json")!=plan):
            return fail("LEGACY_POSITION_CONTRACT_UNPROVEN")
        applied=entry["broker_truth_buy_applied_orders"][order_id]
        if any(_exact_decimal(applied.get(k))!=v for k,v in dict(qty=qty,notional=amount,fee=fee,tax=tax).items()):
            return fail("LEGACY_POSITION_WATERMARK_CONFLICT")
        # A current holding may have been partially sold; this audit does
        # not use current quantity as evidence of the original fill.
        return LegacyBuyReview("ALREADY_APPLIED_READ_ONLY","ORIGINAL_AND_LEGACY_WATERMARK_MATCH",qty,amount,fee,tax)
    except (ValueError,TypeError,KeyError,AttributeError,InvalidOperation,OverflowError,SettlementConflict):
        return fail("LEGACY_EVIDENCE_UNPROVEN")
