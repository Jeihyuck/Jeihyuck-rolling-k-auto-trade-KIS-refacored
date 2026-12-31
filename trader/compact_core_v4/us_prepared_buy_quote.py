"""Independent current native US prepared BUY quote proof, isolated only.

The original strategy's completed bars, timing and exact requested limit stay
immutable. The actual bound publisher is reread at reservation, arm and
immediately before fake I/O, without another KIS request or order authority.
An expired or changed-generation proof cannot release a prior cash claim.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import hashlib
import json
import math

import sqlalchemy as sa

from .decision_events import ClockSource,Lane
from .decision_payload import _dump,_event,_scope,decode,event_identity
from .buy_cash_gate import _micros,IsolatedSlotAdmission
from .buy_risk_preio import valid_risk_proof
from .us_entry_advisory import evaluate_us_entry_advisory
from trader.us.entry_timing.opportunity import select_us_executable_buy_price

QUOTE_AGE=timedelta(seconds=5)
DENIED="US_PREPARED_NATIVE_BUY_QUOTE_UNPROVEN"


class PreparedUSBuyQuoteUnproven(RuntimeError):
    """Rollback an uncommitted reservation only; never retire a prior order."""


def _hash(text):return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _owner(owner):
    return dict(owner_id=owner.owner_id,term=owner.term,generation=owner.generation)


def _aware(at):return isinstance(at,datetime) and at.tzinfo is not None and at.utcoffset() is not None


def _link(*,identity,attempt_id,client_key,qty,price_micros,fee_micros,currency,writer_term,
          cash_snapshot_id,custody_snapshot_id,slot_digest,symbol):
    return dict(action_key=identity.action_key,account=identity.account_id,epoch=identity.trading_epoch_id,
        date=identity.trade_date.isoformat(),owner=identity.strategy_owner,lifecycle=identity.lifecycle_id,
        market=identity.market,env=identity.env,action=identity.action,attempt_id=attempt_id,client_key=client_key,
        qty=qty,price_micros=price_micros,fee_micros=fee_micros,currency=currency,writer_term=writer_term,
        cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,slot_digest=slot_digest,symbol=symbol)


@dataclass(frozen=True)
class PreparedUSBuyQuoteProof:
    payload:str
    digest:str
    item:object


@dataclass(frozen=True)
class PreparedUSBuyQuoteCheck:
    payload:str
    digest:str
    checked_at:datetime


class IsolatedPreparedUSBuyQuoteGate:
    def __init__(self,runtime):
        self.runtime=runtime

    def _current(self,symbol,max_age,coverage_events=()):
        started=self.runtime._gate.clock();age=min(QUOTE_AGE,max_age)
        native=self.runtime._native_quote_fence.read_current_bound_observation(symbol,now=started,
            max_source_age=age,max_observed_age=age,require_two_sided=True,require_exchange_clock=True,
            coverage_events=coverage_events)
        if native is None:return None
        owner,quote=native
        # The publisher locks/read can take time. Its pre-read age check is not
        # permission to reuse that old clock for the actual order boundary.
        now=self.runtime._gate.clock()
        if not all(_aware(x) for x in (started,now,quote.event.source_at,quote.event.observed_at)):return None
        before,after,source,receipt=(x.astimezone(timezone.utc) for x in
            (started,now,quote.event.source_at,quote.event.observed_at))
        if after<before or not source<=receipt<=after or after-source>age or after-receipt>age:return None
        if (quote.event.source_id!="US_WS_COLLECTOR" or quote.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                or quote.last is None or not quote.has_two_sided_quote or quote.event.generation!=owner.generation):
            return None
        return owner,quote,now

    def freeze(self,claim,*,quote,timing,max_quote_age,reservation):
        """Caller-supplied strategy input must match an actual publisher read.

        This produces evidence only. The writer transaction must recheck the
        current bound quote and exact geometry before committing cash.
        """
        try:
            ident=reservation["identity"];admission=reservation["_slot_admission"]
            if (ident.market!="US" or ident.env!="practice" or ident.strategy_owner!="US_STANDARD"
                    or not isinstance(admission,IsolatedSlotAdmission) or admission.scope!=claim.scope
                    or not isinstance(max_quote_age,timedelta) or max_quote_age<=timedelta(0)):
                return None
            current=self._current(claim.item.event.symbol,max_quote_age)
            if current is None or current[1]!=quote:return None
            owner,actual,now=current
            t=json.loads(timing)
            if (not isinstance(t,list) or len(t)!=13 or t[0]!="US_NATIVE_TIMING_V1"
                    or t[2]!=_event(actual.event) or t[3:6]!=[str(actual.last),str(actual.bid),str(actual.ask)]
                    or t[10]!=str(max_quote_age) or datetime.fromisoformat(t[6])>now):return None
            data=dict(kind="US_PREPARED_NATIVE_BUY_V1",timing=t,max_quote_age_seconds=max_quote_age.total_seconds(),
                owner=_owner(owner),link=_link(identity=ident,attempt_id=reservation["attempt_id"],
                    client_key=reservation["client_order_key"],qty=reservation["qty"],
                    price_micros=_micros(reservation["limit_price"],"USD"),fee_micros=_micros(reservation["fee_buffer"],"USD"),
                    currency=reservation["currency"],writer_term=reservation["writer_term"],cash_snapshot_id=reservation["cash_snapshot_id"],
                    custody_snapshot_id=reservation["custody_snapshot_id"],slot_digest=admission.digest,symbol=claim.item.event.symbol))
            raw=_dump(data)
            return PreparedUSBuyQuoteProof(raw,_hash(raw),claim.item)
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,OverflowError):return None

    @staticmethod
    def _read(proof):
        if not isinstance(proof,PreparedUSBuyQuoteProof) or not isinstance(proof.payload,str) or _hash(proof.payload)!=proof.digest:return None
        try:
            data=json.loads(proof.payload);t=data["timing"]
            age=data["max_quote_age_seconds"]
            if (set(data)!={"kind","timing","max_quote_age_seconds","owner","link"}
                    or data["kind"]!="US_PREPARED_NATIVE_BUY_V1" or not isinstance(t,list) or len(t)!=13
                    or t[0]!="US_NATIVE_TIMING_V1" or type(age) not in (int,float) or not math.isfinite(age) or age<=0
                    or str(timedelta(seconds=age))!=t[10]
                    or type(data["owner"]) is not dict or set(data["owner"])!={"owner_id","term","generation"}
                    or type(data["owner"]["term"]) is not int or data["owner"]["term"]<1
                    or any(not isinstance(data["owner"][k],str) or not data["owner"][k] for k in ("owner_id","generation"))):
                return None
            event=t[2]
            if (not isinstance(event,list) or len(event)!=9 or event[0]!=_scope(proof.item.event.scope)
                    or event[1]!=proof.item.event.symbol or event[2]!="QUOTE" or event[3]!="US_WS_COLLECTOR"
                    or event[4]!=data["owner"]["generation"] or type(event[5]) is not int or event[5]<0
                    or event[8]!=ClockSource.NATIVE_EXCHANGE.value):
                return None
            source,receipt,decision=map(datetime.fromisoformat,(event[6],event[7],t[6]))
            limit=min(QUOTE_AGE,timedelta(seconds=age))
            if (not all(_aware(x) for x in (source,receipt,decision)) or not source<=receipt<=decision
                    or decision-source>limit or decision-receipt>limit
                    or source.astimezone(ZoneInfo("America/New_York")).date()!=proof.item.event.scope.trading_date):return None
            last,bid,ask=map(Decimal,t[3:6])
            if (not all(x.is_finite() and x>0 for x in (last,bid,ask)) or bid>ask
                    or not isinstance(t[12],dict) or t[12].get("state")!="READY" or t[12].get("broker_authorized") is not False):
                return None
            return data
        except (ValueError,TypeError,KeyError,ArithmeticError,OverflowError):return None

    def matches_reservation(self,proof,claim,*,identity,attempt_id,client_key,qty,price_micros,fee_micros,currency,
                            writer_term,cash_snapshot_id,custody_snapshot_id,slot_admission,native_evidence,event_digest):
        try:
            data=self._read(proof)
            if (data is None or proof.item!=claim.item or not isinstance(slot_admission,IsolatedSlotAdmission)
                    or slot_admission.scope!=claim.scope or data["timing"][1]!=event_digest
                    or _hash(_dump(data["timing"]))!=native_evidence):return False
            exact=_link(identity=identity,attempt_id=attempt_id,client_key=client_key,qty=qty,
                price_micros=price_micros,fee_micros=fee_micros,currency=currency,writer_term=writer_term,
                cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,slot_digest=slot_admission.digest,
                symbol=claim.item.event.symbol)
            return (data["link"]==exact and all(type(data["link"].get(k)) is int for k in
                ("qty","price_micros","fee_micros","writer_term")))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def linked(self,c,p,reservation):
        """Under the same writer, read exact persisted original policy proof."""
        rt=self.runtime;o,e=rt._buy.outcomes,rt._inbox.events
        row=c.execute(sa.select(o,e.c.payload.label("event_payload"),e.c.digest.label("event_digest"),
            e.c.symbol.label("event_symbol")).select_from(o.join(e,e.c.identity==o.c.identity)).where(
            o.c.attempt_id==p.attempt_id,o.c.action_key==p.identity.action_key,
            e.c.state=="DONE",e.c.digest==o.c.digest,e.c.symbol==p.symbol)).mappings().one_or_none()
        if row is None:return None
        try:
            item=decode(row["event_payload"],row["event_digest"])
            proof=PreparedUSBuyQuoteProof(row["native_us_buy_proof"],row["native_us_buy_digest"],item)
            data=self._read(proof)
            if (data is None or item.lane is not Lane.ENTRY or item.event.scope!=p.scope
                    or item.event.symbol!=p.symbol or event_identity(item)!=row["identity"]
                    or data["timing"][1]!=row["digest"] or _hash(_dump(data["timing"]))!=row["native_evidence"]
                    or p.us_buy_quote_digest is not None and p.us_buy_quote_digest!=proof.digest
                    or p.risk_proof is None):
                return None
            expected=_link(identity=p.identity,attempt_id=p.attempt_id,client_key=reservation["client_key"],
                qty=reservation["qty"],price_micros=reservation["price_micros"],fee_micros=reservation["fee_micros"],
                currency=reservation["currency"],writer_term=p.writer_term,cash_snapshot_id=p.cash_snapshot_id,
                custody_snapshot_id=p.custody_snapshot_id,slot_digest=p.risk_proof.admission.digest,symbol=p.symbol)
            if (data["link"]!=expected or any(type(data["link"].get(k)) is not int for k in ("qty","price_micros","fee_micros","writer_term"))
                    or any(row[k]!=expected[k] for k in ("qty","price_micros","fee_micros","currency","client_key"))):
                return None
            return proof
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):return None

    def live(self,proof,risk_proof=None,armed_at=None):
        """Re-evaluate original native geometry on the actual current quote.

        A same-generation fresh update may authorize the *same* original
        limit, never reprice, requantify or make an unproven BUY eligible.
        """
        try:
            data=self._read(proof)
            if data is None:return False
            t=data["timing"];link=data["link"];age=timedelta(seconds=data["max_quote_age_seconds"])
            current=self._current(link["symbol"],age)
            if current is None:return False
            owner,quote,now=current
            if _owner(owner)!=data["owner"]:return False
            # Native policy stays the original completed bars/strategy/caps.
            d=evaluate_us_entry_advisory(proof.item,quote=quote,now=now,style=t[7],prep=t[8],
                thresholds=t[9],verified_quote_owner=True,max_quote_age=min(age,QUOTE_AGE))
            if d["state"]!="READY" or d["broker_authorized"] is not False:return False
            limit=Decimal(link["price_micros"])/Decimal(1_000_000)
            price,reason=select_us_executable_buy_price(requested_limit=limit,raw_cap=d["max_entry_price"],
                fresh_ask=quote.ask,stop_reference=d["structural_stop_reference"],target_reference=d["structural_target_reference"],
                min_rr=t[9]["min_rr"],max_stop_distance=t[9]["max_stop_distance"])
            if reason!="EXECUTABLE_PRICE_VALID" or Decimal(str(price))!=limit:return False
            # Final independent read, not just a generation membership bit or
            # a pre-computation timestamp. A price update during computation
            # may be evaluated again by the caller; this permit doesn't guess.
            latest=self._current(link["symbol"],age)
            if latest is None or latest[:2]!=current[:2] or latest[2]<now:return False
            if risk_proof is not None and not valid_risk_proof(risk_proof,proof.item.event.scope,latest[2]):return False
            if armed_at is not None and latest[2]<armed_at:return False
            checked=_dump(dict(kind="US_PREPARED_BUY_CURRENT_QUOTE_V1",original_proof=proof.digest,
                owner=_owner(owner),quote=[_event(quote.event),str(quote.last),str(quote.bid),str(quote.ask)],
                checked_at=latest[2].isoformat(),geometry_sha256=d["evidence_sha256"],limit_micros=link["price_micros"],
                risk_digest=None if risk_proof is None else risk_proof.digest()))
            return PreparedUSBuyQuoteCheck(checked,_hash(checked),latest[2])
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):return False

    def still_current(self,check,proof,risk_proof=None,armed_at=None,coverage=None):
        """Last lightweight publisher read after the final protection DB read.

        Do not recompute bars/geometry after the protection priority fence.
        Any changed quote requires a new decision, never a blind reprice.
        """
        try:
            if not isinstance(check,PreparedUSBuyQuoteCheck) or _hash(check.payload)!=check.digest:return False
            d=json.loads(check.payload);data=self._read(proof)
            if data is None or d["original_proof"]!=proof.digest:return False
            link=data["link"];age=timedelta(seconds=data["max_quote_age_seconds"])
            latest=self._current(link["symbol"],age,coverage.events if coverage is not None else ())
            if latest is None:return False
            owner,quote,now=latest
            if (_owner(owner)!=d["owner"] or _owner(owner)!=data["owner"]
                    or d["quote"]!=[_event(quote.event),str(quote.last),str(quote.bid),str(quote.ask)]
                    or now<datetime.fromisoformat(d["checked_at"])):return False
            if risk_proof is not None and (d["risk_digest"]!=risk_proof.digest()
                    or not valid_risk_proof(risk_proof,proof.item.event.scope,now)):return False
            if armed_at is not None and now<armed_at:return False
            final=_dump(d|{"checked_at":now.isoformat()})
            return PreparedUSBuyQuoteCheck(final,_hash(final),now)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):return False

    @staticmethod
    def valid_arm_check(p,journal):
        """Bind the original actual arm check to the single-use permit."""
        try:
            raw=journal["us_buy_arm_evidence"];digest=journal["us_buy_arm_digest"]
            if (not isinstance(raw,str) or _hash(raw)!=digest or digest!=p.us_buy_arm_quote_digest
                    or p.us_buy_quote_digest is None):return False
            d=json.loads(raw)
            return (d.get("kind")=="US_PREPARED_BUY_CURRENT_QUOTE_V1"
                and d.get("original_proof")==p.us_buy_quote_digest and p.risk_proof is not None
                and d.get("risk_digest")==p.risk_proof.digest()
                and d.get("limit_micros")==p.risk_proof.price_micros)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
