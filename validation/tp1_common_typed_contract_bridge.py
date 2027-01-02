"""Validation-only shared typed TP1 BUY enrollment bridge.

This is an instrumentation fixture and historical read, not a production
entry/exit adapter. Market-specific builders and retained verifiers are
provided by separate strategy artifacts. Native evaluator proof preimage is
captured exactly inside the same one original invocation, not reconstructed
from the current holding or an opaque self-hash. Selected typed enrollment
requires NATIVE_EXCHANGE-shaped input; no proxy clock can be upgraded.
"""
from contextlib import ExitStack,contextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
from unittest.mock import patch

import sqlalchemy as sa
import trader.compact_core_v4.buy_decision_handoff as buy_handoff_module
from trader.compact_core_v4.decision_events import ClockSource,Lane,EventKind
from trader.compact_core_v4.decision_payload import encode,decode,event_identity,_load_event,_event
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.kr_ack_evidence import _digest as kr_digest,freeze_buy_intent
from trader.compact_core_v4.kr_buy_native_amount import verify_linked_native_buy_book
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest_fn
from trader.compact_core_v4.buy_settlement_inbox import buy_receipt_body
from trader.compact_core_v4.original_ack_identity import original_ack_for_observation,receipt_ack_matches,receipt_order_identity
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,ExactKRCumulativeBuyObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from tp1_native_buy_enrollment_probe import FixtureEnrollmentProbe,identity_body,key,dump,dg,is_sha,check


def _text(v):
    return type(v) is str and 0<len(v)<=256 and v==v.strip()


def _hash_text(v):
    return sha256(v.encode("utf-8")).hexdigest()


def _parse(v):
    def unique(pairs):
        out={}
        for k,x in pairs:
            if k in out:raise ValueError("duplicate JSON key")
            out[k]=x
        return out
    return json.loads(v,object_pairs_hook=unique)


def _decimal(v):
    if type(v) is not str:raise ValueError("original decimal text required")
    return Decimal(v)


def _age_us(value):
    if type(value) is not timedelta or value<=timedelta(0) or value>timedelta(seconds=60):
        raise ValueError("bounded actual original quote age")
    return (value.days*86400+value.seconds)*1_000_000+value.microseconds


def _preimage(raw,*,market,event_digest,quote,style,now,max_quote_age,native_digest):
    """Exact original evaluator serialized list, never synthesized evidence."""
    check(type(raw) is str and 0<len(raw)<=131072 and is_sha(native_digest) and _hash_text(raw)==native_digest,
          "native evidence preimage hash")
    data=_parse(raw)
    kind="KR_NATIVE_WS_TIMING_V2" if market=="KR" else "US_NATIVE_TIMING_V1"
    age_index=13 if market=="KR" else 10
    check(type(data) is list and len(data)==(17 if market=="KR" else 13)
           and data[:8]==[kind,event_digest,_event(quote.event),str(quote.last),str(quote.bid),str(quote.ask),now.isoformat(),style]
           and data[age_index]==str(max_quote_age)
           and quote.event.clock_source is ClockSource.NATIVE_EXCHANGE
           and quote.event.source_at<=quote.event.observed_at<=now
           and now-min(quote.event.source_at,quote.event.observed_at)<=max_quote_age,
           "exact native evaluator context or exchange clock")
    _age_us(max_quote_age)
    if market=="KR":
        check(type(data[16]) is list and len(data[16])==6
              and data[16][:2]==[str(quote.native_cumulative_volume),str(quote.native_weighted_average)],
              "retained original KR WS geometry")
    return data


def _binding_shape(binding,*,ident,symbol,style,bar_digest,now,native_kr_proof):
    required=("candidate_payload","candidate_sha","base_payload","legacy_sha","mode","entry_style","normalized_style",
        "buy_event_digest","buy_event_at","candidate_lifecycle_id","candidate_portfolio_epoch_id","lifecycle_provenance",
        "market_envelope_json","market_envelope_sha")
    check(type(binding) is dict and all(n in binding for n in required),"market adapter binding fields")
    check(type(binding["candidate_payload"]) is dict and type(binding["base_payload"]) is dict
        and is_sha(binding["candidate_sha"]) and is_sha(binding["legacy_sha"])
        and binding["base_payload"].get("sha256")==binding["legacy_sha"]
        and binding["entry_style"]==style and binding["buy_event_digest"]==bar_digest
        and binding["buy_event_at"]==now.isoformat(),"market adapter exact legacy/event/style")
    raw=binding["market_envelope_json"]
    check(type(raw) is str and 0<len(raw)<=65536 and type(_parse(raw)) is dict
        and is_sha(binding["market_envelope_sha"]) and _hash_text(raw)==binding["market_envelope_sha"],
        "exact market envelope digest")
    if ident.market=="KR":
        check(binding["mode"]=="KR_SELECTIVE" and style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM_SWING")
            and binding["normalized_style"]==style and binding["candidate_lifecycle_id"] is None
            and binding["lifecycle_provenance"]=="UNPROVEN_NATIVE_LIFECYCLE"
            and type(native_kr_proof) is dict and _text(native_kr_proof.get("portfolio_epoch_id"))
            and binding["candidate_portfolio_epoch_id"]==native_kr_proof["portfolio_epoch_id"],
            "KR retained portfolio distinct from unproved lifecycle")
    else:
        expected={"ENTRY_PULLBACK":"entry_pullback","ENTRY_MOMENTUM":"entry_momentum"}.get(style)
        check(binding["mode"] in ("US_SELECTIVE","US_FULL","US_BASELINE","BASELINE") and expected is not None
            and binding["normalized_style"]==expected and native_kr_proof is None
            and binding["lifecycle_provenance"]=="EXPLICIT_NEW_FIXTURE_V4"
            and _text(binding["candidate_lifecycle_id"]) and _text(binding["candidate_portfolio_epoch_id"]),
            "US explicitly prospective fixture identity")
    # Common does not reinterpret or rebuild market contract digests. The
    # market verifier separately checks exact signed contract/body.
    check(len(dump(binding))<=196608,"bounded market envelope")


@dataclass(frozen=True)
class HistoricalBuyContext:
    """Exact original DONE bar + evaluator context; no fabricated live token."""
    identity: SemanticActionIdentity
    symbol: str
    item: object
    bar_event_id: str
    bar_event_digest: str
    quote: QuoteSnapshot
    style: str
    decision_at: datetime
    max_quote_age: timedelta
    native_evidence_preimage: str
    native_evidence: str
    native_kr_buy_proof: dict | None
    attempt_id: str
    client_key: str
    requested_qty: int
    verified_quote_owner: bool
    order_authorized: bool=False

    @property
    def original_context(self):
        data=_parse(self.native_evidence_preimage)
        result=dict(quote=self.quote,style=self.style,now=self.decision_at,max_quote_age=self.max_quote_age,
            verified_quote_owner=self.verified_quote_owner,native_preimage=self.native_evidence_preimage,
            native_evidence_preimage=data,native_digest=self.native_evidence)
        if self.identity.market=="US":result.update(prep=data[8],thresholds=data[9],policy_witness=data[11])
        else:result.update(vwap=data[8],vwap_verified=data[9],pivot=data[10],trigger_ok=data[11],setup_ok=data[12],
                           policy_witness=data[14],_ws_proof=data[16])
        return result


@dataclass(frozen=True)
class TypedEnrollmentAudit:
    status: str
    binding_json: str | None=None
    candidate_sha: str | None=None
    enrollment_digest: str | None=None
    receipt_digest: str | None=None
    context: HistoricalBuyContext | None=None
    verified_applied_qty: int | None=None
    verified_applied_notional: Decimal | None=None
    price_basis: str | None=None
    order_authorized: bool=False


class SelectedTypedFixtureEnrollmentProbe(FixtureEnrollmentProbe):
    """Market callback before lower cash reservation; actual insertion after success."""
    def __init__(self,runtime,*,ident,symbol,claim,style,build_adapter,verify_current_adapter):
        super().__init__(runtime,ident=ident,symbol=symbol,claim=claim,style=style)
        check(callable(build_adapter) and callable(verify_current_adapter),"explicit market fixture adapters")
        self.build_adapter=build_adapter;self.verify_current_adapter=verify_current_adapter
        self.envelope=None;self.contract_sha=None

    def extra_enrollment_body(self,*,native,ctx):
        check(self.envelope is not None and self.contract_sha is not None,"selected typed candidate before reserve")
        binding=_parse(self.envelope)
        check(binding["candidate_sha"]==self.contract_sha and ctx["native_preimage"] and ctx["native_digest"]==native["_native_evidence"],
              "same exact typed invocation")
        return dict(typed_fixture=True,native_evidence_preimage=ctx["native_preimage"],
            actual_max_quote_age_us=_age_us(ctx["max_quote_age"]),market_binding_digest=dg(binding),
            historical_verified_quote_owner=ctx["verified_quote_owner"])

    @contextmanager
    def capture(self,*,after_insert=None):
        h=self.handoff
        evaluator_name="_reserve_kr_native_advisory" if self.ident.market=="KR" else "reserve_us_native_advisory"
        original_eval=getattr(h,evaluator_name);original_handoff=h.reserve_then_complete
        original_cash=self.buy.reserve_initial_buy
        original_dump=buy_handoff_module._dump
        ctx={};inside=[False];preimage=[]
        def capture_dump(value):
            raw=original_dump(value)
            if type(value) is list and value and value[0] in ("KR_NATIVE_WS_TIMING_V2","US_NATIVE_TIMING_V1"):
                check(ctx and not preimage,"one actual original native preimage")
                preimage.append(raw)
            return raw
        def capture_eval(claim,**kw):
            check(claim==self.claim and not ctx,"one original evaluator")
            q=kw["quote"]
            # For selected typed fixture only: no proxy upgrade or backfill.
            check(q.event.clock_source is ClockSource.NATIVE_EXCHANGE,"typed selected candidate exchange clock required")
            ctx.update(quote=q,style=kw["style"],now=kw["now"],max_quote_age=kw["max_quote_age"])
            for name in ("prep","thresholds","verified_quote_owner","policy_witness","vwap","vwap_verified","pivot","trigger_ok","setup_ok","_ws_proof"):
                if name in kw:ctx[name]=kw[name]
            check(ctx.get("verified_quote_owner") is True,"original evaluator accepted owner fixture")
            return original_eval(claim,**kw)
        def capture_handoff(claim,**native):
            check(claim==self.claim and native["identity"]==self.ident and ctx and not inside[0] and len(preimage)==1,
                  "one original selected native handoff")
            _,bar_digest=encode(claim.item)
            raw=preimage[0];native_digest=native["_native_evidence"]
            _preimage(raw,market=self.ident.market,event_digest=bar_digest,quote=ctx["quote"],style=ctx["style"],
                now=ctx["now"],max_quote_age=ctx["max_quote_age"],native_digest=native_digest)
            ctx.update(native_preimage=raw,native_evidence_preimage=_parse(raw),native_digest=native_digest)
            binding=self.build_adapter(ident=self.ident,symbol=self.symbol,claim=claim,ctx=deepcopy(ctx),native=deepcopy(native))
            _binding_shape(binding,ident=self.ident,symbol=self.symbol,style=ctx["style"],bar_digest=bar_digest,
                now=ctx["now"],native_kr_proof=native.get("_kr_buy_proof"))
            binding_json=dump(binding);canonical_binding=_parse(binding_json)
            check(self.verify_current_adapter(deepcopy(canonical_binding),ident=self.ident,symbol=self.symbol,claim=claim,
                    ctx=deepcopy(ctx),native=deepcopy(native)) is True,"market current typed contract verification")
            self.envelope=binding_json;self.contract_sha=canonical_binding["candidate_sha"]
            inside[0]=True
            def capture_cash(**lower):
                result=original_cash(**lower)
                if result.status=="CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                    self._before_commit(lower["_conn"],native=native,ctx=ctx,lower=lower)
                    if after_insert is not None:after_insert()
                return result
            try:
                with patch.object(self.buy,"reserve_initial_buy",side_effect=capture_cash):
                    return original_handoff(claim,**native)
            finally:inside[0]=False
        with ExitStack() as stack:
            stack.enter_context(patch.object(buy_handoff_module,"_dump",side_effect=capture_dump))
            stack.enter_context(patch.object(h,evaluator_name,side_effect=capture_eval))
            stack.enter_context(patch.object(h,"reserve_then_complete",side_effect=capture_handoff))
            yield


def read_typed_enrollment(c,*,runtime,enrollment_table,identity,symbol,receipt_digest,verify_historical_adapter,_us_projection=None):
    """Read exact local original BUY and typed commitment on supplied connection.

    Caller fixture may hold writer/custody locks. No nested connections, DML or
    actual source authentication. Separate caller-owned current holdings proof
    is still needed for target sizing; this only describes original BUY.
    """
    g=runtime._gateway;buy=runtime._cash_gate
    def bad(reason):return TypedEnrollmentAudit(reason)
    def one(t,where):return (_us_projection.one(t,where) if _us_projection is not None else
        c.execute(sa.select(t).where(g._where(t,where))).mappings().one_or_none())
    try:
        if _us_projection is not None:
            from tp1_common_us_read_projection import USNativeReadProjection
            check(type(_us_projection) is USNativeReadProjection and _us_projection.matches(c,runtime=runtime,
                enrollment_table=enrollment_table,enrollment_key=key(identity),identity=identity,symbol=symbol,
                receipt_digest=receipt_digest),"exact isolated projected original reader")
        check(c.engine is g.engine and callable(verify_historical_adapter),"same isolated reader")
        ident=identity
        check(type(ident) is SemanticActionIdentity and ident.env=="practice" and ident.action_instance is None
            and ((ident.market=="KR" and ident.strategy_owner=="PB1" and ident.action=="BUY_ENTRY:ENTRY" and symbol!="122630")
                 or (ident.market=="US" and ident.strategy_owner=="US_STANDARD" and ident.action=="ENTRY" and symbol!="TQQQ")), "exact original standard BUY identity")
        row=one(enrollment_table,key(ident))
        if row is None:return bad("TYPED_ENROLLMENT_ABSENT")
        body=_parse(row["body"]);binding=_parse(body["envelope"]);physical=dict(market=ident.market,account=ident.account_id,symbol=symbol)
        attempt=body["attempt_id"];client=body["client_key"];n=body["requested_qty"]
        check(dump(body)==row["body"] and dg(body)==row["digest"] and body["typed_fixture"] is True
            and body["identity"]==identity_body(ident) and body["symbol"]==symbol and row["attempt_id"]==attempt
            and body["contract_sha"]==row["contract_sha"]==binding["candidate_sha"] and body["market_binding_digest"]==dg(binding),
            "typed immutable enrollment row")
        out=one(runtime._buy.outcomes,{"attempt_id":attempt});ev=one(runtime._inbox.events,{"identity":body["bar_event_id"]})
        r=one(buy.reserved,{"attempt_id":attempt});a=one(g.actions,{"action_key":ident.action_key});t=one(g.attempts,{"attempt_id":attempt})
        check(out is not None and ev is not None and r is not None and a is not None and t is not None
            and ev["state"]=="DONE" and ev["digest"]==body["bar_event_digest"] and ev["symbol"]==symbol
            and out["identity"]==body["bar_event_id"] and out["digest"]==ev["digest"] and out["action_key"]==ident.action_key
            and out["attempt_id"]==r["attempt_id"]==t["attempt_id"]==attempt and out["client_key"]==r["client_key"]==t["client_order_key"]==client
            and out["qty"]==r["qty"]==a["target_qty"]==t["requested_qty"]==n and r["action_key"]==t["action_key"]==ident.action_key
            and type(r["price_micros"]) is int and r["price_micros"]>0 and out["price_micros"]==r["price_micros"]
            and type(r["fee_micros"]) is int and r["fee_micros"]>=0 and out["fee_micros"]==r["fee_micros"]
            and out["currency"]==r["currency"]==("KRW" if ident.market=="KR" else "USD")
            and r["reserved_micros"]==n*r["price_micros"]+r["fee_micros"]
            and r["native_kr_order_required"] is (ident.market=="KR")
            and r["epoch"]==ident.trading_epoch_id and all(r[k]==v for k,v in physical.items())
            and a["env"]==ident.env and a["market"]==ident.market and a["account_id"]==ident.account_id
            and a["trading_epoch_id"]==ident.trading_epoch_id and a["strategy_owner"]==ident.strategy_owner
            and a["lifecycle_id"]==ident.lifecycle_id and a["action"]==ident.action and a["action_instance"] is None
            and a["trade_date"]==ident.trade_date and t["attempt_no"]==1
            and (not _us_projection.other_attempt if _us_projection is not None else
                c.execute(sa.select(g.attempts.c.attempt_id).where(g.attempts.c.action_key==ident.action_key).limit(2)).scalars().all()==[attempt])
            and out["native_evidence"]==body["native_evidence"] and out["native_kr_buy_digest"]==body["native_kr_digest"],
            "exact retained original BUY and DONE outcome")
        item=decode(ev["payload"],ev["digest"]);scope=item.event.scope
        check(event_identity(item)==body["bar_event_id"] and item.lane is Lane.ENTRY and item.event.kind is EventKind.MINUTE_COMPLETED
            and scope.market==ident.market and sha256(scope.account.encode()).hexdigest()==ident.account_id
            and scope.epoch==ident.trading_epoch_id and scope.trading_date==ident.trade_date
            and item.event.symbol==symbol and item.event.source_at.isoformat()==body["bar_source_at"]
            and item.event.observed_at.isoformat()==body["bar_observed_at"],"retained original entry bar context")
        raw=body["native_evidence_preimage"];data=_parse(raw)
        qevent=_load_event(data[2])
        extra=(_decimal(data[16][0]),_decimal(data[16][1])) if ident.market=="KR" else (None,None)
        quote=QuoteSnapshot(qevent,_decimal(data[3]),_decimal(data[4]),_decimal(data[5]),*extra)
        now=datetime.fromisoformat(data[6]);style=data[7]
        check(type(body["actual_max_quote_age_us"]) is int and 0<body["actual_max_quote_age_us"]<=60_000_000,"retained bounded age")
        age=timedelta(microseconds=body["actual_max_quote_age_us"])
        _preimage(raw,market=ident.market,event_digest=ev["digest"],quote=quote,style=style,now=now,max_quote_age=age,native_digest=body["native_evidence"])
        check(qevent.scope==scope and qevent.symbol==symbol and qevent.source_at.isoformat()==body["buy_quote_source_at"]
            and qevent.observed_at.isoformat()==body["buy_quote_observed_at"] and qevent.generation==body["buy_quote_generation"]
            and qevent.sequence==body["buy_quote_sequence"] and qevent.clock_source.value==body["buy_quote_clock"]
            and str(quote.bid)==body["buy_quote_bid"] and str(quote.ask)==body["buy_quote_ask"]
            and qevent.source_id==body["quote_source_id"] and now.isoformat()==body["buy_decision_at"] and style==body["style"],"reconstructible original native quote and decision")
        native=out["native_kr_buy_proof"]
        check((type(native) is dict and kr_digest(native)==body["native_kr_digest"]
                and native.get("event_id")==body["bar_event_id"] and native.get("event_digest")==ev["digest"]
                and native.get("evidence")==body["native_evidence"] and native.get("action_key")==ident.action_key
                and native.get("attempt_id")==attempt and native.get("client_key")==client and native.get("symbol")==symbol
                and native.get("requested_qty")==n and native.get("price_micros")==r["price_micros"]) if ident.market=="KR" else
              (native is None and body["native_kr_digest"] is None),"original market native proof digest/anchors")
        ctx=HistoricalBuyContext(ident,symbol,item,body["bar_event_id"],ev["digest"],quote,style,now,age,raw,
            body["native_evidence"],native,attempt,client,n,body["historical_verified_quote_owner"])
        _binding_shape(binding,ident=ident,symbol=symbol,style=style,bar_digest=ev["digest"],now=now,native_kr_proof=native)
        check(ctx.verified_quote_owner is True and verify_historical_adapter(deepcopy(binding),ctx=deepcopy(ctx)) is True,"market retained typed contract verification")
        if receipt_digest is None:
            return TypedEnrollmentAudit("TYPED_BUY_COMMITMENT_AUDIT_ONLY",body["envelope"],row["contract_sha"],row["digest"],None,ctx)
        rr=one(g.receipts,{"digest":receipt_digest})
        check(rr is not None and rr["state"]=="APPLIED" and rr["attempt_id"]==attempt
              and all(rr[k]==v for k,v in physical.items()),"original applied BUY receipt")
        raw_receipt=rr["body"];o=dict(raw_receipt["observation"])
        o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"]);o["execution_price"]=_decimal(o["execution_price"])
        if ident.market=="KR":o["cumulative_notional"]=_decimal(o["cumulative_notional"])
        obs=(ExactKRCumulativeBuyObservation if ident.market=="KR" else SettlementObservation)(**o)
        check(receipt_digest_fn(raw_receipt)==receipt_digest and buy_receipt_body(ident,symbol,attempt,obs)==raw_receipt
            and obs.client_order_key==client and obs.requested_qty==n and obs.cumulative_qty==n and obs.side=="BUY"
            and obs.env==ident.env and obs.market==ident.market and obs.account_scope==ident.account_id
            and obs.trading_epoch_id==ident.trading_epoch_id and obs.strategy_owner==ident.strategy_owner
            and obs.position_cycle_id==ident.lifecycle_id and obs.broker_trade_date==ident.trade_date
            and obs.currency==("KRW" if ident.market=="KR" else "USD"),
            "exact full original BUY receipt identity")
        ack=(_us_projection.original_ack(g.ack_bindings,attempt,obs) if _us_projection is not None else
            original_ack_for_observation(c,g.ack_bindings,attempt,obs));j=one(g.dispatch_journal,{"attempt_id":attempt})
        check(ack is not None and ack["side"]=="BUY" and ack["symbol"]==symbol and receipt_ack_matches(ack,obs)
            and j is not None and j["action_key"]==ident.action_key and j["writer_term"]==r["writer_term"]
            and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"),"retained original ACK and journal")
        if ident.market=="KR":
            intent=j["kr_native_intent"]
            check(type(intent) is dict and freeze_buy_intent(native,identity=ident,symbol=symbol,attempt_id=attempt,
                client_key=client,requested_qty=n,submitted_at=datetime.fromisoformat(intent["submitted_at"]))==intent
                and j["snapshot_id"]==native["custody_snapshot_id"] and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1"
                and is_sha(ack["native_receipt_digest"])
                and verify_linked_native_buy_book(rr["native_kr_book_proof"],identity=ident,symbol=symbol,obs=obs,ack=ack,intent=intent),
                "exact original KR intent and native BUY book")
        else:check(r["native_economics_mode"] is None and j["kr_native_intent"] is None,"US standard native reservation kind")
        econ=canonical_settlement_key(obs);ev_id=_evidence_id(obs)
        if _us_projection is not None:_us_projection.economics(econ,ev_id)
        app=one(applications,{"settlement_key":econ});ee=one(evidence,{"evidence_id":ev_id})
        fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
        notional=(obs.cumulative_notional if ident.market=="KR" else obs.execution_price*n)
        check(app is not None and ee is not None and all(app[f]==getattr(obs,f) and ee[f]==getattr(obs,f) for f in fields)
            and app["requested_qty"]==app["applied_qty"]==app["priced_qty"]==n and app["applied_notional"]==notional
            and app["price_status"]=="CONFIRMED" and app["settlement_status"]=="SETTLED" and app["last_evidence_id"]==ee["evidence_id"]
            and ee["settlement_key"]==econ and ee["evidence_digest"]==obs.evidence_digest and ee["confirmed_cumulative_qty"]==n
            and ee["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL"
            and receipt_order_identity(ident.market,ident.strategy_owner,ee["broker_order_no"])==receipt_order_identity(ident.market,ident.strategy_owner,obs.broker_order_no),
            "exact original terminal BUY economics")
        refresh=one(buy.cash_refreshes,{"attempt_id":attempt})
        check(r["terminal"] is True and r["filled_qty"]==n and r["filled_cost_micros"]==int(notional*1_000_000)
            and a["action_state"]=="SATISFIED" and a["active_attempt_id"] is None and a["cumulative_filled_qty"]==n and a["remaining_target_qty"]==0
            and t["attempt_no"]==1 and t["attempt_state"]=="FILLED" and t["authoritative"] is True and t["cumulative_filled_qty"]==n
            and refresh is not None and refresh["market"]==ident.market and refresh["account"]==ident.account_id and bool(refresh["proof_digest"])
            and _text(refresh["snapshot_id"]) and _text(refresh["previous_snapshot_id"]) and refresh["snapshot_id"]!=refresh["previous_snapshot_id"]
            and (ident.market!="KR" or refresh["previous_snapshot_id"]==native["cash_snapshot_id"])
            and (not _us_projection.pending if _us_projection is not None else
                c.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.attempt_id==attempt,g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is None)
            and (not _us_projection.cancelled if _us_projection is not None else
                c.execute(sa.select(g.cancel_proofs.c.attempt_id).where(g.cancel_proofs.c.attempt_id==attempt).limit(1)).first() is None),
            "terminal first original native BUY and no debt")
        return TypedEnrollmentAudit("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",body["envelope"],row["contract_sha"],row["digest"],receipt_digest,ctx,
            verified_applied_qty=n,verified_applied_notional=notional,price_basis="ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE")
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):return bad("TYPED_ENROLLMENT_OR_ORIGINAL_BUY_UNPROVEN")


# One shared actual-BUY projection for both isolated market policy fixtures.
# The original synthetic enrollment table is deliberately never created here.
from contextvars import ContextVar
from tp1_common_target_fixture_registry import FixtureRegistry,FixtureDecision,TargetAudit,MODES,dump as target_dump,digest as target_digest


class TypedNativeTargetRegistry(FixtureRegistry):
    """Reuse the common immutable target store, with a read-only native BUY
    enrollment projection instead of synthetic empty enrollment.

    Only a single exact fixture BUY/market verifier is supplied. Current and
    retained target verifiers are separate pure market callbacks; no sidecar
    can authorize a SELL, and no old holding can be retrospectively enrolled.
    """
    def __init__(self,runtime,*,enrollment_table,identity,symbol,receipt_digest,
                 verify_historical_buy,verify_current_target,verify_historical_target):
        super().__init__(runtime._gateway,runtime._inbox,mode="FIXTURE_ONLY_NO_ORDER")
        check(type(identity) is SemanticActionIdentity and _text(symbol) and is_sha(receipt_digest)
            and callable(verify_historical_buy) and callable(verify_current_target) and callable(verify_historical_target),
            "explicit typed fixture BUY and market verifiers")
        self.runtime=runtime;self.native_enrollment=enrollment_table;self.buy_identity=identity
        self.buy_symbol=symbol;self.original_receipt_digest=receipt_digest
        self.verify_historical_buy=verify_historical_buy;self.verify_current_target=verify_current_target
        self.verify_historical_target=verify_historical_target
        self._current_fixture=ContextVar("tp1_current_market_fixture",default=None)

    def create_target_only(self):
        self.targets.create(self.engine,checkfirst=True)

    def enroll_prospective_fixture(self,**kwargs):
        raise RuntimeError("TYPED_NATIVE_ENROLLMENT_NO_RETROFIT")

    def _native_projection(self,c,key,*,_us_projection=None):
        expected=dict(market=self.buy_identity.market,account=self.buy_identity.account_id,
            owner=self.buy_identity.strategy_owner,cycle=self.buy_identity.lifecycle_id,stage="TP1")
        if key!=expected:return None,None
        result=read_typed_enrollment(c,runtime=self.runtime,enrollment_table=self.native_enrollment,
            identity=self.buy_identity,symbol=self.buy_symbol,receipt_digest=self.original_receipt_digest,
            verify_historical_adapter=self.verify_historical_buy,_us_projection=_us_projection)
        if result.status!="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" or result.order_authorized:return None,None
        binding=_parse(result.binding_json);ctx=result.context
        if binding["mode"] not in MODES:return None,None  # explicit baseline no experimental target
        # Native sidecar and terminal receipt remain originals. Produce a
        # read-only projection digest, never insert a second enrollment row.
        body=dict(key=key,symbol=self.buy_symbol,contract_sha=result.candidate_sha,legacy_sha=binding["legacy_sha"],
            fixture_only=True,mode=binding["mode"],buy_epoch=ctx.identity.trading_epoch_id,
            buy_date=ctx.identity.trade_date.isoformat(),fixture_buy_event_digest=ctx.bar_event_digest,
            typed_native_enrollment_digest=result.enrollment_digest,terminal_buy_receipt_digest=result.receipt_digest)
        projection=dict(symbol=self.buy_symbol,contract_sha=result.candidate_sha,body=target_dump(body),digest=target_digest(body))
        return projection,result

    def _row(self,c,table,key):
        if table is not self.enrollments:return super()._row(c,table,key)
        projection,buy=self._native_projection(c,key)
        if projection is None:return None
        current=self._current_fixture.get()
        if current is not None:
            claim,holdings,decision=current
            if super()._row(c,self.targets,key) is None:
                # Narrow initial single-BUY fixture only. No prior SELL or
                # second BUY/history on this fresh candidate; real prior
                # protective residual/partial-cancel lineage is still unbuilt.
                # This is NOT a strategy rule and is never applied to audit
                # of a retained existing first target.
                matched=[h for h in holdings.proven if h.symbol==self.buy_symbol]
                if len(matched)!=1 or matched[0].quantity!=buy.verified_applied_qty:return None
                a=self.g.actions
                if c.execute(sa.select(a.c.action_key).where(a.c.market==key["market"],a.c.account_id==key["account"],
                        a.c.strategy_owner==key["owner"],a.c.lifecycle_id==key["cycle"],
                        a.c.action_key!=self.buy_identity.action_key).limit(1)).first():return None
                physical=dict(market=key["market"],account=key["account"],symbol=self.buy_symbol)
                if c.execute(sa.select(self.g.reservations.c.attempt_id).where(self.g._where(self.g.reservations,physical)).limit(1)).first():return None
                for table in (self.runtime._cash_gate.reserved,self.g.ack_bindings,self.g.receipts):
                    if c.execute(sa.select(table.c.attempt_id).where(self.g._where(table,physical),
                        table.c.attempt_id!=buy.context.attempt_id).limit(1)).first():return None
            if self.verify_current_target(decision,claim=claim,holdings=holdings,enrollment=deepcopy(buy)) is not True:return None
        return projection

    def _verified_target(self,c,row,key,enrollment):
        retained=super()._verified_target(c,row,key,enrollment)
        if retained is None:return None
        projection,buy=self._native_projection(c,key)
        if projection is None or projection!=enrollment:return None
        return self._verify_market_retained_target(c,retained,buy)

    def _verify_market_retained_target(self,c,retained,buy,*,_us_source=None,row=None,key=None):
        body=_parse(retained.body)
        e=self.inbox.events
        ev=(_us_source.target_event(c,self.targets,key,row,e,body["event_id"]) if _us_source is not None else
            c.execute(sa.select(e).where(e.c.identity==body["event_id"])).mappings().one_or_none())
        if ev is None:return None
        item=decode(ev["payload"],ev["digest"])
        if self.verify_historical_target(deepcopy(body),original_item=item,enrollment=deepcopy(buy)) is not True:return None
        return retained

    def _us_projected_retained_target(self,c,key,source):
        # Isolated composed reader only. No caller-supplied verified result:
        # original complete historical BUY verifier runs on exact source once.
        # Outer callback MUST perform source.revalidate() before return.
        projection,buy=self._native_projection(c,key,_us_projection=source)
        if projection is None:return None,None
        row=source.target_row(c,self.targets,key)
        if row is None:return None,None
        retained=super()._verified_target(c,row,key,projection,_us_source=source)
        if retained is None:return None,None
        retained=self._verify_market_retained_target(c,retained,buy,_us_source=source,row=row,key=key)
        return (retained,buy) if retained is not None else (None,None)

    def freeze(self,claim,*,symbol,cycle,holdings,decision,term,snapshot_id,clock,max_quote_age):
        if self._current_fixture.get() is not None or type(decision) is not FixtureDecision:
            return TargetAudit("TYPED_FIXTURE_NESTED_OR_UNPROVEN_DECISION")
        token=self._current_fixture.set((claim,holdings,decision))
        try:return super().freeze(claim,symbol=symbol,cycle=cycle,holdings=holdings,decision=decision,
            term=term,snapshot_id=snapshot_id,clock=clock,max_quote_age=max_quote_age)
        finally:self._current_fixture.reset(token)
