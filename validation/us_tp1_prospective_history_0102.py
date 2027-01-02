"""Prospective US historical evidence only. Validation fixture, no live authority.

Original accepted raw fake ingress/ACK, exact prior-day source and policy
inputs are captured at the actual existing writer boundaries. No historical
token, credential, broker auth, current-gate activation or retroactive repair.
"""
from dataclasses import fields,is_dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from copy import deepcopy
import json
from trader.compact_core_v4.decision_events import Scope,ClockSource,EventKind,Lane
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.holding_ownership import HoldingProof,ProvenHolding
from trader.compact_core_v4.ws_owner import WSOwner
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_ws_trade import NativeTradeParser
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.decision_payload import _dump,encode,event_identity,_event
from trader.compact_core_v4.us_tp1_prior_daily import NativeDailyPage,AdjustmentWitness,PriorDailyFeature,project_original_prior
from trader.compact_core_v4.us_tp1_native_target import PriorFeatureFixture,AppliedBuyFixture,derive_first_target,_original_clear
from trader.compact_core_v4.us_tp1_native_buy_review import ProspectiveUSReviewPlan,verify_historical_adapter
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope,ReviewContract,verify_review
from trader.compact_core_v4.us_standard_tp1_native_fixture import _fixture_value,tp1_identity
from trader.compact_core_v4.balance_custody_evidence import account_balance_current,account_source_digest
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest
from trader.compact_core_v4.us_standard_tp1_native_fixture import FixtureCurrent
from tp1_common_typed_contract_bridge import _parse

MAX=262144
TYPES={t.__name__:t for t in (Scope,HoldingProof,ProvenHolding,NativeDailyPage,AdjustmentWitness,PriorDailyFeature,PriorFeatureFixture)}
def need(q,why):
    if not q:raise ValueError("US_HISTORICAL_FIXTURE:"+why)
def hash_text(s):return sha256(s.encode()).hexdigest()
def is_sha(s):return type(s) is str and len(s)==64 and all(ch in "0123456789abcdef" for ch in s)
def canonical(v):
    s=_dump(v);need(0<len(s.encode())<=MAX,"bounded historical envelope");return s
def pack(x,depth=0):
    need(depth<24,"bounded nested history")
    p=lambda v:pack(v,depth+1)
    if x is None or type(x) in (bool,int,str):return x
    if type(x) is float:
        need(isfinite(x),"finite original float")
        return ["float",x.hex()]
    if type(x) is Decimal:
        need(x.is_finite(),"finite original amount");return ["decimal",str(x)]
    if type(x) is datetime:
        need(x.tzinfo is not None and x.utcoffset() is not None,"aware historical time");return ["datetime",x.isoformat()]
    if type(x) is date:return ["date",x.isoformat()]
    if type(x) is timedelta:return ["timedelta",x.days,x.seconds,x.microseconds]
    if type(x) is dict:
        # SQLAlchemy Mapping labels in the original writer row may be exact
        # quoted_name strings; normalize no other object and reject alias.
        from sqlalchemy.sql.elements import quoted_name
        need(all(type(k) in (str,quoted_name) for k in x),"exact historical mapping labels")
        result={str(k):p(v) for k,v in x.items()}
        need(len(result)==len(x),"no duplicate normalized labels");return ["dict",result]
    if type(x) in (tuple,list):return [type(x).__name__,[p(v) for v in x]]
    if type(x) is frozenset:return ["frozenset",sorted((p(v) for v in x),key=_dump)]
    if type(x).__name__ in TYPES and type(x) is TYPES[type(x).__name__]:
        return ["typed",type(x).__name__,{f.name:p(getattr(x,f.name)) for f in fields(x)}]
    raise ValueError("unproven historical value type")
def unpack(v,depth=0):
    need(depth<24,"bounded decode")
    u=lambda x:unpack(x,depth+1)
    if v is None or type(v) in (bool,int,str):return v
    need(type(v) is list and len(v)>=2 and type(v[0]) is str,"typed historical value")
    tag=v[0]
    if tag=="float" and len(v)==2:return float.fromhex(v[1])
    if tag=="decimal" and len(v)==2:return Decimal(v[1])
    if tag=="datetime" and len(v)==2:return datetime.fromisoformat(v[1])
    if tag=="date" and len(v)==2:return date.fromisoformat(v[1])
    if tag=="timedelta" and len(v)==4:return timedelta(days=v[1],seconds=v[2],microseconds=v[3])
    if tag=="dict" and len(v)==2 and type(v[1]) is dict:return {k:u(x) for k,x in v[1].items()}
    if tag in ("tuple","list","frozenset") and len(v)==2 and type(v[1]) is list:return {"tuple":tuple,"list":list,"frozenset":frozenset}[tag](u(x) for x in v[1])
    if tag=="typed" and len(v)==3 and v[1] in TYPES and type(v[2]) is dict:
        cls=TYPES[v[1]];need(set(v[2])=={f.name for f in fields(cls)},"exact historical dataclass schema")
        return cls(**{k:u(x) for k,x in v[2].items()})
    raise ValueError("unknown historical type")
def seal(kind,data):
    v=dict(kind=kind,fixture_only=True,source_authenticated=False,order_authorized=False,data=pack(data))
    b=canonical(v);return dict(body=b,digest=hash_text(b))
def open_seal(value,kind):
    need(type(value) is dict and set(value)=={"body","digest"} and type(value["body"]) is str and 0<len(value["body"].encode())<=MAX,"bounded original seal")
    outer=_parse(value["body"])
    need(canonical(outer)==value["body"] and hash_text(value["body"])==value["digest"] and set(outer)=={"kind","fixture_only","source_authenticated","order_authorized","data"}
         and outer["kind"]==kind and outer["fixture_only"] is True and outer["source_authenticated"] is False and outer["order_authorized"] is False,"exact historical seal")
    val=unpack(outer["data"])
    need(pack(val)==outer["data"],"lossless historical typed preimage")
    return val

class HistoricalWireCapture:
    """In-memory source callback captured only from actual original fake ingress.
    Durable writer uses exact matching quote with original current source fence.
    """
    def __init__(self):
        self.acks={};self.quotes={}
    @staticmethod
    def owner_key(owner):return (owner.scope,owner.owner_id,owner.generation,owner.term)
    def accepted(self,ingress,owner,frame,received_at,result,sent_before):
        need(type(frame) is str and len(frame)<=8192 and owner==ingress.owner,"actual bounded native fake frame")
        ok=self.owner_key(owner)
        if result.status=="ACK":
            key=result.subscription
            need(key in sent_before and key in ingress._acked and key in ingress._wanted,"actual original send+ACK")
            self.acks[(ok,key)]=(frame,received_at)
        elif result.status=="TRADE":
            for q in result.quotes:
                e=q.event;sub=next(s for s in ingress._wanted.values() if s.symbol==e.symbol)
                key=sub.key("US");a=self.acks.get((ok,key));need(a is not None and key in ingress._acked,"actual original positive ACK")
                data=dict(scope=e.scope,owner_id=owner.owner_id,generation=owner.generation,term=owner.term,source_id=owner.source_id,
                    symbol=e.symbol,exchange=sub.exchange,sequence=e.sequence,ack_frame=a[0],ack_at=a[1],trade_frame=frame,received_at=received_at,
                    original_quote_event=_event(e),original_last=str(q.last),original_bid=str(q.bid),original_ask=str(q.ask))
                self.quotes[(ok,e.symbol,e.sequence)]=seal("US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1",data)
    def capture(self,gate,owner,q):
        e=q.event;need(gate.is_current(owner) and gate.is_event_current(owner,e),"current original owner at capture")
        v=self.quotes[(self.owner_key(owner),e.symbol,e.sequence)]
        recovered=verify_wire(v,q);need(recovered==owner,"exact same original owner")
        return deepcopy(v)

def verify_wire(value,expected):
    """Cold pure parser+adapter only. Does NOT acquire/ack/publish a live owner."""
    d=open_seal(value,"US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1");e=expected.event
    need(set(d)=={"scope","owner_id","generation","term","source_id","symbol","exchange","sequence","ack_frame","ack_at","trade_frame","received_at",
         "original_quote_event","original_last","original_bid","original_ask"},"exact native historical wire schema")
    owner=WSOwner(d["scope"],d["owner_id"],d["generation"],d["term"])  # immutable historical value only
    need((owner.scope,owner.source_id,owner.generation,d["symbol"],d["sequence"])==(e.scope,e.source_id,e.generation,e.symbol,e.sequence)
         and d["source_id"]=="US_WS_COLLECTOR" and e.clock_source is ClockSource.NATIVE_EXCHANGE and e.kind is EventKind.QUOTE
         and d["ack_at"]<=d["received_at"] and d["received_at"]==e.observed_at,"historical scope/generation/clock")
    tr_id,tr_key=NativeSubscription(e.symbol,d["exchange"]).key("US")
    ack=_parse(d["ack_frame"]);need(ack["header"]["tr_id"]==tr_id and ack["header"]["tr_key"]==tr_key and type(ack["body"]["rt_cd"]) is not bool
        and str(ack["body"]["rt_cd"])=="0","original captured fake ACK")
    parts=d["trade_frame"].split("|",3);need(len(parts)==4 and parts[:3]==["0",tr_id,"1"],"one actual captured fake trade frame")
    raw=parts[3];need(len(raw.split("^")) in (25,26) and raw.split("^")[0]==tr_key,"full native source symbol")
    row=NativeTradeParser.parse_us_trade(raw);need(row is not None and row["symbol"]==e.symbol and row["exchange"]==d["exchange"],"source normalized native identity")
    row.update(requested_symbol=e.symbol,source_identity="KIS_WS_PARSED_SYMBOL",received_at=d["received_at"].timestamp(),
               source="KIS_WEBSOCKET_COLLECTOR",collector_generation=owner.generation)
    q=adapt_native_quote(row,scope=owner.scope,symbol=e.symbol,expected_generation=owner.generation,local_sequence=d["sequence"],expected_exchange=d["exchange"])
    need(q==expected and d["original_quote_event"]==_event(e) and (d["original_last"],d["original_bid"],d["original_ask"])==(str(q.last),str(q.bid),str(q.ask)),"same original quote from raw clocks")
    return owner

def attach_buy(binding,history,gate,owner,q):
    need("historical_native_wire" not in binding,"prospective only")
    return deepcopy(binding)|{"historical_native_wire":history.capture(gate,owner,q)}
def verify_buy(binding,ctx):
    try:
        data=dict(deepcopy(binding));wire=data.pop("historical_native_wire")
        owner=verify_wire(wire,ctx.quote)
        e=_parse(data["market_envelope_json"]);p=data["candidate_payload"];rs=ReviewScope(**p["scope"])
        mode=p["tp1_mode"]
        # Exact original review plan fields; no defaults or new policy.
        plan=ProspectiveUSReviewPlan(rs,e["portfolio_epoch_id"],e["portfolio_definition_digest"],_dump(data["base_payload"]),
             data["legacy_sha"],mode,p["giveback_enabled"])
        need(e["native_owner_digest"]==hash_text(_dump([owner.owner_id,owner.generation,owner.term,owner.source_id])),"exact retained owner digest preimage")
        return verify_historical_adapter(data,plan,owner=owner,ctx=ctx)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

def freeze_daily(scope,symbol,now,cap,basis,prior):
    result,pages,count,required,max_pages=cap
    data=dict(scope=scope,symbol=symbol,project_at=now,exchange=prior.exchange,owner_digest=prior.owner_digest,
        source_run_complete=True,verified_original_source=True,pages=pages,page_digests=tuple(p.digest for p in pages),original_result=result,page_count=count,required_bars=required,
        max_pages=max_pages,basis=basis,basis_digest=basis.digest(),expected_feature_digest=prior.expected_digest,basis_identity=prior.basis_identity)
    sealed=seal("US_HISTORICAL_PRIOR_CAPTURE_FIXTURE_V1",data)
    need(verify_daily(sealed)==prior,"exact original prior projection")
    return sealed
def verify_daily(value):
    d=open_seal(value,"US_HISTORICAL_PRIOR_CAPTURE_FIXTURE_V1")
    f=project_original_prior(scope=d["scope"],symbol=d["symbol"],exchange=d["exchange"],expected_owner_digest=d["owner_digest"],
        pages=d["pages"],expected_page_digests=d["page_digests"],native_history_rows=d["original_result"],
        native_page_count=d["page_count"],native_required_bars=d["required_bars"],native_max_pages=d["max_pages"],
        source_run_complete=d["source_run_complete"],verified_original_source=d["verified_original_source"],basis=d["basis"],expected_basis_digest=d["basis_digest"],now=d["project_at"])
    need(f is not None and f.digest==d["expected_feature_digest"],"exact retained fake prior source")
    return PriorFeatureFixture(f,d["exchange"],d["owner_digest"],f.digest,d["basis_identity"])

def account_history(inv,poll,sc,ident,term,at):
    src=inv["account_source_proof"];roster=poll["verified_roster"];rows=tuple(CustodyRow(*r) for r in roster["rows"])
    need(len({r.symbol for r in rows})==len(rows) and all(type(r.symbol) is str and bool(r.symbol) and type(r.holding) is int
         and type(r.orderable) is int and 0<=r.orderable<=r.holding for r in rows)
         and balance_rows_digest(rows)==roster["rows_sha256"]==src["rows_sha256"]
         and [r for r in rows if r.symbol==inv["symbol"]]==[CustodyRow(inv["symbol"],inv["holding"],inv["orderable"])]
         and (poll["market"],poll["account"],poll["verified_token"],poll["verified_source_digest"],poll["failures"],poll["next_ms"],poll["active_token"],poll["lease_until_ms"])==
            ("US",ident.account_id,src["source_token"],src["source_digest"],0,0,None,None)
         and roster["observed"]==src["observed"]
         and account_source_digest(sc,term,src["source_token"],src["observed"],src["rows_sha256"])==src["source_digest"]
         and account_balance_current(inv,sc,ident,term,lambda:at),"exact historical original account source roster/clock")
    return True

def target_capture(*,claim,holdings,decision,inventory,body,writer,binding_row,poll,capture_at,original_now,position,evidence,risk,runner,prior,daily,history,gate,owner):
    need(body["event_id"]==claim.identity and body["event_digest"]==encode(claim.item)[1] and body["custody_revision"]==inventory["revision"]
         and body["snapshot_id"]==inventory["snapshot_id"] and (body["holding"],body["orderable"])==(inventory["holding"],inventory["orderable"])
         and capture_at==original_now and writer["term"]==claim.term and verify_daily(daily)==prior,"exact current target writer")
    need(account_history(inventory,poll,claim.scope,tp1_identity(claim.scope,body["key"]["cycle"]),claim.term,capture_at),"actual current target account source")
    data=dict(event_id=claim.identity,event_digest=encode(claim.item)[1],decision_at=original_now,holdings=holdings,position=position,
        evidence=evidence,risk=risk,runner=runner,prior_daily=daily,wire=history.capture(gate,owner,claim.item.quote),
        inventory=dict(inventory),writer=dict(writer),binding_row=dict(binding_row),poll=dict(poll),capture_at=capture_at,term=claim.term,
        decision=vars(decision),claim_token_digest=hash_text(claim.token))
    return {"historical_source":seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",data)}

def validate_target(body,*,original_item,enrollment):
    try:
        d=open_seal(body["historical_source"],"US_HISTORICAL_FIRST_TARGET_FIXTURE_V1")
        need(set(d)=={"event_id","event_digest","decision_at","holdings","position","evidence","risk","runner","prior_daily","wire","inventory","writer","binding_row","poll","capture_at","term","decision","claim_token_digest"} and is_sha(d["claim_token_digest"]),"exact historical target schema and claim digest only")
        need(event_identity(original_item)==d["event_id"]==body["event_id"] and encode(original_item)[1]==d["event_digest"]==body["event_digest"],"original target quote")
        prior=verify_daily(d["prior_daily"]);binding=_parse(enrollment.binding_json);ctx=enrollment.context
        need(verify_wire(d["wire"],original_item.quote)==verify_wire(binding["historical_native_wire"],ctx.quote),"same historical original BUY owner throughout explicit fixture")
        inv=d["inventory"];h=d["holdings"];wr=d["writer"];br=d["binding_row"];sc=original_item.event.scope;scope=ReviewScope(**binding["candidate_payload"]["scope"])
        account=hash_text(sc.account);ident=tp1_identity(sc,scope.cycle);ce=_parse(body["classifier_evidence"]);acct=inv["account_source_proof"]
        need(original_item.lane is Lane.PB1_PROTECTION and original_item.event.kind is EventKind.QUOTE and original_item.event.clock_source is ClockSource.NATIVE_EXCHANGE
             and (sc.market,sc.epoch,sc.trading_date,account,original_item.event.symbol)==("US",ctx.identity.trading_epoch_id,ctx.identity.trade_date,ctx.identity.account_id,ctx.symbol)
             and d["capture_at"]==d["decision_at"]==datetime.fromisoformat(ce["first_decision_at"]) and type(d["term"]) is int and d["term"]>0
             and (wr["market"],wr["account"],wr["epoch"],wr["term"])==("US",account,sc.epoch,d["term"])
             and (br["market"],br["account"],br["epoch"],br["owner"],br["lifecycle"],br["symbol"])==("US",account,sc.epoch,"US_STANDARD",scope.cycle,ctx.symbol)
             and (inv["market"],inv["account"],inv["symbol"])==("US",account,ctx.symbol) and inv["snapshot_id"].startswith("account-balance-")
             and account_balance_current(inv,sc,ident,d["term"],lambda:d["capture_at"])
             and acct["source_digest"]==account_source_digest(sc,d["term"],acct["source_token"],acct["observed"],acct["rows_sha256"])
             and account_history(inv,d["poll"],sc,ident,d["term"],d["capture_at"]),"exact historical writer/binding/custody source and decision time")
        need(type(h) is HoldingProof and h.scope==original_item.event.scope and h.account_proven is True and (inv["snapshot_id"],inv["revision"],inv["holding"],inv["orderable"],inv["uncertain"])==
            (body["snapshot_id"],body["custody_revision"],body["holding"],body["orderable"],False),"retained actual first custody")
        applied=AppliedBuyFixture(enrollment.verified_applied_qty,enrollment.verified_applied_notional,enrollment.receipt_digest,
            ctx.identity.account_id,ctx.symbol,ctx.identity.lifecycle_id,prior.basis_identity,enrollment.price_basis)
        expected=derive_first_target(binding,item=original_item,holdings=h,now=d["decision_at"],applied_buy=applied,prior=prior,
            position=d["position"],evidence=d["evidence"],risk=d["risk"],runner=d["runner"],stage_clear=True,current_native_quote_proven=True)
        need(expected is not None and d["decision"]==expected and all(body.get(k)==(str(v) if k=="decision_price" else v) for k,v in expected.items()),"actual historical original classifier/priority")
        return True
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

def stage_capture(ctx,data,*,writer,custody,binding,poll,history,gate,owner):
    need(type(ctx) is FixtureCurrent and data["event_id"]==ctx.claim.identity and data["event_digest"]==encode(ctx.claim.item)[1]
         and data["current_context_digest"]==hash_text(_dump(_fixture_value(ctx))) and data["claim_token_digest"]==hash_text(ctx.claim.token),
         "actual native current proof preimage at original writer")
    need(account_history(custody,poll,ctx.claim.scope,tp1_identity(ctx.claim.scope,data["cycle"]),ctx.term,ctx.now),"actual current stage account source")
    payload=dict(event_id=ctx.claim.identity,event_digest=encode(ctx.claim.item)[1],decision_at=ctx.now,holdings=ctx.holdings,position=ctx.position,
        evidence=ctx.evidence,risk=ctx.risk,runner=ctx.runner,prior=ctx.prior,wire=history.capture(gate,owner,ctx.claim.item.quote),
        snapshot_id=ctx.snapshot_id,term=ctx.term,claim_token_digest=data["claim_token_digest"],original_full_context_digest=data["current_context_digest"],
        writer=writer,custody=custody,binding_row=binding,poll=poll)
    # Original full context digest includes a claim token. Retain only a
    # redacted independent preimage AND original digest, never claim cold
    # recomputation of the old full context digest or construct a live claim.
    return seal("US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1",payload)

def validate_stage(data,*,item,enrollment,ordinal,prior):
    d=open_seal(data["historical_source"],"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1")
    need(set(d)=={"event_id","event_digest","decision_at","holdings","position","evidence","risk","runner","prior","wire","snapshot_id","term","claim_token_digest","original_full_context_digest","writer","custody","binding_row","poll"} and is_sha(d["claim_token_digest"]) and is_sha(d["original_full_context_digest"]),"exact redacted historical schema")
    need(event_identity(item)==data["event_id"]==d["event_id"] and encode(item)[1]==data["event_digest"]==d["event_digest"]
        and d["decision_at"].isoformat()==data["decision_at"] and d["snapshot_id"]==data["snapshot_id"] and d["term"]==data["term"]
        and d["claim_token_digest"]==data["claim_token_digest"] and d["original_full_context_digest"]==data["current_context_digest"],
        "exact redacted historical proof context binding")
    binding=_parse(enrollment.binding_json);ctx=enrollment.context;e=item.event
    need(verify_wire(d["wire"],item.quote)==verify_wire(binding["historical_native_wire"],ctx.quote),"same retained historical owner")
    need(item.lane is Lane.PB1_PROTECTION and e.kind is EventKind.QUOTE and e.clock_source is ClockSource.NATIVE_EXCHANGE
        and (e.scope.market,e.scope.epoch,e.scope.trading_date,hash_text(e.scope.account),e.symbol,e.source_id)==("US",ctx.identity.trading_epoch_id,ctx.identity.trade_date,ctx.identity.account_id,ctx.symbol,"US_WS_COLLECTOR")
        and e.source_at<=e.observed_at<=d["decision_at"]<=min(e.source_at,e.observed_at)+timedelta(seconds=5)
        and data["deadline"]==(min(e.source_at,e.observed_at)+timedelta(seconds=5)).isoformat()
        and data["source_generation"]==e.generation and data["source_sequence"]==e.sequence and str(item.quote.bid)==data["current_bid"] and str(item.quote.ask)==data["current_ask"]
        and (ordinal==1 or data["event_observed_at"]==e.observed_at.isoformat()),"exact historical stage quote/deadline/source scope")
    need((d["prior"]==prior if ordinal==1 else ordinal in (2,3) and d["prior"] is None),"exact original first prior feature or original continuation has no reclassification input")
    wr=d["writer"];br=d["binding_row"];inv=d["custody"];poll=d["poll"];sc=e.scope;account=hash_text(sc.account);ident=tp1_identity(sc,data["cycle"]);acct=inv["account_source_proof"]
    need((wr["market"],wr["account"],wr["epoch"],wr["term"])==("US",account,sc.epoch,d["term"])
         and (br["market"],br["account"],br["epoch"],br["owner"],br["lifecycle"],br["symbol"])==("US",account,sc.epoch,"US_STANDARD",data["cycle"],e.symbol)
         and (inv["market"],inv["account"],inv["symbol"],inv["snapshot_id"],inv["holding"],inv["orderable"],inv["uncertain"])==("US",account,e.symbol,d["snapshot_id"],data["holding"],data["orderable"],False)
         and inv["snapshot_id"].startswith("account-balance-") and account_balance_current(inv,sc,ident,d["term"],lambda:d["decision_at"])
         and acct["source_digest"]==account_source_digest(sc,d["term"],acct["source_token"],acct["observed"],acct["rows_sha256"])
         and (poll["market"],poll["account"],poll["verified_token"],poll["verified_source_digest"],poll["failures"],poll["next_ms"],poll["active_token"],poll["lease_until_ms"])==
             ("US",account,acct["source_token"],acct["source_digest"],0,0,None,None),
         "exact historical stage custody and account source, not current")
    need(account_history(inv,poll,sc,ident,d["term"],d["decision_at"]),"exact historical stage roster")
    if ordinal>1:need((inv["revision"],acct["source_digest"],acct["observed"])==(data["custody_revision"],data["account_source_digest"],data["account_source_observed_at"]),"exact original stage source anchors")
    if ordinal==3:
        from tp1_common_locked_continuation import _primitive
        from tp1_common_orderless_continuation import digest
        need(digest(_primitive(poll))==data["poll_fingerprint"],"exact original stage3 account poll")
    p=binding["candidate_payload"];base=binding["base_payload"];scope=ReviewScope(**p["scope"])
    rev=ReviewContract(json.dumps(p,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),binding["candidate_sha"])
    ctx=enrollment.context;ap=AppliedBuyFixture(enrollment.verified_applied_qty,enrollment.verified_applied_notional,enrollment.receipt_digest,
       ctx.identity.account_id,ctx.symbol,ctx.identity.lifecycle_id,prior.basis_identity,enrollment.price_basis)
    entry=ap.verified(scope);hp=d["holdings"]
    need(type(hp) is HoldingProof,"exact historical holding type");matches=[x for x in hp.proven if x.symbol==item.event.symbol]
    need(verify_review(rev,base_contract=base,scope=scope) is not None and entry is not None and type(hp) is HoldingProof
         and hp.scope==item.event.scope and hp.account_proven is True and not any(x[0] in (scope.symbol,"*") for x in hp.blocked)
         and len(matches)==1 and matches[0].owner=="US_STANDARD" and matches[0].cycle_id==scope.cycle
         and (matches[0].quantity,matches[0].orderable)==(data["holding"],data["orderable"]) and data["qty"]<=matches[0].orderable
         and 100*(item.quote.bid-entry)>=3*entry and _original_clear(item,hp,d["position"],d["evidence"],d["risk"],d["runner"],
           d["decision_at"],timedelta(seconds=5),entry,scope,binding["candidate_portfolio_epoch_id"],base),"exact historical original threshold/priority")
    if ordinal==1:
        expected=derive_first_target(binding,item=item,holdings=hp,now=d["decision_at"],applied_buy=ap,prior=prior,position=d["position"],
             evidence=d["evidence"],risk=d["risk"],runner=d["runner"],stage_clear=True,current_native_quote_proven=True)
        need(expected is not None and expected["classifier_digest"]==data["current_advisory_digest"],"original first actual advisory")
    return True

def validate_live_stage_capture(value,ctx,data,*,writer,custody,binding,poll,owner):
    """Independent pure equality at actual linked stage, no new source SQL.
    The controlled capture callback cannot change historical inputs or seal a
    different historical owner/raw quote while current original decision stays
    unchanged. No use of cold authority, no actual owner recreation.
    """
    d=open_seal(value,"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1")
    wire=d.pop("wire")
    expected=dict(event_id=ctx.claim.identity,event_digest=encode(ctx.claim.item)[1],decision_at=ctx.now,holdings=ctx.holdings,
        position=ctx.position,evidence=ctx.evidence,risk=ctx.risk,runner=ctx.runner,prior=ctx.prior,snapshot_id=ctx.snapshot_id,
        term=ctx.term,claim_token_digest=data["claim_token_digest"],original_full_context_digest=data["current_context_digest"],
        writer=dict(writer),custody=dict(custody),binding_row=dict(binding),poll=dict(poll))
    need(pack(d)==pack(expected) and verify_wire(wire,ctx.claim.item.quote)==owner
         and data["claim_token_digest"]==hash_text(ctx.claim.token) and data["current_context_digest"]==hash_text(_dump(_fixture_value(ctx))),
         "exact original historical stage capture returned by callback")
    return True
