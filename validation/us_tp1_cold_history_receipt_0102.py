"""Validation-only exact retained historical US selected-third receipt verifier.
No live owner/claim, no route, no policy change or product authority. Both
preflight and original receipt callback independently reconstruct durable
source; previous parent process is not needed. Explicitly require assertions
active for this scratch-only test adapter.
"""
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope
if not __debug__:raise RuntimeError("validation assertions must remain active")
from trader.compact_core_v4.decision_payload import _dump,_load_event,_event,decode,event_identity,encode
from trader.compact_core_v4.decision_events import ClockSource,EventKind,Lane
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.us_tp1_policy_review import (ReviewScope,ReviewContract,verify_review)
from types import SimpleNamespace
from dataclasses import replace
from copy import deepcopy
from tp1_common_typed_contract_bridge import read_typed_enrollment
from us_tp1_prospective_history_0102 import verify_buy,validate_target,validate_stage,verify_daily,open_seal,seal
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1Proof
from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondProof
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdProof
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence as settlement_evidence
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest
from trader.compact_core_v4.original_ack_identity import receipt_ack_matches
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from tp1_common_typed_contract_bridge import _parse,_preimage,_binding_shape
from tp1_common_orderless_continuation import (StageTargetRoot,NativeCancelSourceFixture,StageAttemptTerminalAudit,
    generic_cancel_row_is_source_proof,digest as common_digest)
from tp1_common_locked_continuation import _primitive
from us_tp1_native_cancel_fixture import (FakeBook,verify_book,exact_original,exact_terminal_cancel,dg,dump)
from trader.us.data_provider import normalize_us_order_status_row
from trader.us.utils.order_no import normalize_us_order_no

def hash_text(s):return sha256(s.encode()).hexdigest()
def fingerprint(x):return common_digest(_primitive(x))
def ident(raw):
    d=dict(raw);d["trade_date"]=date.fromisoformat(d["trade_date"])
    return SemanticActionIdentity(**d)
def obs(raw):
    d=dict(raw);d["broker_trade_date"]=date.fromisoformat(d["broker_trade_date"])
    d["execution_price"]=Decimal(d["execution_price"])
    return SettlementObservation(**d)
def source(raw):
    d=dict(raw)
    for k in ("source_kind","fixture_only","actual_source_authenticated"):d.pop(k)
    d["trade_date"]=date.fromisoformat(d["trade_date"]);d["observed_at"]=datetime.fromisoformat(d["observed_at"])
    d["applied_notional"]=Decimal(d["applied_notional"]);s=NativeCancelSourceFixture(**d)
    assert s.valid() and s.payload()==raw
    return s
def leg(raw):
    d=dict(raw);d["trade_date"]=date.fromisoformat(d["trade_date"])
    for k in ("event_observed_at","submitted_at","terminal_observed_at"):d[k]=datetime.fromisoformat(d[k])
    d["cumulative_notional"]=Decimal(d["cumulative_notional"]);d["cancel"]=source(d["cancel"])
    l=StageAttemptTerminalAudit(**d);assert l.payload()==raw;return l
def book(scope,raw,digest):
    d=_parse(raw);rows=[x for p in d["pages"] for x in p["response"]["output"]]
    b=FakeBook(scope,datetime.fromisoformat(d["observed_at"]),raw,digest,d["query"]["query_id"],len(d["pages"]),
        tuple(normalize_us_order_status_row(r) for r in rows))
    assert verify_book(b) is not None
    return b
def proof(scope,cls,row,identity):
    b=_parse(row["payload"])
    p=cls(scope,identity,b["event_id"],b["event_digest"],row["attempt_id"],b["client_key"],b["qty"],row["payload"],row["proof_digest"])
    assert p.valid() and row["market"]=="US" and row["account"]==identity.account_id and row["cycle"]==identity.lifecycle_id and row["stage"]=="TP1"
    return p,b
def receipt_observation(rr,identity,symbol,attempt,state):
    b=rr["body"]
    assert rr["state"]==state and rr["attempt_id"]==attempt and rr["market"]=="US" and rr["account"]==identity.account_id and rr["symbol"]==symbol
    assert ident(b["identity"])==identity and b["attempt_id"]==attempt and b["symbol"]==symbol and receipt_digest(b)==rr["digest"]
    ob=obs(b["observation"])
    assert (ob.market,ob.env,ob.account_scope,ob.trading_epoch_id,ob.strategy_owner,ob.position_cycle_id,ob.broker_trade_date,ob.currency,ob.exchange)==(
        identity.market,identity.env,identity.account_id,identity.trading_epoch_id,identity.strategy_owner,identity.lifecycle_id,identity.trade_date,"USD","NASD")
    assert ob.execution_qty is None and ob.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and ob.execution_price>0
    return ob

@dataclass(frozen=True)
class RetainedReceiptAudit:
    identity:SemanticActionIdentity
    symbol:str
    attempt_id:str
    proof:USStandardTP1ThirdProof
    receipt_digest:str
    observation:SettlementObservation
    first_receipt:str
    second_receipt:str
    confirmed_prior:int
    target:int
    qty:int
    snapshot_id:str
    term:int
    custody_revision:int

def read_retained(c,*,g,cash,inbox,sell,buy,scope,pending_digest,previous_digest,provisional=False):
    assert c.engine is g.engine and c.in_transaction() and type(provisional) is bool and g._us_standard_tp1_fixture is None
    meta=sa.MetaData()
    en=sa.Table("cc_v4_fixture_native_buy_enrollment",meta,
        *[sa.Column(n,sa.String,primary_key=True) for n in ("market","account","owner","cycle")],
        sa.Column("attempt_id",sa.String),sa.Column("contract_sha",sa.String),sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    target=sa.Table("cc_v4_fixture_tp1_target",meta,
        *[sa.Column(n,sa.String,primary_key=True) for n in ("market","account","owner","cycle","stage")],
        sa.Column("symbol",sa.String),sa.Column("contract_sha",sa.String),sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    rawtable=sa.Table("cc_v4_fixture_us_tp1_cancel_raw_source",meta,
        sa.Column("attempt",sa.String,primary_key=True),sa.Column("kind",sa.String,primary_key=True),
        sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    def one(t,**k):return c.execute(sa.select(t).where(g._where(t,k))).mappings().one()
    def bounded(t,where=()):
        rows=c.execute(sa.select(t).where(*where).limit(65)).mappings().all()
        assert len(rows)<65;return [dict(r) for r in rows]
    rr3=one(g.receipts,digest=pending_digest);i=ident(rr3["body"]["identity"]);sym=rr3["symbol"]
    assert i.market=="US" and i.env=="practice" and i.account_id==hash_text(scope.account)
    assert i.trading_epoch_id==scope.epoch and i.trade_date==scope.trading_date and i.strategy_owner=="US_STANDARD"
    roots=dict(market="US",account=i.account_id,owner=i.strategy_owner,cycle=i.lifecycle_id)
    stage3=rr3["attempt_id"]
    m3=one(g.us_standard_tp1_third_proofs,attempt_id=stage3);p3,b3=proof(scope,USStandardTP1ThirdProof,m3,i)
    assert m3["ordinal"]==3 and m3["prior_chain_digest"]==b3["terminal_chain_digest"]
    l1=leg(b3["prior_first"]);l2=leg(b3["prior_second"])
    m1=one(g.us_standard_tp1_proofs,attempt_id=l1.attempt_id);p1,b1=proof(scope,USStandardTP1Proof,m1,i)
    m2=one(g.us_standard_tp1_second_proofs,attempt_id=l2.attempt_id);p2,b2=proof(scope,USStandardTP1SecondProof,m2,i)
    assert m2["ordinal"]==2 and m2["prior_chain_digest"]==b2["terminal_chain_digest"] and b2["first_partial_fixture"] is True
    assert p1.digest==b3["first_proof_digest"] and p2.digest==b3["second_proof_digest"]
    assert b2["prior_leg"]==l1.payload() and previous_digest==l2.receipt_digest
    er=one(en,**roots);e=_parse(er["body"]);bind=_parse(e["envelope"])
    tr=one(target,**roots,stage="TP1");tb=_parse(tr["body"])
    assert dump(e)==er["body"] and hash_text(er["body"])==er["digest"]==b3["original_buy_enrollment"]
    assert dump(bind)==e["envelope"] and dg(bind)==e["market_binding_digest"] and e["typed_fixture"] is True
    assert e["contract_sha"]==er["contract_sha"]==bind["candidate_sha"]==tb["contract_sha"]==b3["candidate_sha"]
    assert dump(tb)==tr["body"] and hash_text(tr["body"])==tr["digest"]==b3["target_digest"]
    base=bind["base_payload"];rp=bind["candidate_payload"];rs=ReviewScope(**rp["scope"])
    rev=ReviewContract(json.dumps(rp,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),bind["candidate_sha"])
    assert verify_us_entry_exit_contract(base) and verify_review(rev,base_contract=base,scope=rs) is not None
    assert base["sha256"]==bind["legacy_sha"]==b3["legacy_sha"]
    ei=e["identity"];bi=SemanticActionIdentity(env=ei["env"],market=ei["market"],account_id=ei["account"],trading_epoch_id=ei["epoch"],strategy_owner=ei["owner"],lifecycle_id=ei["cycle"],action=ei["action"],action_instance=ei["action_instance"],trade_date=date.fromisoformat(ei["trade_date"]))
    assert bi.action_key==ei["action_key"]
    ba=e["attempt_id"];bc=e["client_key"]
    assert (bi.account_id,bi.trading_epoch_id,bi.lifecycle_id,bi.strategy_owner,bi.action)==(i.account_id,i.trading_epoch_id,i.lifecycle_id,i.strategy_owner,"ENTRY")
    assert ba==er["attempt_id"]==b3["original_buy_attempt"] and bc==b3["original_buy_client"] and bi.action_key==b3["original_buy_action"]
    bev=one(inbox.events,identity=e["bar_event_id"]);bo=one(buy.outcomes,attempt_id=ba)
    item=decode(bev["payload"],bev["digest"]);assert item.event.scope==scope and item.event.symbol==sym and item.lane is Lane.ENTRY
    assert item.event.clock_source is ClockSource.NATIVE_EXCHANGE and item.event.kind is EventKind.MINUTE_COMPLETED
    assert event_identity(item)==bev["identity"]==e["bar_event_id"]==bo["identity"] and encode(item)[1]==bev["digest"]==e["bar_event_digest"]==bo["digest"]
    assert bev["state"]=="DONE" and bo["action_key"]==bi.action_key and bo["client_key"]==bc
    assert (item.event.source_at.isoformat(),item.event.observed_at.isoformat())==(e["bar_source_at"],e["bar_observed_at"])
    raw=e["native_evidence_preimage"];data=_parse(raw);q=QuoteSnapshot(_load_event(data[2]),Decimal(data[3]),Decimal(data[4]),Decimal(data[5]))
    when=datetime.fromisoformat(data[6]);age=timedelta(microseconds=e["actual_max_quote_age_us"])
    _preimage(raw,market="US",event_digest=bev["digest"],quote=q,style=data[7],now=when,max_quote_age=age,native_digest=e["native_evidence"])
    assert q.event.scope==scope and q.event.symbol==sym and q.event.generation==e["buy_quote_generation"] and q.event.sequence==e["buy_quote_sequence"]
    assert q.event.source_id==e["quote_source_id"]=="US_WS_COLLECTOR" and q.event.clock_source.value==e["buy_quote_clock"]
    assert (q.event.source_at.isoformat(),q.event.observed_at.isoformat(),str(q.bid),str(q.ask),when.isoformat(),data[7])==(
        e["buy_quote_source_at"],e["buy_quote_observed_at"],e["buy_quote_bid"],e["buy_quote_ask"],e["buy_decision_at"],e["style"])
    assert e["native_evidence"]==bo["native_evidence"] and e["historical_verified_quote_owner"] is True
    _binding_shape(bind,ident=bi,symbol=sym,style=e["style"],bar_digest=bev["digest"],now=when,native_kr_proof=None)
    # Historical claim only, not an independently verified WS owner.
    old=evaluate_us_entry_advisory(item,quote=q,now=when,style=data[7],prep=data[8],thresholds=data[9],
        verified_quote_owner=e["historical_verified_quote_owner"],max_quote_age=age)
    assert old==data[12] and old["state"]=="READY" and old["broker_authorized"] is False
    mb=_parse(bind["market_envelope_json"])
    assert mb["native_evidence"]==e["native_evidence"] and mb["native_quote_digest"]==hash_text(_dump([_event(q.event),str(q.last),str(q.bid),str(q.ask)]))
    assert mb["bar_event_id"]==bev["identity"] and mb["bar_event_digest"]==bev["digest"] and mb["action_key"]==bi.action_key
    assert mb["attempt_id"]==ba and mb["client_order_key"]==bc and mb["qty"]==e["requested_qty"]==4
    # Exact prospectively retained owner/raw source only. No activation.
    assert "historical_native_wire" in bind and "historical_source" in tb and "native_owner_digest" in mb
    facade=SimpleNamespace(_gateway=g,_cash_gate=cash,_inbox=inbox,_buy=buy,_sell=sell)
    historical=read_typed_enrollment(c,runtime=facade,enrollment_table=en,identity=bi,symbol=sym,
         receipt_digest=b3["original_buy_receipt"],verify_historical_adapter=lambda saved,ctx:verify_buy(saved,ctx))
    assert historical.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and historical.order_authorized is False
    assert historical.context.quote==q and historical.candidate_sha==bind["candidate_sha"] and historical.enrollment_digest==er["digest"]
    rootproof=StageTargetRoot(i,sym,tr["body"],tr["digest"],bind["candidate_sha"],bind["legacy_sha"],b1["kind"],
        er["digest"],b3["original_buy_receipt"],tb["target_qty"],tb["holding"],tb["event_id"],tb["event_digest"],datetime.fromisoformat(tb["observed_at"]))
    assert rootproof.valid() and (rootproof.target_qty,rootproof.initial_holding)==(3,4)
    projection_body=dict(key=dict(**roots,stage="TP1"),symbol=sym,contract_sha=bind["candidate_sha"],legacy_sha=bind["legacy_sha"],
        fixture_only=True,mode=bind["mode"],buy_epoch=bi.trading_epoch_id,buy_date=bi.trade_date.isoformat(),fixture_buy_event_digest=e["bar_event_digest"],
        typed_native_enrollment_digest=er["digest"],terminal_buy_receipt_digest=b3["original_buy_receipt"])
    assert dg(projection_body)==tb["enrollment_digest"]
    assert l1.valid(rootproof) and l2._valid_expected_kind(rootproof,b2["kind"])
    assert l1.terminal_chain_digest(rootproof)==l2.previous_terminal_chain_digest==b2["terminal_chain_digest"]
    assert l2.terminal_chain_digest(rootproof)==b3["terminal_chain_digest"]
    fe=one(inbox.events,identity=rootproof.first_event_id);fi=decode(fe["payload"],fe["digest"])
    assert fe["state"]=="NO_ORDER" and fe["no_order_reason"]=="US_NATIVE_PROTECTION_HOLD" and fe["token"] is None and fe["term"] is None
    assert fe["digest"]==rootproof.first_event_digest and event_identity(fi)==fe["identity"] and fi.event.scope==scope and fi.event.symbol==sym
    assert fi.event.clock_source is ClockSource.NATIVE_EXCHANGE and fi.event.kind is EventKind.QUOTE and fi.lane is Lane.PB1_PROTECTION
    assert fi.event.source_at.isoformat()==tb["source_at"] and fi.event.observed_at.isoformat()==tb["observed_at"] and fi.quote.bid==Decimal(tb["decision_price"])
    refresh=one(cash.cash_refreshes,attempt_id=ba)
    assert tuple(fingerprint(dict(x)) for x in (tr,er,refresh,fe))==tuple(b3[k] for k in (
        "original_target_row_digest","original_enrollment_row_digest","original_buy_cash_refresh_digest","original_first_event_row_digest"))
    brr=one(g.receipts,digest=b3["original_buy_receipt"]);bob=receipt_observation(brr,bi,sym,ba,"APPLIED")
    back=one(g.ack_bindings,attempt_id=ba)
    assert (bob.client_order_key,bob.side,bob.requested_qty,bob.cumulative_qty)==(bc,"BUY",4,4)
    assert back["client_key"]==bc and back["side"]=="BUY" and back["broker_order_no"]==bob.broker_order_no and receipt_ack_matches(back,bob)
    bap=one(applications,settlement_key=canonical_settlement_key(bob));bee=one(settlement_evidence,evidence_id=_evidence_id(bob))
    assert (bap["requested_qty"],bap["applied_qty"],bap["priced_qty"],bap["applied_notional"],bap["last_evidence_id"])==(4,4,4,bob.execution_price*4,bee["evidence_id"])
    # Full prospective historical source is independently reproduced;
    # arithmetic check is also retained separately for comparison.
    assert validate_target(tb,original_item=fi,enrollment=historical)
    td=open_seal(tb["historical_source"],"US_HISTORICAL_FIRST_TARGET_FIXTURE_V1");prior_feature=verify_daily(td["prior_daily"])
    assert prior_feature.feature.digest==prior_feature.expected_digest
    ce=_parse(tb["classifier_evidence"]);daily=ce["previous_session"]
    assert hash_text(tb["classifier_evidence"])==tb["classifier_digest"] and daily is not None
    assert "evidence_digest" in daily and "request_body" not in daily and "response_body" not in daily
    # Direct retained arithmetic independently checked, no summary-derived source.
    h,l,cl=(Decimal(daily[k]) for k in ("high","low","close"));mark=fi.quote.bid;entry=bob.execution_price
    assert 0<l<=cl<=h and 4*(cl-l)>=3*(h-l) and 100*(mark-entry)>=3*entry and 25*(mark-entry)<entry
    assert ce["selected_style"]=="PULLBACK" and ce["selected"] is True and ce["entry_price"]==str(entry)
    assert ce["first_decision_price"]==str(mark) and ce["target_qty"]==3*tb["holding"]//4==tb["target_qty"]==3
    assert ce["first_event_id"]==fe["identity"] and ce["first_event_digest"]==fe["digest"] and ce["candidate_contract_sha"]==rev.digest
    assert ce["scope"]==rs.payload() and ce["reason"]==tb["reason"]=="PULLBACK_TOP_QUARTILE_BELOW_4"
    assert datetime.fromisoformat(daily["expected_close"])<=datetime.fromisoformat(daily["known_at"])<=datetime.fromisoformat(ce["first_decision_at"])
    # Exact one already-applied native receipt/economics for each prior leg.
    def economics(o,ap,ee,state):
        f=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
        assert all(ap[k]==ee[k]==getattr(o,k) for k in f)
        key=canonical_settlement_key(o);eid=_evidence_id(o)
        assert (ap["settlement_key"],ee["settlement_key"],ee["evidence_id"],ap["last_evidence_id"])==(key,key,eid,eid)
        assert (ap["requested_qty"],ap["applied_qty"],ap["priced_qty"],ap["applied_notional"])==(o.requested_qty,o.cumulative_qty,o.cumulative_qty,o.execution_price*o.cumulative_qty)
        assert (ap["price_status"],ap["settlement_status"])==("CONFIRMED",state)
        assert ee["confirmed_cumulative_qty"]==o.cumulative_qty and ee["execution_price"]==o.execution_price and ee["execution_qty"] is None
        assert ee["evidence_digest"]==o.evidence_digest and ee["evidence_type"]==o.evidence_type and ee["broker_order_no"]==o.broker_order_no
    economics(bob,bap,bee,"SETTLED")
    known_orders={normalize_us_order_no(bob.broker_order_no)}
    all_ids=[ba,l1.attempt_id,l2.attempt_id];all_clients=[bc,l1.client_key,l2.client_key]
    for ll,p,marker,part_kind,cancel_kind in (
        (l1,p1,m1,"PARTIAL_BOOK","CANCEL_SOURCE"),(l2,p2,m2,"SECOND_BOOK","SECOND_CANCEL_SOURCE")):
        assert p.digest==ll.stage_proof_digest and p.client_key==ll.client_key and p.qty==ll.requested_qty
        lr=one(g.receipts,digest=ll.receipt_digest);o=receipt_observation(lr,i,sym,ll.attempt_id,"APPLIED")
        assert (o.side,o.client_order_key,o.broker_order_no,o.requested_qty,o.cumulative_qty,o.execution_price)==(
            "SELL",ll.client_key,ll.broker_order_no,ll.requested_qty,ll.filled_qty,ll.cumulative_notional/ll.filled_qty)
        t=one(g.attempts,attempt_id=ll.attempt_id);r=one(g.reservations,attempt_id=ll.attempt_id)
        ack=one(g.ack_bindings,attempt_id=ll.attempt_id);j=one(g.dispatch_journal,attempt_id=ll.attempt_id);cc=one(g.cancel_proofs,attempt_id=ll.attempt_id)
        event=one(inbox.events,identity=p.event_id);out=one(sell.outcomes,attempt_id=ll.attempt_id)
        x=decode(event["payload"],event["digest"])
        assert event["state"]=="DONE" and event_identity(x)==p.event_id==ll.event_id and encode(x)[1]==ll.event_digest==p.event_digest==out["digest"]
        assert x.event.scope==scope and x.event.symbol==sym and x.event.clock_source is ClockSource.NATIVE_EXCHANGE and x.event.observed_at==ll.event_observed_at
        assert out["identity"]==p.event_id and out["action_key"]==i.action_key and out["qty"]==ll.requested_qty and out["client_key"]==ll.client_key
        assert (t["action_key"],t["attempt_no"],t["attempt_state"],t["requested_qty"],t["cumulative_filled_qty"],t["authoritative"])==(
            i.action_key,ll.ordinal,"CANCELLED_PARTIAL_FILL",ll.requested_qty,ll.filled_qty,True)
        assert (r["action_key"],r["market"],r["account"],r["symbol"],r["client_key"],r["requested"],r["filled"],r["terminal"])==(
            i.action_key,"US",i.account_id,sym,ll.client_key,ll.requested_qty,ll.filled_qty,True)
        assert (ack["client_key"],ack["broker_order_no"],ack["side"],ack["proof_digest"],ack["market"],ack["account"],ack["symbol"],ack["trade_date"],ack["exchange"])==(ll.client_key,ll.broker_order_no,"SELL",ll.ack_digest,"US",i.account_id,sym,i.trade_date,"NASD")
        assert receipt_ack_matches(ack,o)
        assert j["action_key"]==i.action_key and dg(dict(j))==ll.journal_digest
        ap=one(applications,settlement_key=canonical_settlement_key(o));ee=one(settlement_evidence,evidence_id=_evidence_id(o))
        economics(o,ap,ee,"PARTIALLY_SETTLED")
        if ll.ordinal==1:
            ed=dg(dict(application={k:str(ap[k]) for k in ("settlement_key","requested_qty","applied_qty","applied_notional","priced_qty","price_status","settlement_status","last_evidence_id","client_order_key")},
                evidence={k:str(ee[k]) for k in ("evidence_id","settlement_key","evidence_digest","broker_order_no","confirmed_cumulative_qty","execution_price")}))
        else:ed=fingerprint([dict(ap),dict(ee)])
        assert ed==ll.economic_proof_digest
        pr=one(rawtable,attempt=ll.attempt_id,kind=part_kind);cr=one(rawtable,attempt=ll.attempt_id,kind=cancel_kind)
        assert cr["body"]==dump(ll.cancel.payload()) and cr["digest"]==ll.cancel.sha256 and generic_cancel_row_is_source_proof(row=cc,source=ll.cancel)
        pb=book(scope,pr["body"],pr["digest"]);cb=book(scope,ll.cancel.raw_pages_json,ll.cancel.raw_pages_digest)
        part=exact_original(pb,symbol=sym,broker_order_no=ll.broker_order_no,requested=ll.requested_qty,filled=ll.filled_qty,open_qty=ll.cancel.cancelled,
            price=o.execution_price,submitted_at=ll.submitted_at,status="PARTIALLY_FILLED")
        terminal=exact_terminal_cancel(cb,symbol=sym,broker_order_no=ll.broker_order_no,cancel_order_no=ll.cancel.cancel_order_no,
            requested=ll.requested_qty,filled=ll.filled_qty,cancelled=ll.cancel.cancelled,price=o.execution_price,submitted_at=ll.submitted_at)
        assert part is not None and terminal is not None and ll.event_observed_at<=ll.submitted_at<pb.observed_at<cb.observed_at==ll.terminal_observed_at
        aid=ll.attempt_id
        if ll.ordinal==1:
            a_digest=dg(dict(kind="US_ORIGINAL_NATIVE_ACK_FAKE_BOOK_FIXTURE_V1",attempt_id=aid,client_key=ll.client_key,
                action_key=i.action_key,broker_order_no=ll.broker_order_no,symbol=sym,side="SELL",exchange="NASD",
                book_digest=pb.raw_pages_digest,raw=part["raw"],source_authenticated=False))
            e_digest=dg(dict(kind="US_ORIGINAL_NATIVE_PARTIAL_FAKE_BOOK_FIXTURE_V1",book=pb.raw_pages_digest,row=part["raw"],attempt_id=aid,client_key=ll.client_key))
        else:a_digest=e_digest=dg(dict(kind="US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1",attempt_id=aid,client_key=ll.client_key,book=pb.raw_pages_digest,raw=part["raw"]))
        assert a_digest==ack["proof_digest"] and e_digest==o.evidence_digest
        oldknown=set(known_orders);known_orders.add(normalize_us_order_no(ll.broker_order_no))
        expected_partial={normalize_us_order_no(ll.broker_order_no)} if ll.ordinal==1 else known_orders
        assert len(known_orders)==len(oldknown)+1 and len(verify_book(pb))==len(expected_partial) and {r["canonical_order_no"] for r in verify_book(pb)}==expected_partial
        known_orders.add(normalize_us_order_no(ll.cancel.cancel_order_no))
        assert len(known_orders)==len(oldknown)+2 and len(verify_book(cb))==len(known_orders) and {r["canonical_order_no"] for r in verify_book(cb)}==known_orders
        for candidate in (cb,) if ll.ordinal==1 else (pb,cb):
            rawbuy=next(r for r in verify_book(candidate) if r["canonical_order_no"]==normalize_us_order_no(bob.broker_order_no))
            assert rawbuy["side"]=="BUY" and rawbuy["symbol"]==sym and rawbuy["exchange"]=="NASD" and rawbuy["status"]=="FILLED"
            assert all(rawbuy[k] is True for k in ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
            assert (rawbuy["requested_qty"],rawbuy["filled_qty"],rawbuy["broker_open_qty"])==(4,4,0)
            assert Decimal(rawbuy["raw"]["ft_ccld_unpr3"])==Decimal(str(rawbuy["avg_price"]))==bob.execution_price
    # Actual immutable prior raw fingerprint from frozen proof, no callback
    # or inferred current source. Exact original writer proof body retained.
    original=[]
    for table in (g.attempts,g.ack_bindings,g.dispatch_journal,g.reservations,cash.reserved,buy.outcomes,sell.outcomes,g.cancel_proofs,g.receipts,g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs):
        rs2=bounded(table,(table.c.attempt_id.in_(all_ids),));original.append([table.name,sorted(rs2,key=lambda rr:_dump(_primitive(rr)))])
    for table in (applications,settlement_evidence):
        rs2=bounded(table,(table.c.client_order_key.in_(all_clients),));original.append([table.name,sorted(rs2,key=lambda rr:_dump(_primitive(rr)))])
    rr=bounded(rawtable,(rawtable.c.attempt.in_((l1.attempt_id,l2.attempt_id)),));assert len(rr)==4
    original.append([rawtable.name,sorted(rr,key=lambda rr:_dump(_primitive(rr)))])
    original.append([dict(one(g.actions,action_key=bi.action_key)),[dict(one(inbox.events,identity=x)) for x in (bo["identity"],l1.event_id,l2.event_id,fe["identity"])]])
    assert fingerprint(original)==b3["prior_raw_economics_fingerprint"]
    # Pending third native observation and durable linked outcome only.
    o3=receipt_observation(rr3,i,sym,stage3,"PENDING")
    assert (o3.side,o3.client_order_key,o3.requested_qty,o3.cumulative_qty)==("SELL",p3.client_key,1,1)
    t3=one(g.attempts,attempt_id=stage3);r3=one(g.reservations,attempt_id=stage3);a3=one(g.actions,action_key=i.action_key)
    ack3=one(g.ack_bindings,attempt_id=stage3);j3=one(g.dispatch_journal,attempt_id=stage3);out3=one(sell.outcomes,attempt_id=stage3)
    ev3=one(inbox.events,identity=p3.event_id);it3=decode(ev3["payload"],ev3["digest"])
    assert (t3["attempt_no"],t3["attempt_state"],t3["cumulative_filled_qty"],t3["authoritative"],t3["action_key"],t3["client_order_key"],t3["requested_qty"])==(3,"ACKED",0,True,i.action_key,p3.client_key,1)
    assert (r3["requested"],r3["filled"],r3["terminal"],r3["market"],r3["account"],r3["symbol"],r3["action_key"],r3["client_key"],r3["writer_term"],r3["native_economics_mode"])==(1,0,False,"US",i.account_id,sym,i.action_key,p3.client_key,b3["term"],None)
    assert (a3["target_qty"],a3["filled_qty_before_attempt"],a3["cumulative_filled_qty"],a3["remaining_target_qty"],a3["active_attempt_id"],a3["action_state"])==(3,2,2,1,stage3,"IN_FLIGHT")
    assert (a3["env"],a3["market"],a3["account_id"],a3["trading_epoch_id"],a3["strategy_owner"],a3["lifecycle_id"],a3["action"],a3["action_instance"],a3["trade_date"])==(i.env,i.market,i.account_id,i.trading_epoch_id,i.strategy_owner,i.lifecycle_id,i.action,i.action_instance,i.trade_date)
    assert ev3["state"]=="DONE" and ev3["token"] is None and ev3["term"] is None and ev3["symbol"]==sym and event_identity(it3)==p3.event_id==out3["identity"] and encode(it3)[1]==p3.event_digest==out3["digest"]
    assert it3.event.scope==scope and it3.event.symbol==sym and it3.event.clock_source is ClockSource.NATIVE_EXCHANGE and it3.event.kind is EventKind.QUOTE and it3.lane is Lane.PB1_PROTECTION
    assert it3.event.observed_at.isoformat()==b3["event_observed_at"] and it3.event.generation==b3["source_generation"] and it3.event.sequence==b3["source_sequence"]
    assert str(it3.quote.bid)==b3["current_bid"] and str(it3.quote.ask)==b3["current_ask"]
    assert (ack3["proof_digest"],ack3["broker_order_no"],ack3["client_key"],ack3["market"],ack3["account"],ack3["symbol"],ack3["trade_date"],ack3["exchange"],ack3["side"])==(
        o3.evidence_digest,o3.broker_order_no,p3.client_key,"US",i.account_id,sym,i.trade_date,"NASD","SELL") and receipt_ack_matches(ack3,o3)
    assert (j3["action_key"],j3["writer_term"],j3["snapshot_id"],j3["kr_native_intent"])==(i.action_key,b3["term"],b3["snapshot_id"],None)
    assert j3["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED") and type(j3["token_digest"]) is str and len(j3["token_digest"])==64 and all(ch in "0123456789abcdef" for ch in j3["token_digest"])
    assert (out3["action_key"],out3["attempt_id"],out3["client_key"],out3["qty"],out3["native_quote_deadline"])==(i.action_key,stage3,p3.client_key,1,p3.deadline.isoformat())
    assert out3["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(p3.event_id,p3.event_digest,i.action_key,stage3,p3.deadline.isoformat())
    raw3=one(rawtable,attempt=stage3,kind="THIRD_BOOK");bk3=book(scope,raw3["body"],raw3["digest"])
    last=next(x for x in verify_book(bk3) if x["canonical_order_no"]==normalize_us_order_no(o3.broker_order_no))
    at3=datetime.fromisoformat(last["submitted_at_utc"])
    assert l2.terminal_observed_at<it3.event.observed_at<=at3<bk3.observed_at
    assert exact_original(bk3,symbol=sym,broker_order_no=o3.broker_order_no,requested=1,filled=1,open_qty=0,
        price=o3.execution_price,submitted_at=at3,status="FILLED") is not None
    assert dg(dict(kind="US_ORIGINAL_NATIVE_THIRD_FULL_FAKE_BOOK_V1",attempt_id=stage3,client_key=p3.client_key,
        book=bk3.raw_pages_digest,raw=last["raw"]))==o3.evidence_digest
    known_orders.add(normalize_us_order_no(o3.broker_order_no))
    assert len(known_orders)==len(verify_book(bk3))==6 and {r["canonical_order_no"] for r in verify_book(bk3)}==known_orders
    br=next(r for r in verify_book(bk3) if r["canonical_order_no"]==normalize_us_order_no(bob.broker_order_no))
    assert br["normalization_result"]=="normalized" and br["broker_operation"]=="ORDER" and br["side"]=="BUY" and br["symbol"]==sym and br["exchange"]=="NASD" and br["status"]=="FILLED"
    assert all(br[k] is True for k in ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
    assert (br["requested_qty"],br["filled_qty"],br["broker_open_qty"])==(4,4,0) and br["us_trade_date"]==bi.trade_date.isoformat()
    assert Decimal(br["raw"]["ft_ccld_unpr3"])==Decimal(str(br["avg_price"]))==bob.execution_price and Decimal(br["raw"]["ft_ccld_unpr3"])*4==bap["applied_notional"]
    for ll in (l1,l2):
        assert exact_terminal_cancel(bk3,symbol=sym,broker_order_no=ll.broker_order_no,cancel_order_no=ll.cancel.cancel_order_no,
            requested=ll.requested_qty,filled=ll.filled_qty,cancelled=ll.cancel.cancelled,price=ll.cumulative_notional/ll.filled_qty,submitted_at=ll.submitted_at) is not None
    assert len(bounded(g.us_standard_tp1_proofs))==len(bounded(g.us_standard_tp1_second_proofs))==len(bounded(g.us_standard_tp1_third_proofs))==1
    # Exact original own native application/evidence state before or within
    # original settle_atomic. Only the private caller's INSERT1/1 witness
    # can admit the provisional state; this is not generic retry authority.
    key3=canonical_settlement_key(o3);eid3=_evidence_id(o3)
    if provisional:
        ap3=one(applications,settlement_key=key3);ee3=one(settlement_evidence,evidence_id=eid3)
        fs=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
        assert all(ap3[k]==ee3[k]==getattr(o3,k) for k in fs)
        assert (ap3["requested_qty"],ap3["applied_qty"],ap3["priced_qty"],ap3["applied_notional"],ap3["last_evidence_id"],ap3["price_status"],ap3["settlement_status"])==(1,0,0,Decimal(0),None,"PRICE_PENDING","QUANTITY_PENDING")
        assert (ee3["settlement_key"],ee3["evidence_id"],ee3["confirmed_cumulative_qty"],ee3["execution_price"],ee3["execution_qty"],ee3["evidence_digest"],ee3["evidence_type"],ee3["broker_order_no"])==(
            key3,eid3,1,o3.execution_price,None,o3.evidence_digest,o3.evidence_type,o3.broker_order_no)
    else:
        assert not c.execute(sa.select(applications.c.settlement_key).where(applications.c.settlement_key==key3)).first()
        assert not c.execute(sa.select(settlement_evidence.c.evidence_id).where(settlement_evidence.c.evidence_id==eid3)).first()
    assert len(bounded(rawtable))==5 and not c.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.state=="CONFLICT")).first()

    # Cold reconstructed all actual stage historical redacted contexts,
    # not the original full context/token digest or current authority.
    for ordinal,data,p in ((1,b1,p1),(2,b2,p2),(3,b3,p3)):
        ee=one(inbox.events,identity=p.event_id);it=decode(ee["payload"],ee["digest"])
        assert validate_stage(data,item=it,enrollment=historical,ordinal=ordinal,prior=prior_feature)
    # Exact closed-world selected fixture, no orphan or additional economic debt.
    rids=set(all_ids+[stage3]);sellids={l1.attempt_id,l2.attempt_id,stage3}
    def keys(t,k):return {r[k] for r in bounded(t)}
    assert keys(g.actions,"action_key")=={bi.action_key,i.action_key} and len(bounded(g.actions))==2
    for tab in (g.attempts,g.ack_bindings,g.dispatch_journal):assert keys(tab,"attempt_id")==rids and len(bounded(tab))==4
    for tab in (g.reservations,sell.outcomes):assert keys(tab,"attempt_id")==sellids and len(bounded(tab))==3
    for tab in (cash.reserved,buy.outcomes,cash.cash_refreshes):assert keys(tab,"attempt_id")=={ba} and len(bounded(tab))==1
    assert keys(g.cancel_proofs,"attempt_id")=={l1.attempt_id,l2.attempt_id} and len(bounded(g.cancel_proofs))==2
    for tab in (g.local_no_send,g.tqqq_cancel_proofs,g.tqqq_exit_proofs,g.us_runner_proofs,g.us_runner_quote_refresh,cash.sell_cash_refreshes):
        assert not bounded(tab)
    assert len(bounded(en))==len(bounded(target))==1
    buy_receipts=bounded(g.receipts,(g.receipts.c.attempt_id==ba,))
    assert len(buy_receipts)==2
    bobs=[receipt_observation(rr,bi,sym,ba,"APPLIED") for rr in buy_receipts]
    assert sorted(x.cumulative_qty for x in bobs)==[1,4] and all(x.side=="BUY" and x.client_order_key==bc and x.broker_order_no==bob.broker_order_no and receipt_ack_matches(back,x) for x in bobs)
    pobs=next(x for x in bobs if x.cumulative_qty==1);pev=one(settlement_evidence,evidence_id=_evidence_id(pobs))
    assert (pev["settlement_key"],pev["confirmed_cumulative_qty"],pev["execution_price"],pev["execution_qty"],pev["evidence_type"],pev["evidence_digest"])==(
        canonical_settlement_key(pobs),1,pobs.execution_price,None,pobs.evidence_type,pobs.evidence_digest)
    rcs=bounded(g.receipts);assert len(rcs)==5 and {r["digest"] for r in rcs}=={r["digest"] for r in buy_receipts}|{l1.receipt_digest,l2.receipt_digest,pending_digest}
    assert sum(r["state"]=="PENDING" for r in rcs)==1 and not any(r["state"]=="CONFLICT" for r in rcs)
    obs_set=bobs+[receipt_observation(one(g.receipts,digest=ll.receipt_digest),i,sym,ll.attempt_id,"APPLIED") for ll in (l1,l2)]
    if provisional:obs_set.append(o3)
    assert keys(applications,"settlement_key")=={canonical_settlement_key(o) for o in obs_set}
    assert keys(settlement_evidence,"evidence_id")=={_evidence_id(o) for o in obs_set}
    assert len(bounded(applications))==(4 if provisional else 3) and len(bounded(settlement_evidence))==(5 if provisional else 4)
    # Original writer and custody must remain same actual selected historical
    # third pre-delta state, but no quote/market clock/fresh live owner gate.
    phys=dict(market="US",account=i.account_id,symbol=sym);wk=dict(market="US",account=i.account_id)
    cur_w=(g._locked(c,g.writer,wk,"term") if provisional else one(g.writer,**wk))
    cur_c=(g._locked(c,g.custody,phys,"holding") if provisional else one(g.custody,**phys))
    cur_b=one(g.binding,**wk,epoch=i.trading_epoch_id,owner="US_STANDARD",lifecycle=i.lifecycle_id)
    st=open_seal(b3["historical_source"],"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1")
    assert dict(cur_w)==st["writer"] and dict(cur_c)==st["custody"] and dict(cur_b)==st["binding_row"]
    assert (cur_w["epoch"],cur_w["term"],cur_c["snapshot_id"],cur_c["revision"],cur_c["holding"],cur_c["orderable"],cur_c["uncertain"])==(
        i.trading_epoch_id,b3["term"],b3["snapshot_id"],b3["custody_revision"],2,2,False)
    return RetainedReceiptAudit(i,sym,stage3,p3,rr3["digest"],o3,l1.receipt_digest,l2.receipt_digest,
        l1.filled_qty+l2.filled_qty,rootproof.target_qty,p3.qty,b3["snapshot_id"],b3["term"],b3["custody_revision"])

from trader.compact_core_v4.us_receipt_runtime import IsolatedUSReceiptRuntime
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
MODE="ISOLATED_SELECTED_US_ORDINAL3_HISTORICAL_RECEIPT_ONLY_NO_ORDER"
class ColdSelectedUSReceiptValidator:
    """Bound to exactly one original selected pending receipt and ledger.
    The historical prefix is re-read under original settlement writer/custody.
    Never attach to the reservation gateway or reconstruct active WS state.
    """
    def __init__(self,runtime,*,inbox,buy_handoff,sell_handoff,mode,pending_digest,previous_digest):
        assert mode==MODE and type(runtime) is IsolatedUSReceiptRuntime and type(runtime.g) is IsolatedReservationGateway
        assert runtime.g._us_standard_tp1_fixture is None and type(runtime.scope) is Scope and runtime.scope.market=="US"
        url=runtime.engine.url
        assert (url.drivername,url.host,url.port,url.database,url.username)==("postgresql+psycopg2","127.0.0.1",5432,"cc_v4_isolated","postgres")
        assert type(inbox) is IsolatedDurableDecisionInbox and inbox.engine is runtime.engine
        assert type(buy_handoff) is IsolatedBuyDecisionHandoff and buy_handoff.outcomes is runtime.routes["BUY"][1]
        assert type(sell_handoff) is IsolatedDecisionReservationHandoff and sell_handoff.outcomes is runtime.routes["SELL"][1]
        cash=runtime.sell._cash_gate;assert type(cash) is IsolatedBuyCashGate and cash.g is runtime.g
        assert all(type(x) is str and len(x)==64 and all(c in "0123456789abcdef" for c in x) for x in (pending_digest,previous_digest))
        self.runtime=runtime;self.g=runtime.g;self.cash=cash;self.inbox=inbox;self.buy=buy_handoff;self.sell=sell_handoff
        self.bound_inbox=runtime.sell;self.scope=runtime.scope;self.pending=pending_digest;self.previous=previous_digest
        self.trace=[];self._preflight_seen=False
    def attach(self):
        assert self._preflight_seen is True and self.g._us_standard_tp1_fixture is None and getattr(self.bound_inbox,"_cold_selected_history_receipt",None) is None
        self.bound_inbox._cold_selected_history_receipt=self
    def preflight(self,c):
        q=c.exec_driver_sql("SELECT current_database(),current_setting('server_version_num'),current_setting('transaction_read_only')").one()
        assert q[0]=="cc_v4_isolated" and q[1].startswith("16") and q[2]=="on"
        result=read_retained(c,g=self.g,cash=self.cash,inbox=self.inbox,sell=self.sell,buy=self.buy,scope=self.scope,
            pending_digest=self.pending,previous_digest=self.previous)
        self._preflight_seen=True;return result
    def receipt_base(self,c,identity,attempt,receipt,observation,*,first_insert_witness=False):
        # A cold audit verdict or prior caller-supplied base is never sufficient.
        # Original settlement callback already owns writer/custody and exact
        # fresh app/evidence INSERT1/1. Independently reread everything there.
        try:
            assert type(self) is ColdSelectedUSReceiptValidator and self.bound_inbox is self.runtime.sell
            assert getattr(self.bound_inbox,"_cold_selected_history_receipt",None) is self and self.g._us_standard_tp1_fixture is None
            assert c.engine is self.g.engine and c.in_transaction() and first_insert_witness is True
            assert receipt["digest"]==self.pending and receipt["state"]=="PENDING" and receipt["attempt_id"]==attempt
            rc=read_retained(c,g=self.g,cash=self.cash,inbox=self.inbox,sell=self.sell,buy=self.buy,scope=self.scope,
                pending_digest=self.pending,previous_digest=self.previous,provisional=True)
            assert (rc.identity,rc.attempt_id,rc.receipt_digest,rc.observation)==(identity,attempt,receipt["digest"],observation)
            assert (rc.confirmed_prior,rc.target,rc.qty)==(2,3,1)
            # Actual two independently proven terminal native fills, no base
            # inferred from mutable aggregate or caller-supplied retry flag.
            self.trace.append((rc.confirmed_prior,rc.qty))
            return rc.confirmed_prior
        except (AssertionError,ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):
            return None
