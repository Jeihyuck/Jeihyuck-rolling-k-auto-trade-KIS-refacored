"""KR TP1 same-day prior soft-stop source research, fixture-only.
No current production SELL authority, no live KIS, no caller raw order clock upgrade.
The native PB1 receipt omits raw row/order time; retain an independent original
complete fake native book and after-drain virtual observation witness here.
"""
from dataclasses import dataclass
from datetime import datetime,date
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope,Lane,ClockSource,EventKind
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.kr_selective_tp1_review import KRPartialStopFill,KRPreTP1StopHistory
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,verify_native_kr_book_proof
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,verify_original_ack
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.compact_core_v4.original_ack_identity import original_ack_for_observation,receipt_ack_matches
from trader.settlement.core import ExactKRCumulativeSellObservation,canonical_settlement_key,_evidence_id,SettlementConflict
from trader.settlement.schema import applications,evidence

KST=ZoneInfo("Asia/Seoul")
STOP_ACTION="SELL:SWING_STAGED_EXIT:KR_PAPER_SOFT_STOP_PARTIAL_1"
STOP_STAGE="KR_PAPER_SOFT_STOP_PARTIAL_1"
STOP_REASON="KR_PB1_SOFT_STOP_3PCT"

def dump(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)

def dg(value):
    return sha256(dump(value).encode()).hexdigest()

def check(ok):
    if not ok:raise ValueError("fixture original stop or completeness proof unproven")

def clock(x):
    return isinstance(x,datetime) and x.tzinfo is not None and x.utcoffset() is not None

def buy_scope(buy):
    return buy.context.item.event.scope

@dataclass(frozen=True)
class FixtureObservedStop:
    receipt_digest:str
    original_book:NativeKRSellBook
    original_ack:RetainedKRAck
    # The test samples virtual time immediately after original drain returns
    # APPLIED. Current production receipt schema has no durable applied-at;
    # never present this fixture field as a server or exchange clock.
    settled_observed_at:datetime
    fixture_native_lifecycle:str

@dataclass(frozen=True)
class PriorStopAudit:
    status:str
    fill:KRPartialStopFill|None=None
    delta_json:str|None=None
    delta_sha:str|None=None
    original_source_json:str|None=None
    order_authorized:bool=False

def _book_rows(book,*,scope,account,symbol):
    check(type(book) in (NativeKRBuyBook,NativeKRSellBook) and scope.market=="KR"
        and book.account_scope==account and book.trading_epoch_id==scope.epoch and book.original_date==scope.trading_date
        and book.source=="kis_authenticated_order_book" and book.verified is True and book.complete is True
        and type(book.query_id) is str and book.query_id and type(book.pages) is int and book.pages>0
        and type(book.rows) is tuple and 1<=len(book.rows)<=2 and book.rows_sha256==raw_rows_digest(book.rows))
    out={}
    for row in book.rows:
        check(type(row) is dict and row.get("pdno")==symbol and row.get("ord_dt")==scope.trading_date.strftime("%Y%m%d")
            and row.get("market")=="J" and row.get("sll_buy_dvsn_cd") in ("01","02")
            and type(row.get("odno")) is str and row["odno"].isascii() and row["odno"].isdecimal()
            and 1<=len(row["odno"])<=10 and int(row["odno"])>0
            and not any(row.get(k) for k in ("_stub","_diag_stub","synthetic","is_synthetic","_kis_disabled","exec_id","trade_id","ccld_no")))
        oid=row["odno"].zfill(10)
        check(oid not in out)
        out[oid]=row
    return out

def _book_witness(book):
    return dict(query_id=book.query_id,pages=book.pages,rows_sha256=book.rows_sha256,
                original_date=book.original_date.isoformat(),rows=list(book.rows),source=book.source,
                verified=book.verified,complete=book.complete)

def _buy_row(c,runtime,buy,rows):
    g=runtime._gateway;r=c.execute(sa.select(g.receipts).where(g.receipts.c.digest==buy.receipt_digest)).mappings().one_or_none()
    check(buy.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and not buy.order_authorized and r is not None
        and r["state"]=="APPLIED" and r["attempt_id"]==buy.context.attempt_id)
    obs=r["body"]["observation"];oid=obs["broker_order_no"]
    check(obs["side"]=="BUY" and obs["position_cycle_id"]==buy.context.identity.lifecycle_id
        and obs["cumulative_qty"]==buy.verified_applied_qty and Decimal(obs["cumulative_notional"])==buy.verified_applied_notional)
    row=rows[oid]
    check(row["sll_buy_dvsn_cd"]=="02" and int(row["ord_qty"])==buy.verified_applied_qty
        and int(row["tot_ccld_qty"])==buy.verified_applied_qty and Decimal(row["tot_ccld_amt"])==buy.verified_applied_notional
        and raw_rows_digest((row,))==obs["evidence_digest"])
    return oid

def verify_original_partial_stop_fixture(c,*,runtime,buy,scope,symbol,decision_at,observed):
    """Revalidate exact original settled local native stop + separately retained raw source.
    The caller must independently verify current custody and complete physical
    history. This helper makes no claim that NO or an order follows.
    """
    try:
        g=runtime._gateway;ident=buy.context.identity;account=ident.account_id
        check(type(observed) is FixtureObservedStop and ident.market=="KR" and ident.env=="practice"
            and ident.strategy_owner=="PB1" and ident.action=="BUY_ENTRY:ENTRY" and ident.action_instance is None
            and buy_scope(buy)==scope and scope.market=="KR" and symbol==buy.context.symbol and symbol!="122630"
            and clock(decision_at) and clock(observed.settled_observed_at)
            and buy.context.decision_at<observed.settled_observed_at<decision_at
            and observed.settled_observed_at.astimezone(KST).date()==scope.trading_date
            and type(observed.fixture_native_lifecycle) is str and observed.fixture_native_lifecycle.startswith("fixture-native-life-"))
        source=_book_rows(observed.original_book,scope=scope,account=account,symbol=symbol)
        buy_oid=_buy_row(c,runtime,buy,source)
        stop_ident=SemanticActionIdentity("practice",account,"KR",scope.epoch,"PB1",ident.lifecycle_id,STOP_ACTION,scope.trading_date)
        def one(t,**kw):return c.execute(sa.select(t).where(g._where(t,kw))).mappings().one_or_none()
        receipt=one(g.receipts,digest=observed.receipt_digest)
        check(receipt is not None and receipt["state"]=="APPLIED")
        body,actual,obs,attempt,physical=_decode_sell_receipt(receipt,observed.receipt_digest)
        check(actual==stop_ident and physical==dict(market="KR",account=account,symbol=symbol)
            and type(obs) is ExactKRCumulativeSellObservation and obs.side=="SELL" and obs.currency=="KRW"
            and obs.exchange=="KRX" and obs.requested_qty==obs.cumulative_qty and 0<obs.cumulative_qty<buy.verified_applied_qty
            and obs.position_cycle_id==ident.lifecycle_id and obs.broker_trade_date==scope.trading_date
            and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL")
        n=obs.requested_qty;client=obs.client_order_key;oid=obs.broker_order_no
        check(set(source)=={buy_oid,oid} and buy_oid!=oid)
        row=source[oid];book=observed.original_book;rp=receipt["native_kr_book_proof"]
        check(verify_native_kr_book_proof(rp,body=body)
            and rp["data"]["query_id"]==book.query_id and rp["data"]["pages"]==book.pages
            and rp["data"]["book_rows_sha256"]==book.rows_sha256 and raw_rows_digest((row,))==obs.evidence_digest
            and row["sll_buy_dvsn_cd"]=="01" and row.get("ord_dvsn_cd")=="01"
            and int(row["ord_qty"])==int(row["tot_ccld_qty"])==n and Decimal(row["tot_ccld_amt"])==obs.cumulative_notional
            and all(int(row[k])==0 for k in ("rmn_qty","cncl_cfrm_qty","rjct_qty")))
        original_order_clock=datetime.strptime(row["ord_dt"]+row["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=KST)
        j=one(g.dispatch_journal,attempt_id=attempt);a=one(g.actions,action_key=stop_ident.action_key)
        t=one(g.attempts,attempt_id=attempt);r=one(g.reservations,attempt_id=attempt)
        ack=original_ack_for_observation(c,g.ack_bindings,attempt,obs)
        o=one(runtime._sell.outcomes,attempt_id=attempt)
        check(all(x is not None for x in (j,a,t,r,ack,o)))
        ar=verify_original_ack(identity=stop_ident,symbol=symbol,attempt_id=attempt,client_key=client,receipt=observed.original_ack)
        submitted=datetime.fromisoformat(ar.intent["submitted_at"])
        check(j["kr_native_intent"]==ar.intent and j["token_digest"]==ar.dispatch_token_digest and j["action_key"]==stop_ident.action_key
            and j["status"] in ("FAKE_ACK_OBSERVED","POSSIBLE_SEND","FAKE_ACK_LOST") and j["writer_term"]==r["writer_term"]
            and ar.intent["portfolio_epoch_id"]==buy.context.native_kr_buy_proof["portfolio_epoch_id"]
            and ar.intent["order_type"]=="MARKET" and ar.broker_order_no==oid==ack["broker_order_no"]
            and ack["native_receipt_digest"]==ar.receipt_digest and ack["proof_digest"]==ar.proof_digest
            and ack["native_received_at"]==ar.received_at and ack["side"]=="SELL" and receipt_ack_matches(ack,obs)
            and buy.context.decision_at<original_order_clock<=observed.original_ack.received_at<=observed.settled_observed_at
            and submitted.replace(microsecond=0)<=original_order_clock)
        check(a["env"]=="practice" and a["market"]=="KR" and a["account_id"]==account and a["trading_epoch_id"]==scope.epoch
            and a["strategy_owner"]=="PB1" and a["lifecycle_id"]==ident.lifecycle_id and a["action"]==STOP_ACTION
            and a["trade_date"]==scope.trading_date and a["action_instance"] is None and a["target_qty"]==n
            and a["action_state"]=="SATISFIED" and a["active_attempt_id"] is None and a["remaining_target_qty"]==0 and a["cumulative_filled_qty"]==n
            and t["action_key"]==stop_ident.action_key and t["attempt_no"]==1 and t["client_order_key"]==client
            and t["requested_qty"]==t["cumulative_filled_qty"]==n and t["attempt_state"]=="FILLED" and t["authoritative"] is True
            and c.execute(sa.select(g.attempts.c.attempt_id).where(g.attempts.c.action_key==stop_ident.action_key)).scalars().all()==[attempt]
            and r["action_key"]==stop_ident.action_key and r["client_key"]==client and all(r[k]==v for k,v in physical.items())
            and r["requested"]==r["filled"]==n and r["terminal"] is True and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
        native=o["native_kr_proof"];ev=one(runtime._inbox.events,identity=o["identity"])
        check(type(native) is dict and native["kind"]=="KR_PB1_NATIVE_PROTECTION_V2" and native["action_key"]==stop_ident.action_key
            and native["cycle"]==ident.lifecycle_id and native["native_lifecycle"]==observed.fixture_native_lifecycle
            and native["portfolio_epoch"]==ar.intent["portfolio_epoch_id"] and native["symbol"]==symbol
            and native["holding"]==native["orderable"]==buy.verified_applied_qty and native["qty"]==n
            and native["reason"]==STOP_REASON and native["stage"]==STOP_STAGE and native["order_type"]=="MARKET"
            and native["contract_sha"] is None and native["stage_ledger_digest"] is None
            and kr_proof_digest(native)==o["native_kr_proof_digest"] and o["action_key"]==stop_ident.action_key
            and o["client_key"]==client and o["qty"]==n and ev is not None and ev["state"]=="DONE" and ev["symbol"]==symbol
            and native["event_id"]==o["identity"]==ev["identity"] and native["event_digest"]==o["digest"]==ev["digest"])
        event=decode(ev["payload"],ev["digest"])
        check(event_identity(event)==ev["identity"] and event.lane is Lane.PB1_PROTECTION and event.event.scope==scope
            and event.event.kind is EventKind.QUOTE and event.event.symbol==symbol and event.event.clock_source is ClockSource.NATIVE_EXCHANGE
            and event.event.observed_at<=submitted<=datetime.fromisoformat(native["quote_deadline"]))
        app=one(applications,settlement_key=canonical_settlement_key(obs));ee=one(evidence,evidence_id=_evidence_id(obs))
        fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
        check(app is not None and ee is not None and all(app[k]==getattr(obs,k) and ee[k]==getattr(obs,k) for k in fields)
            and app["requested_qty"]==app["applied_qty"]==app["priced_qty"]==n and app["applied_notional"]==obs.cumulative_notional
            and app["price_status"]=="CONFIRMED" and app["settlement_status"]=="SETTLED" and app["last_evidence_id"]==ee["evidence_id"]
            and ee["settlement_key"]==canonical_settlement_key(obs) and ee["evidence_digest"]==obs.evidence_digest
            and ee["confirmed_cumulative_qty"]==n and ee["broker_order_no"]==oid and ee["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL")
        source_witness=dict(fixture_only=True,actual_source_authenticated=False,fixture_clock_provenance="AFTER_ORIGINAL_DRAIN_VIRTUAL_CLOCK",
            receipt_digest=observed.receipt_digest,book=_book_witness(book),raw_ack=observed.original_ack.response,
            dispatch_token_digest=ar.dispatch_token_digest,original_order_at=original_order_clock.isoformat(),
            observed_at=observed.settled_observed_at.isoformat())
        delta=dict(action_key=stop_ident.action_key,attempt_id=attempt,client_key=client,receipt_digest=observed.receipt_digest,
            requested_qty=n,filled_qty=n,cumulative_notional=str(obs.cumulative_notional),
            native_proof_digest=o["native_kr_proof_digest"],ack_digest=ar.receipt_digest,source_witness_digest=dg(source_witness),
            observed_at=observed.settled_observed_at.isoformat(),native_lifecycle=observed.fixture_native_lifecycle,
            portfolio_epoch=ar.intent["portfolio_epoch_id"])
        fill=KRPartialStopFill(scope,symbol,ident.lifecycle_id,oid,observed.receipt_digest,observed.settled_observed_at,
            buy.verified_applied_qty,n,n,native_order_at=original_order_clock)
        check(fill.valid(scope=scope,cycle=ident.lifecycle_id,symbol=symbol,buy_date=scope.trading_date,
            buy_event_at=buy.context.decision_at,decision_at=decision_at))
        return PriorStopAudit("FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN",fill,dump(delta),dg(delta),dump(source_witness))
    except (ValueError,TypeError,KeyError,AttributeError,IndexError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):
        return PriorStopAudit("FIXTURE_ORIGINAL_STOP_UNPROVEN")

def read_same_day_history_fixture(c,*,runtime,buy,scope,symbol,decision_at,current_book,current_book_observed_at,observed=None):
    """Narrow complete native same-day *fixture* history; other/older cycle is UNKNOWN.
    Positive original source is independently verified above; native application
    and physical order histories are not inferred from a single action flag.
    No live/authenticated whole-day data or real absence proof is asserted.
    """
    unknown=lambda:(KRPreTP1StopHistory(scope,symbol,buy.context.identity.lifecycle_id,decision_at,False,"0"*64,False,()),None)
    try:
        ident=buy.context.identity;g=runtime._gateway;physical=dict(market="KR",account=ident.account_id,symbol=symbol)
        check(buy_scope(buy)==scope and scope.trading_date==ident.trade_date and symbol==buy.context.symbol
            and clock(decision_at) and current_book_observed_at==decision_at and buy.context.decision_at<decision_at)
        source=_book_rows(current_book,scope=scope,account=ident.account_id,symbol=symbol)
        buy_oid=_buy_row(c,runtime,buy,source);stop=None
        if observed is not None:
            stop=verify_original_partial_stop_fixture(c,runtime=runtime,buy=buy,scope=scope,symbol=symbol,decision_at=decision_at,observed=observed)
            check(stop.status=="FIXTURE_ORIGINAL_SETTLED_SOFT_STOP_PROVEN")
            delta=json.loads(stop.delta_json);oid=stop.fill.native_order_ref
            original=_book_rows(observed.original_book,scope=scope,account=ident.account_id,symbol=symbol)
            check(set(source)=={buy_oid,oid} and source==original)
        else:check(set(source)=={buy_oid})
        expected_actions={ident.action_key}|({delta["action_key"]} if stop else set())
        expected_attempts={buy.context.attempt_id}|({delta["attempt_id"]} if stop else set())
        a=g.actions;t=g.attempts;rec=g.receipts
        actions=c.execute(sa.select(a.c.action_key).where(a.c.market=="KR",a.c.account_id==ident.account_id,
            a.c.trading_epoch_id==scope.epoch,a.c.strategy_owner=="PB1",a.c.lifecycle_id==ident.lifecycle_id)).scalars().all()
        check(set(actions)==expected_actions and len(actions)==len(expected_actions))
        attempts=c.execute(sa.select(t.c.attempt_id).where(t.c.action_key.in_(expected_actions))).scalars().all()
        check(set(attempts)==expected_attempts and len(attempts)==len(expected_attempts))
        for tab,expected in ((runtime._cash_gate.reserved,{buy.context.attempt_id}),
            (g.reservations,{delta["attempt_id"]} if stop else set()),(g.ack_bindings,expected_attempts),(rec,expected_attempts)):
            rows=c.execute(sa.select(tab.c.attempt_id).where(g._where(tab,physical))).scalars().all()
            check(set(rows)==expected and (tab is rec or len(rows)==len(expected)))
        check(not c.execute(sa.select(rec.c.digest).where(g._where(rec,physical),rec.c.state!="APPLIED").limit(1)).first())
        check(not c.execute(sa.select(g.cancel_proofs.c.attempt_id).where(g.cancel_proofs.c.attempt_id.in_(expected_attempts)).limit(1)).first())
        check(not c.execute(sa.select(g.local_no_send.c.attempt_id).where(g.local_no_send.c.attempt_id.in_(expected_attempts)).limit(1)).first())
        journals=c.execute(sa.select(g.dispatch_journal.c.attempt_id).where(g.dispatch_journal.c.attempt_id.in_(expected_attempts))).scalars().all()
        check(set(journals)==expected_attempts and len(journals)==len(expected_attempts))
        app_scope=dict(env="practice",market="KR",account_scope=ident.account_id,trading_epoch_id=scope.epoch,
            strategy_owner="PB1",position_cycle_id=ident.lifecycle_id)
        expected_clients={buy.context.client_key}|({delta["client_key"]} if stop else set())
        apps=c.execute(sa.select(applications).where(g._where(applications,app_scope))).mappings().all()
        evs=c.execute(sa.select(evidence).where(g._where(evidence,app_scope))).mappings().all()
        check(len(apps)==len(expected_clients) and {x["client_order_key"] for x in apps}==expected_clients
            and {x["client_order_key"] for x in evs}==expected_clients
            and {x["settlement_key"] for x in evs}=={x["settlement_key"] for x in apps}
            and all(x["settlement_status"]=="SETTLED" and x["price_status"]=="CONFIRMED" for x in apps))
        witness=dict(fixture_only=True,current_complete_book=_book_witness(current_book),current_observed_at=decision_at.isoformat(),
            original_buy_receipt=buy.receipt_digest,original_stop_delta=stop.delta_sha if stop else None)
        history=KRPreTP1StopHistory(scope,symbol,ident.lifecycle_id,decision_at,True,dg(witness),True,(stop.fill,) if stop else ())
        return history,stop
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return unknown()
