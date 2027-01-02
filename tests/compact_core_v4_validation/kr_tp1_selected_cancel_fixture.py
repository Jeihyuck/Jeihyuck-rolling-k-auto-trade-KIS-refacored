"""Test-only native KR TP1 cancellation and read-only stage diagnostic.
One original fake BUY, old soft stop, then one selected fake TP1 attempt.
No production source authentication, retry, stage authority or real transport.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from hashlib import sha256
from unittest.mock import patch
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from kr_tp1_selective_fake_execution_fixture import KIND,ROOT,need,ClosedPriorRootsReadOnly
from tp1_common_orderless_continuation import (StageTargetRoot,NativeCancelSourceFixture,StageAttemptTerminalAudit,
    StageActionAudit,ContinuationCustodyAudit,ContinuationAudit,audit_continuation,generic_cancel_row_is_source_proof,
    dump,digest,hash_text,is_sha,qty,clock,amount,text)
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence,CancellationCustodyWitness
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,verify_original_ack
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,verify_native_kr_book_proof
from trader.compact_core_v4.original_ack_identity import original_ack_for_observation,receipt_ack_matches
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.compact_core_v4.balance_custody_evidence import account_balance_current,account_source_digest
from trader.compact_core_v4.recovery_sources import OriginalBalance
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.settlement.core import ExactKRCumulativeSellObservation,canonical_settlement_key,_evidence_id,SettlementConflict
from trader.settlement.schema import applications,evidence

KST=ZoneInfo("Asia/Seoul")
ATTEMPT="candidate-tp1"
CLIENT="key-candidate-tp1"
PARENT="0000000777"
CHILD="0000000888"

@dataclass(frozen=True)
class FillCapture:
    receipt:str
    book:NativeKRSellBook
    ack:RetainedKRAck
    # Explicit local virtual sample after original drain APPLIED; not actual exchange fill time.
    observed:datetime
    snapshot:str
    revision:int

def one(c,t,**kw):
    return c.execute(sa.select(t).where(*(t.c[k]==v for k,v in kw.items()))).mappings().one_or_none()

def canonical_no(v):
    need(type(v) is str and v.isascii() and v.isdecimal() and 1<=len(v)<=10 and int(v)>0)
    return v.zfill(10)

def q(row,key):
    v=row[key];need(type(v) in (str,int) and str(v).isascii() and str(v).isdecimal())
    return int(v)

def cancel_qty(row):
    # Native published field cnc_cfrm_qty and original V4 fixture's spelling
    # cncl_cfrm_qty. Preserve raw separately; never accept contradictory aliases.
    a=[q(row,k) for k in ("cnc_cfrm_qty","cncl_cfrm_qty") if k in row]
    need(a and len(set(a))==1)
    return a[0]

def raw_clock(row):
    return datetime.strptime(row["ord_dt"]+row["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=KST)

def capture_payload(cap):
    return dict(receipt=cap.receipt,book=dict(account=cap.book.account_scope,epoch=cap.book.trading_epoch_id,
        day=cap.book.original_date.isoformat(),query_id=cap.book.query_id,pages=cap.book.pages,rows=list(cap.book.rows),
        digest=cap.book.rows_sha256,source=cap.book.source,verified=cap.book.verified,complete=cap.book.complete),
        ack=dict(response=cap.ack.response,dispatch_token_digest=cap.ack.dispatch_token_digest,
                 observed_at=cap.ack.received_at.isoformat()),
        observed=cap.observed.isoformat(),snapshot=cap.snapshot,revision=cap.revision,
        fixture_clock="AFTER_ORIGINAL_DRAIN_VIRTUAL_CLOCK")

@dataclass(frozen=True)
class StageDiagnostic:
    status:str
    next_stage:str|None=None
    order_authorized:bool=False
    stage_authorized:bool=False

def stage_diagnostic(root,audit,custody):
    """Consumes orderless *already verified fixture* audit, never a native stage certificate."""
    try:
        if (type(root) is not StageTargetRoot or not root.valid() or type(audit) is not ContinuationAudit
                or type(custody) is not ContinuationCustodyAudit or audit.order_authorized is not False or audit.stage_completed is not False):
            return StageDiagnostic("STAGE_PROOF_UNPROVEN")
        i=root.identity
        if ((custody.market,custody.account,custody.epoch,custody.cycle,custody.symbol)!=(i.market,i.account_id,i.trading_epoch_id,i.lifecycle_id,root.symbol)
                or not text(custody.snapshot_id) or not qty(custody.revision) or not qty(custody.holding) or not qty(custody.orderable)
                or custody.orderable>custody.holding or not clock(custody.observed_at) or not clock(custody.now)
                or not root.first_event_observed_at<custody.observed_at<=custody.now
                or type(custody.max_age) is not timedelta or not timedelta(0)<custody.max_age<=timedelta(seconds=30)
                or custody.now-custody.observed_at>custody.max_age or custody.unreflected_local_reserved!=0
                or type(custody.unreflected_local_reserved) is not int or custody.uncertain is not False or custody.unresolved is not False
                or custody.reflection_proven is not True or not is_sha(custody.source_digest)
                or not all(qty(v) for v in (audit.confirmed_stage_fill,audit.remaining_target,audit.diagnostic_qty))
                or not 0<audit.confirmed_stage_fill<=root.target_qty or audit.remaining_target!=root.target_qty-audit.confirmed_stage_fill
                or custody.holding!=root.initial_holding-audit.confirmed_stage_fill or not amount(audit.cumulative_notional)
                or audit.cumulative_notional<=0 or not is_sha(audit.terminal_chain_digest)):
            return StageDiagnostic("STAGE_PROOF_UNPROVEN")
        if (audit.status=="REMAINDER_AUDIT_ONLY" and audit.confirmed_stage_fill<root.target_qty
                and audit.diagnostic_qty==min(audit.remaining_target,custody.holding,custody.orderable)):
            return StageDiagnostic("TP1_INCOMPLETE_NO_DOWNSTREAM")
        b=json.loads(root.target_body)
        if not (audit.status=="TARGET_ECONOMICS_REACHED_AUDIT_ONLY" and audit.confirmed_stage_fill==root.target_qty
                and audit.remaining_target==audit.diagnostic_qty==0):
            return StageDiagnostic("STAGE_PROOF_UNPROVEN")
        if custody.holding==0 and b["classification"]=="FULL":
            return StageDiagnostic("FULL_CLOSED_NO_DOWNSTREAM")
        if custody.holding>0 and b["classification"]=="KEEP25":
            # This is a diagnostic of TP2's place in the original strategy
            # sequence, not an evaluation, native V2 proof or permission.
            return StageDiagnostic("KEEP25_NEXT_LEGACY_STAGE_DIAGNOSTIC_ONLY","TP2")
        return StageDiagnostic("STAGE_PROOF_UNPROVEN")
    except (ValueError,TypeError,KeyError,AttributeError):
        return StageDiagnostic("STAGE_PROOF_UNPROVEN")

def verify_selected_native_cancel_rows(source,cap,obs,ack,*,identity,symbol,scope,attempt_id,client_key,parent_odno,child_odno):
    """Exact separately captured complete synthetic native parent/child.
    Prefix rows must be independently verified before this validator.
    """
    need(type(source) is NativeCancelSourceFixture and source.valid() and source.market=="KR"
        and source.account==identity.account_id and source.symbol==symbol and source.epoch==scope.epoch
        and source.cycle==identity.lifecycle_id and source.action_key==identity.action_key
        and source.attempt_id==attempt_id and source.client_key==client_key and source.trade_date==scope.trading_date
        and source.exchange=="KRX" and source.broker_order_no==parent_odno and source.cancel_order_no==child_odno
        and source.requested==obs.requested_qty and source.filled==obs.cumulative_qty and source.cancelled==obs.requested_qty-obs.cumulative_qty
        and source.open_qty==0 and source.receipt_digest==cap.receipt and source.ack_digest==ack["native_receipt_digest"]
        and source.applied_notional==obs.cumulative_notional and source.custody_snapshot_id==cap.snapshot
        and source.custody_revision==cap.revision and cap.observed<source.observed_at
        and source.observed_at.astimezone(KST).date()==source.trade_date and source.pages==1
        and source.query_id!=cap.book.query_id)
    raw=json.loads(source.raw_pages_json)
    raw_scope=dict(market="KR",account=identity.account_id,epoch=scope.epoch,trade_date=scope.trading_date.isoformat())
    need(set(raw)=={"scope","query_id","complete","all_symbols","all_sides","all_statuses","all_exchanges","pages","fixture_only"}
        and raw["scope"]==raw_scope and raw["query_id"]==source.query_id
        and all(raw[k] is True for k in ("complete","all_symbols","all_sides","all_statuses","all_exchanges","fixture_only"))
        and type(raw["pages"]) is list and len(raw["pages"])==1)
    page=raw["pages"][0]
    need(set(page)=={"page","continuation","rows"} and page["page"]==1 and page["continuation"]=="END"
        and type(page["rows"]) is list and len(page["rows"])==len(cap.book.rows)+1
        and page["rows"][:-2]==list(cap.book.rows[:-1]))
    rows=page["rows"];need(len({canonical_no(v["odno"]) for v in rows})==len(rows))
    parent,child=rows[-2:];old=cap.book.rows[-1]
    need(set(parent)==set(old)|{"cnc_cfrm_qty","cncl_yn"} and set(child)==set(parent)|{"orgn_odno"}
        and all(child[k]==parent[k] for k in parent if k not in {"odno","ord_qty","tot_ccld_qty","tot_ccld_amt","avg_prvs","ord_tmd"})
        and canonical_no(parent["odno"])==parent_odno and canonical_no(child["odno"])==child_odno
        and canonical_no(child["orgn_odno"])==parent_odno and child["odno"]!=parent["odno"]
        and all(parent[k]==old[k] for k in old if k not in {"rmn_qty","cncl_cfrm_qty","cnc_cfrm_qty","cncl_yn"})
        and parent["cncl_yn"]=="Y" and cancel_qty(parent)==source.cancelled and q(parent,"rmn_qty")==0
        and q(parent,"rjct_qty")==0 and q(parent,"tot_ccld_qty")==source.filled
        and q(parent,"ord_qty")==source.requested and Decimal(parent["tot_ccld_amt"])==source.applied_notional
        and child["pdno"]==symbol and child["ord_dt"]==parent["ord_dt"] and child["market"]=="J"
        and child["sll_buy_dvsn_cd"]=="01" and child["cncl_yn"]=="Y"
        and q(child,"ord_qty")==source.cancelled and q(child,"tot_ccld_qty")==q(child,"rmn_qty")==q(child,"rjct_qty")==0
        and cancel_qty(child)==source.cancelled and Decimal(child["tot_ccld_amt"])==Decimal(child["avg_prvs"])==0 and child["ord_dvsn_cd"]==parent["ord_dvsn_cd"]=="01"
        and raw_clock(parent)<raw_clock(child)<=source.observed_at and cap.observed<=raw_clock(child))
    return True


class SelectedCancelRecovery(IsolatedCancelRecovery):
    def __init__(self,x):
        self.x=x;super().__init__(x.g)
    def _proven_partial_settlement(self,c,identity,ack,proof,budget=None):
        ctx=self.x.call.get()
        if ctx is None or ctx["proof"] is not proof or identity!=self.x.e.identity or c is not ctx["conn"]:
            return False
        if not super()._proven_partial_settlement(c,identity,ack,proof,budget):return False
        try:
            self.x.validate_transition(c,ctx["fill"],ctx["source"])
            ctx["verified"]=True
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):return False

class KRFixtureCancellationAudit:
    def __init__(self,e):
        self.e=e;self.fx=e.fx;self.g=e.g;self.rt=e.rt
        self.physical=dict(market="KR",account=e.identity.account_id,symbol=e.symbol)
        self.account=dict(market="KR",account=e.identity.account_id)
        self.meta=sa.MetaData()
        self.cancel_source=sa.Table("cc_v4_fixture_kr_selective_cancel_source",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("body",sa.Text,nullable=False),
            sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.call=ContextVar("selected_native_cancel_fixture",default=None)
        self.recovery=SelectedCancelRecovery(self)
        self._installed=False

    @contextmanager
    def installed(self):
        need(not self._installed);self._installed=True
        original=IsolatedCancelRecovery.apply;original_inner=IsolatedCancelRecovery._apply
        def guarded(recovery,**kw):
            if recovery.g is self.g and self.e.selected(kw.get("identity"),kw.get("symbol")):
                ctx=self.call.get()
                if (recovery is not self.recovery or ctx is None or kw.get("identity")!=self.e.identity
                        or kw.get("attempt_id")!=ATTEMPT or kw.get("proof") is not ctx["proof"]):
                    return "FIXTURE_SELECTED_CANCEL_PROOF_REQUIRED"
            return original(recovery,**kw)
        def guarded_inner(recovery,**kw):
            if recovery.g is self.g and self.e.selected(kw.get("identity"),kw.get("symbol")):
                ctx=self.call.get()
                if (recovery is not self.recovery or ctx is None or kw.get("identity")!=self.e.identity
                        or kw.get("attempt_id")!=ATTEMPT or kw.get("proof") is not ctx["proof"]):
                    return "FIXTURE_SELECTED_CANCEL_PROOF_REQUIRED"
            return original_inner(recovery,**kw)
        try:
            with patch.object(IsolatedCancelRecovery,"apply",guarded),patch.object(IsolatedCancelRecovery,"_apply",guarded_inner):yield
        finally:self._installed=False

    def prior_rows(self,b):
        return json.loads(b["classifier_evidence"])["prior_stop_source"]["book"]["rows"]

    def prior_complete(self,c,b,buy,own):
        self.e.registry._complete_fixture_closure(ClosedPriorRootsReadOnly(c,own),buy,json.loads(b["classifier_evidence"])["prior_stop_delta"])

    def project_audit(self,root,leg,act,custody,audit):
        return audit,stage_diagnostic(root,audit,custody)

    def _first_link(self,c,cap,*,cancelled):
        e=self.e
        return e._link(c,e.identity,e.symbol,ATTEMPT,require_journal=True,historical_cancel=True) if cancelled else e.link(
            c,e.identity,e.symbol,ATTEMPT,require_journal=True)

    def econ(self,c,cap,*,cancelled=False):
        e,g=self.e,self.g
        p,item,r,j=self._first_link(c,cap,cancelled=cancelled)
        rr=one(c,g.receipts,digest=cap.receipt);need(rr is not None and rr["state"]=="APPLIED")
        body,identity,obs,attempt,phys=_decode_sell_receipt(rr,cap.receipt)
        need(identity==e.identity and attempt==ATTEMPT and phys==self.physical and type(obs) is ExactKRCumulativeSellObservation
            and obs.broker_order_no==PARENT and obs.client_order_key==CLIENT and obs.exchange=="KRX" and obs.currency=="KRW"
            and obs.requested_qty==p["qty"] and obs.cumulative_qty==r["filled"] and obs.cumulative_notional>0)
        b,buy,ret=e.target(c);prior=self.prior_rows(b)
        book=cap.book
        need(type(book) is NativeKRSellBook and book.account_scope==e.identity.account_id and book.trading_epoch_id==e.scope.epoch
            and book.original_date==e.scope.trading_date and book.source=="kis_authenticated_order_book"
            and book.complete is book.verified is True and type(book.pages) is int and book.pages==1
            and book.rows_sha256==raw_rows_digest(book.rows) and len(book.rows)==len(prior)+1
            and list(book.rows[:-1])==prior)
        raw=book.rows[-1];rp=rr["native_kr_book_proof"]
        need(verify_native_kr_book_proof(rp,body=body) and rp["data"]["query_id"]==book.query_id
            and rp["data"]["pages"]==book.pages and rp["data"]["book_rows_sha256"]==book.rows_sha256
            and raw_rows_digest((raw,))==obs.evidence_digest and canonical_no(raw["odno"])==PARENT
            and raw["pdno"]==e.symbol and raw["market"]=="J" and raw["ord_dt"]==e.scope.trading_date.strftime("%Y%m%d")
            and raw["sll_buy_dvsn_cd"]=="01" and raw["ord_dvsn_cd"]=="01"
            and q(raw,"ord_qty")==obs.requested_qty and q(raw,"tot_ccld_qty")==obs.cumulative_qty
            and Decimal(raw["tot_ccld_amt"])==obs.cumulative_notional and q(raw,"rmn_qty")==obs.requested_qty-obs.cumulative_qty
            and cancel_qty(raw)==0 and q(raw,"rjct_qty")==0)
        need(len({canonical_no(v["odno"]) for v in book.rows})==len(book.rows))
        ar=verify_original_ack(identity=e.identity,symbol=e.symbol,attempt_id=ATTEMPT,client_key=CLIENT,receipt=cap.ack)
        ack=original_ack_for_observation(c,g.ack_bindings,ATTEMPT,obs)
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        need(ack is not None and ar.intent==j["kr_native_intent"] and ar.dispatch_token_digest==j["token_digest"]
            and ar.broker_order_no==PARENT and ack["native_receipt_digest"]==ar.receipt_digest
            and ack["proof_digest"]==ar.proof_digest and ack["native_received_at"]==ar.received_at
            and receipt_ack_matches(ack,obs) and submitted.replace(microsecond=0)<=raw_clock(raw)<=cap.ack.received_at<=cap.observed
            and submitted<cap.observed)
        app=one(c,applications,settlement_key=canonical_settlement_key(obs));ev=one(c,evidence,evidence_id=_evidence_id(obs))
        fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
        n=obs.cumulative_qty
        need(app is not None and ev is not None and all(app[k]==getattr(obs,k) and ev[k]==getattr(obs,k) for k in fields)
            and app["requested_qty"]==obs.requested_qty and app["applied_qty"]==app["priced_qty"]==n
            and app["applied_notional"]==obs.cumulative_notional and app["price_status"]=="CONFIRMED"
            and app["settlement_status"]==("SETTLED" if n==obs.requested_qty else "PARTIALLY_SETTLED")
            and app["last_evidence_id"]==ev["evidence_id"] and ev["settlement_key"]==app["settlement_key"]
            and ev["evidence_digest"]==obs.evidence_digest and ev["confirmed_cumulative_qty"]==n
            and ev["broker_order_no"]==PARENT and ev["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL"
            and ev["execution_price"]==obs.execution_price and ev["execution_qty"]==obs.execution_qty)
        # Closed-world old BUY+STOP projection excluding only individually
        # proven exact own PKs. Unknown/orphan rows remain in shared verifier.
        own=[(g.actions,"action_key",e.identity.action_key),(g.attempts,"attempt_id",ATTEMPT),
             (g.reservations,"attempt_id",ATTEMPT),(self.rt._sell.outcomes,"attempt_id",ATTEMPT),
             (g.dispatch_journal,"attempt_id",ATTEMPT),(g.ack_bindings,"attempt_id",ATTEMPT),
             (g.receipts,"digest",cap.receipt),(applications,"settlement_key",app["settlement_key"]),(evidence,"evidence_id",ev["evidence_id"])]
        if cancelled:own.append((g.cancel_proofs,"attempt_id",ATTEMPT))
        need(c.execute(sa.select(e.bindings.c.attempt_id).limit(2)).scalars().all()==[ATTEMPT])
        self.prior_complete(c,b,buy,own)
        economic_digest=digest(dict(receipt=cap.receipt,native_proof=rp["digest"],settlement_key=app["settlement_key"],
            evidence_id=ev["evidence_id"],qty=n,notional=str(int(obs.cumulative_notional)),row_digest=obs.evidence_digest))
        root=StageTargetRoot(identity=e.identity,symbol=e.symbol,target_body=ret.body,target_digest=ret.digest,
            candidate_sha=buy.candidate_sha,legacy_sha=p["contract_sha"],proof_kind=KIND,
            original_buy_enrollment=b["enrollment_digest"],original_buy_receipt=buy.receipt_digest,
            target_qty=p["qty"],initial_holding=b["holding"],first_event_id=p["event_id"],
            first_event_digest=p["event_digest"],first_event_observed_at=item.event.observed_at)
        need(root.valid())
        return p,item,r,j,obs,ack,economic_digest,root

    def validate_raw(self,source,cap,obs,ack):
        e=self.e
        return verify_selected_native_cancel_rows(source,cap,obs,ack,identity=e.identity,symbol=e.symbol,scope=e.scope,
            attempt_id=ATTEMPT,client_key=CLIENT,parent_odno=PARENT,child_odno=CHILD)

    def validate_transition(self,c,cap,source):
        p,item,r,j,obs,ack,ed,root=self.econ(c,cap)
        g=self.g
        h=one(c,g.custody,**self.physical);w=one(c,g.writer,**self.account)
        need(r["terminal"] is False and 0<r["filled"]<r["requested"] and h is not None and w is not None
            and w["term"]==r["writer_term"]==p["writer_term"] and w["epoch"]==self.e.scope.epoch
            and h["snapshot_id"]==cap.snapshot and h["revision"]==cap.revision and h["holding"]==root.initial_holding-obs.cumulative_qty
            and h["uncertain"] is True and h["uncertain_reason"]=="FILL_REQUIRES_FRESH_CUSTODY"
            and source.observed_at<=self.fx.now and self.validate_raw(source,cap,obs,ack)
            and not c.execute(sa.select(self.cancel_source).limit(1)).first())
        return obs,ack,h

    def payload(self,cap,source):
        return dict(source=source.payload(),fill=capture_payload(cap),source_digest=source.sha256,
                    fixture_only=True,real_order_authorized=False)

    def proof(self,source,cap,ack):
        return TerminalCancellationEvidence(PARENT,CHILD,CLIENT,self.e.scope.trading_date,"KRX",source.requested,
            source.filled,source.cancelled,0,source.sha256,True,
            CancellationCustodyWitness(1,cap.revision,cap.snapshot,source.requested-source.filled,source.applied_notional,ack["proof_digest"]))

    def apply_selected(self,cap,source,*,fault=None):
        need(self._installed and self.call.get() is None)
        # Preliminary read only; original native recovery revalidates under
        # same writer/custody/reservation locks before native claim mutation.
        try:
            with self.g.engine.connect() as c:obs,ack,h=self.validate_transition(c,cap,source)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):return "FIXTURE_CANCEL_SOURCE_UNPROVEN"
        proof=self.proof(source,cap,ack);payload=self.payload(cap,source)
        ctx=dict(proof=proof,source=source,fill=cap,conn=None,verified=False,inserted=False)
        token=self.call.set(ctx);original_begin=self.g.engine.begin;record=self.g.claims.record_observation
        def record_exact(identity,**kw):
            need(ctx["verified"] and not ctx["inserted"] and identity==self.e.identity and kw==dict(attempt_id=ATTEMPT,
                state="CANCELLED",cumulative_filled_qty=source.filled,authoritative=True,_conn=ctx["conn"]))
            result=record(identity,**kw)
            need(result.active_attempt_id is None and result.cumulative_filled_qty==source.filled)
            ctx["conn"].execute(self.cancel_source.insert().values(attempt_id=ATTEMPT,body=dump(payload),digest=digest(payload)))
            ctx["inserted"]=True
            if fault is not None:fault("AFTER_SIDECAR")
            return result
        @contextmanager
        def begin_exact():
            need(ctx["conn"] is None)
            with original_begin() as c:
                ctx["conn"]=c
                yield c
                if ctx["inserted"]:
                    # Actual native terminal writes must have occurred inside
                    # original transaction before it can commit; no extra DML.
                    self.verify_cancelled(c,cap,source)
                    h=one(c,self.g.custody,**self.physical)
                    need(h["snapshot_id"]==cap.snapshot and h["revision"]==cap.revision+1
                        and h["holding"]==source.requested-source.filled and h["uncertain"] is True
                        and h["uncertain_reason"]=="TERMINAL_REQUIRES_FRESH_CUSTODY")
                    if fault is not None:fault("BEFORE_ORIGINAL_COMMIT")
        try:
            with patch.object(self.g.engine,"begin",begin_exact),patch.object(self.g.claims,"record_observation",record_exact):
                return self.recovery.apply(identity=self.e.identity,symbol=self.e.symbol,attempt_id=ATTEMPT,proof=proof)
        finally:self.call.reset(token)

    def verify_cancelled(self,c,cap,source):
        result=self.econ(c,cap,cancelled=True)
        p,item,r,j,obs,ack,ed,root=result
        need(self.validate_raw(source,cap,obs,ack))
        cr=one(c,self.g.cancel_proofs,attempt_id=ATTEMPT);side=one(c,self.cancel_source,attempt_id=ATTEMPT)
        payload=self.payload(cap,source)
        need(cr is not None and generic_cancel_row_is_source_proof(row=cr,source=source)
            and side is not None and side["body"]==dump(payload) and side["digest"]==digest(payload)
            and c.execute(sa.select(self.cancel_source.c.attempt_id).limit(2)).scalars().all()==[ATTEMPT])
        return result

    def stage_leg(self,cap,result,source=None):
        p,item,r,j,obs,ack,ed,root=result;e=self.e
        observed=source.observed_at if source is not None else cap.observed
        leg=StageAttemptTerminalAudit(1,ATTEMPT,CLIENT,e.identity.action_key,root.target_digest,None,
            e.scope.trading_date,"KRX",PARENT,obs.requested_qty,obs.cumulative_qty,obs.cumulative_notional,
            "CANCELLED_PARTIAL_FILL" if source is not None else "FILLED",kr_proof_digest(p),KIND,
            p["event_id"],p["event_digest"],item.event.observed_at,datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]),
            ack["native_receipt_digest"],digest(dict(intent=j["kr_native_intent"],token=j["token_digest"],status=j["status"])),
            cap.receipt,ed,source.sha256 if source is not None else digest(capture_payload(cap)),observed,cap.snapshot,cap.revision,source)
        return leg

    def audit(self,cap,source=None,*,balance):
        """Read-only locked terminal diagnostic. No order, stage write or retry."""
        g,e=self.g,self.e
        denied=lambda: (ContinuationAudit("FIXTURE_KR_TERMINAL_UNPROVEN"),StageDiagnostic("STAGE_PROOF_UNPROVEN"))
        try:
            with g.engine.begin() as c:
                w=g._locked(c,g.writer,self.account,"term");h=g._locked(c,g.custody,self.physical,"holding")
                need(w is not None and h is not None and w["epoch"]==e.scope.epoch and w["term"]==1)
                result=self.verify_cancelled(c,cap,source) if source is not None else self.econ(c,cap)
                p,item,r,j,obs,ack,ed,root=result
                need(r["terminal"] is True and (source is not None or obs.cumulative_qty==obs.requested_qty))
                if source is None:need(not c.execute(sa.select(self.cancel_source).limit(1)).first())
                a=one(c,g.actions,action_key=e.identity.action_key);binding=one(c,g.binding,**self.physical)
                need(a is not None and binding is not None and binding["epoch"]==e.scope.epoch and binding["owner"]=="PB1"
                    and binding["lifecycle"]==e.identity.lifecycle_id)
                observed=source.observed_at if source is not None else cap.observed
                bp=h["account_source_proof"]
                need(type(bp) is dict and account_balance_current(h,e.scope,e.identity,1,lambda:self.fx.now,conn=c,gateway=g)
                    and type(balance) is OriginalBalance and balance.verified(market="KR",account_scope=e.identity.account_id,
                        epoch=e.scope.epoch,trade_date=e.scope.trading_date,started=balance.observed_at,ended=self.fx.now)
                    and len(balance.rows)==1 and balance.rows[0].symbol==e.symbol
                    and balance.rows[0].holding==h["holding"] and balance.rows[0].orderable==h["orderable"]
                    and balance.rows_sha256==bp["rows_sha256"] and balance.observed_at.isoformat()==bp["observed"]
                    and bp["source_digest"]==account_source_digest(e.scope,1,bp["source_token"],bp["observed"],balance.rows_sha256)
                    and h["uncertain"] is False and h["uncertain_reason"] is None
                    and h["holding"]==root.initial_holding-obs.cumulative_qty)
                leg=self.stage_leg(cap,result,source)
                act=StageActionAudit(a["action_key"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
                    a["filled_qty_before_attempt"],a["active_attempt_id"],a["action_state"],a["trade_date"])
                custody=ContinuationCustodyAudit("KR",e.identity.account_id,e.scope.epoch,e.identity.lifecycle_id,e.symbol,
                    h["snapshot_id"],h["revision"],h["holding"],h["orderable"],balance.observed_at,self.fx.now,timedelta(seconds=30),
                    False,False,True,0,bp["source_digest"])
                # Native fixture root, receipt and global closed-world debt
                # read above under same locks, no arbitrary external closure.
                audit=audit_continuation(root=root,legs=(leg,),action=act,custody=custody,
                    verify_root=lambda v:v==root,verify_attempt=lambda rr,ll:rr==root and ll==leg,
                    verify_current=lambda rr,ls,aa,hh:rr==root and ls==(leg,) and aa==act and hh==custody)
                return self.project_audit(root,leg,act,custody,audit)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):return denied()
