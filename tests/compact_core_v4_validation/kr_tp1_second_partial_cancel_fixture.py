"""Selected same-day KR ordinal2 partial1/cancel2, orderless remainder2.
Separate immutable mode. No third admission, generic cancel, real source,
production authority or later cumulative receipt in this isolated fixture.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime,timedelta
from decimal import Decimal
from unittest.mock import patch
import json
import sqlalchemy as sa
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence,CancellationCustodyWitness
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from kr_tp1_selective_fake_execution_fixture import need,TypedFixtureReceipt
from kr_tp1_selected_cancel_fixture import (ATTEMPT,one,q,cancel_qty,capture_payload,verify_selected_native_cancel_rows)
from kr_tp1_selected_retry_fixture import (KRRetryProof,KRSelectedRetryFixture,SelectedRetrySettlement,SelectedRetryReceipt,SPEC,KIND)
from tp1_common_orderless_continuation import (dump,digest,hash_text,NativeCancelSourceFixture,StageAttemptTerminalAudit,StageActionAudit,
    ContinuationCustodyAudit,ContinuationAudit,generic_cancel_row_is_source_proof,audit_kr_native_second_cancelled_terminal_fixture)

MODE="PARTIAL1_CANCEL2_FIXTURE_ONLY"
SECOND_CHILD="0000000789"
SECOND_QUERY="fixture-native-ordinal2-cancel-complete-distinct"


@dataclass(frozen=True,kw_only=True)
class KRSecondPartialProof(KRRetryProof):
    attempt_mode:str=MODE
    def payload(self):return super().payload()|{"attempt_mode":self.attempt_mode}


class SelectedSecondPartialSettlement(SelectedRetrySettlement):
    def _kr_pb1_attempt_filled_base(self,c,*,identity,physical,attempt,observation,decision,reservation,custody):
        return self._verified_retry_base(c,identity=identity,physical=physical,attempt=attempt,observation=observation,
            decision=decision,reservation=reservation,custody=custody,expected_manager=KRSecondPartialCancelFixture,expected_cumulative=1)


class SelectedSecondPartialReceipt(SelectedRetryReceipt):
    def __init__(self,x):
        super().__init__(x);self.sell=SelectedSecondPartialSettlement(x)

    def receive_sell(self,**kw):
        # Exact one actual first partial for this distinct mode only.
        # More cumulative receipts require another isolated native proof.
        try:
            x=self.x;book=kw.get("book")
            need(type(x) is KRSecondPartialCancelFixture and x.cancel2 is None and kw.get("identity")==x.identity
                and kw.get("attempt_id")==SPEC.attempt and kw.get("client_key")==SPEC.client
                and kw.get("symbol")==x.symbol and kw.get("broker_order_no")==SPEC.odno and book==x.books.get(SPEC.stage)
                and type(book) is NativeKRSellBook)
            raw=book.rows[-1]
            need(q(raw,"ord_qty")==3 and q(raw,"tot_ccld_qty")==1 and q(raw,"rmn_qty")==2
                and cancel_qty(raw)==q(raw,"rjct_qty")==0)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("FIXTURE_SECOND_PARTIAL_NATIVE_CAPTURE_REQUIRED") from exc
        # Do not traverse the full-only parent's strict quantity gate.
        # Original native receipt runtime still validates actual linked proof
        # via the inherited selected _validate_sell_link and locked inbox.
        return TypedFixtureReceipt.receive_sell(self,**kw)


class SelectedSecondCancelRecovery(IsolatedCancelRecovery):
    def __init__(self,x):
        super().__init__(x.g);self.x=x

    def _proven_partial_settlement(self,c,identity,ack,proof,budget=None):
        if not super()._proven_partial_settlement(c,identity,ack,proof,budget):return False
        x=self.x;ctx=x.cancel_context.get()
        try:
            need(type(x) is KRSecondPartialCancelFixture and ctx is not None and ctx["conn"] is c and ctx["proof"] is proof
                and identity==x.identity and not ctx["inserted"])
            root,first,live,h,a=x.validate_cancel_transition(c,ctx["cap"],ctx["source"])
            need(a==ack and x.cancel_proof(ctx["cap"],ctx["source"],a)==proof)
            ctx["verified"]=(root,first,live,h,a)
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):return False

    def _kr_pb1_cancel_filled_base(self,c,*,identity,physical,attempt_id,proof,reservation,custody,ack):
        x=self.x;ctx=x.cancel_context.get()
        try:
            need(type(x) is KRSecondPartialCancelFixture and ctx is not None and ctx["conn"] is c and ctx.get("verified") is not None
                and c.engine is x.g.engine and c.in_transaction() and ctx["proof"] is proof and not ctx["inserted"]
                and identity==x.identity and physical==x.physical and attempt_id==SPEC.attempt)
            root,first,live,h,a=x.validate_cancel_transition(c,ctx["cap"],ctx["source"])
            need((root,first,live,h,a)==ctx["verified"] and live["r"]==reservation and h==custody and a==ack
                and live["a"]["filled_qty_before_attempt"]==first.filled_qty==2
                and live["a"]["cumulative_filled_qty"]==3 and live["a"]["remaining_target_qty"]==2)
            return first.filled_qty
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_SECOND_CANCEL_BASE_UNPROVEN") from exc


class KRSecondPartialCancelFixture(KRSelectedRetryFixture):
    proof_type=KRSecondPartialProof

    def __init__(self,e,cap,cancel,native_balance):
        super().__init__(e,cap,cancel,native_balance)
        self.receipts=SelectedSecondPartialReceipt(self)
        self.third_prior=ContextVar("selected_kr_third_verified_prior",default=None)
        self.cancel2=None;self.partial_cap=None;self.cancel_context=ContextVar("selected_kr_second_cancel_exact",default=None)
        self.cancel_sidecar=sa.Table("cc_v4_fixture_kr_tp1_ordinal2_cancel_source",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.cancel_recovery=SelectedSecondCancelRecovery(self)

    @contextmanager
    def exact_third_prior(self,c,action,extra):
        # Only the dedicated later fixture calls this historical projection,
        # after independently validating its exact third attempt and own rows.
        # The original two-leg default and all current admission remain closed.
        from kr_tp1_third_final_fixture import THIRD_SPEC
        need(c.engine is self.g.engine and c.in_transaction() and self.third_prior.get() is None
            and action==one(c,self.g.actions,action_key=self.identity.action_key)
            and action["target_qty"]==5 and action["filled_qty_before_attempt"]==3
            and one(c,self.g.attempts,attempt_id=THIRD_SPEC.attempt) is not None
            and type(extra) is list)
        # Never accept arbitrary exclusions from a caller. Independently
        # derive every possible key of the exact third attempt, including
        # the actual receipt and its own application/evidence identity.
        from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
        attempt=THIRD_SPEC.attempt
        expected=[(self.g.attempts,"attempt_id",attempt),(self.g.reservations,"attempt_id",attempt),
            (self.rt._sell.outcomes,"attempt_id",attempt)]
        for tab in (self.g.dispatch_journal,self.g.ack_bindings):
            if one(c,tab,attempt_id=attempt) is not None:expected.append((tab,"attempt_id",attempt))
        rows=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.attempt_id==attempt).limit(2)).mappings().all()
        need(len(rows)<=1)
        if rows:
            rr=rows[0];_,actual,obs,a,phys=_decode_sell_receipt(rr,rr["digest"])
            need(actual==self.identity and a==attempt and phys==self.physical and obs.client_order_key==THIRD_SPEC.client)
            expected.append((self.g.receipts,"digest",rr["digest"]))
            key=canonical_settlement_key(obs);eid=_evidence_id(obs)
            if one(c,applications,settlement_key=key) is not None:expected.append((applications,"settlement_key",key))
            if one(c,evidence,evidence_id=eid) is not None:expected.append((evidence,"evidence_id",eid))
        need(len(extra)==len(expected) and all(any(t is et and k==ek and v==ev for et,ek,ev in expected) for t,k,v in extra)
            and len({(id(t),k,v) for t,k,v in extra})==len(expected))
        token=self.third_prior.set((c,action,tuple(extra)))
        try:yield
        finally:self.third_prior.reset(token)

    def additional_verified_own(self,c,live):
        ctx=self.third_prior.get()
        if ctx is None:return []
        need(ctx[0] is c and live["a"]==ctx[1])
        return list(ctx[2])

    def active_matrix(self,c,r,t):
        ctx=self.third_prior.get()
        if ctx is not None:
            from kr_tp1_third_final_fixture import THIRD_SPEC
            a=one(c,self.g.actions,action_key=self.identity.action_key)
            need(ctx[0] is c and a==ctx[1] and a["target_qty"]==5 and a["filled_qty_before_attempt"]==3
                and r["terminal"] is True and r["filled"]==t["cumulative_filled_qty"]==1
                and t["authoritative"] is True and t["attempt_state"]=="CANCELLED_PARTIAL_FILL"
                and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1"
                and c.execute(sa.select(self.g.attempts.c.attempt_id).where(self.g.attempts.c.action_key==self.identity.action_key)
                    .order_by(self.g.attempts.c.attempt_no)).scalars().all()==[ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt])
            return a
        state=t["attempt_state"]
        if state not in ("PARTIALLY_FILLED","CANCELLED_PARTIAL_FILL"):
            # This distinct mode cannot promote a full second receipt.
            need(state!="FILLED")
            return super().active_matrix(c,r,t)
        a=self.root_action(c)
        need(r["filled"]==t["cumulative_filled_qty"]==1 and t["authoritative"] is True
            and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1"
            and a["action_state"]=="PARTIALLY_SATISFIED" and a["cumulative_filled_qty"]==3 and a["remaining_target_qty"]==2)
        if state=="PARTIALLY_FILLED":need(r["terminal"] is False and a["active_attempt_id"]==SPEC.attempt)
        else:need(r["terminal"] is True and a["active_attempt_id"] is None)
        return a

    def own_economics(self,c,spec,identity,p,r,j,*,require_terminal=False):
        need(spec==SPEC and p["attempt_mode"]==MODE)
        t=one(c,self.g.attempts,attempt_id=SPEC.attempt)
        need(t is not None)
        return self._own_economics_exact(c,spec,identity,p,r,j,expected_cumulative=1,
            expected_terminal=t["attempt_state"]=="CANCELLED_PARTIAL_FILL",require_terminal=require_terminal)

    def source_payload(self,cap,source):
        return dict(kind="KR_SELECTED_SECOND_CANCEL_FIXTURE_V1",mode=MODE,source=source.payload(),fill=capture_payload(cap),
            source_digest=source.sha256,fixture_only=True,real_order_authorized=False)

    def second_cancel_extra(self,c,p,item,r,t,j,obs):
        g=self.g
        if t["attempt_state"]!="CANCELLED_PARTIAL_FILL":
            need(one(c,g.cancel_proofs,attempt_id=SPEC.attempt) is None and not c.execute(sa.select(self.cancel_sidecar).limit(1)).first())
            return []
        cap=self.partial_cap;source=self.cancel2
        need(cap is not None and source is not None and obs is not None and obs.cumulative_qty==1)
        ack=one(c,g.ack_bindings,attempt_id=SPEC.attempt);rr=one(c,g.receipts,digest=cap.receipt)
        need(rr is not None and rr["state"]=="APPLIED" and ack is not None
            and verify_selected_native_cancel_rows(source,cap,obs,ack,identity=self.identity,symbol=self.symbol,scope=self.scope,
                attempt_id=SPEC.attempt,client_key=SPEC.client,parent_odno=SPEC.odno,child_odno=SECOND_CHILD))
        row=one(c,g.cancel_proofs,attempt_id=SPEC.attempt);side=one(c,self.cancel_sidecar,attempt_id=SPEC.attempt)
        payload=self.source_payload(cap,source)
        need(row is not None and generic_cancel_row_is_source_proof(row=row,source=source)
            and side is not None and side["body"]==dump(payload) and side["digest"]==digest(payload)
            and c.execute(sa.select(self.cancel_sidecar.c.attempt_id).limit(2)).scalars().all()==[SPEC.attempt])
        return [(g.cancel_proofs,"attempt_id",SPEC.attempt)]

    def capture_cancel(self,cap,*,read_book):
        need(self.partial_cap is None and self.cancel2 is None and callable(read_book))
        with self.g.engine.begin() as c:
            root,first,live,h=self.chain(c,current=False)
            need(live["t"]["attempt_state"]=="PARTIALLY_FILLED" and live["obs"] is not None
                and cap.book==self.books[SPEC.stage] and cap.ack==self.acks[SPEC.stage]
                and cap.snapshot==h["snapshot_id"] and cap.revision==h["revision"] and h["holding"]==2 and h["uncertain"] is True)
            ack=one(c,self.g.ack_bindings,attempt_id=SPEC.attempt);obs=live["obs"]
        started=self.fx.now;raw_response=read_book(scope=self.scope,symbol=self.symbol,all_exchanges=True);observed=self.fx.now
        need(type(raw_response) is bytes and 0<len(raw_response)<=262144 and cap.observed<started<=observed
            and observed-started<=timedelta(seconds=10))
        raw=raw_response.decode("utf-8");body=json.loads(raw)
        need(dump(body)==raw and body["query_id"]==SECOND_QUERY)
        candidate=NativeCancelSourceFixture("KR",self.identity.account_id,self.symbol,self.scope.epoch,self.identity.lifecycle_id,
            self.identity.action_key,SPEC.attempt,SPEC.client,self.scope.trading_date,"KRX",SPEC.odno,SECOND_CHILD,3,1,2,0,
            observed,body["query_id"],1,raw,hash_text(raw),ack["native_receipt_digest"],cap.receipt,obs.cumulative_notional,cap.snapshot,cap.revision)
        need(verify_selected_native_cancel_rows(candidate,cap,obs,ack,identity=self.identity,symbol=self.symbol,scope=self.scope,
            attempt_id=SPEC.attempt,client_key=SPEC.client,parent_odno=SPEC.odno,child_odno=SECOND_CHILD))
        self.partial_cap=cap;self.cancel2=candidate
        return candidate

    def cancel_proof(self,cap,source,ack):
        return TerminalCancellationEvidence(SPEC.odno,SECOND_CHILD,SPEC.client,self.scope.trading_date,"KRX",3,1,2,0,source.sha256,True,
            CancellationCustodyWitness(1,cap.revision,cap.snapshot,2,source.applied_notional,ack["proof_digest"]))

    def validate_cancel_transition(self,c,cap,source):
        need(cap==self.partial_cap and source==self.cancel2 and cap is not None and source is not None)
        root,first,live,h=self.chain(c,current=False);g=self.g
        ack=one(c,g.ack_bindings,attempt_id=SPEC.attempt);rr=one(c,g.receipts,digest=cap.receipt)
        need(live["p"]["attempt_mode"]==MODE and live["t"]["attempt_state"]=="PARTIALLY_FILLED"
            and live["r"]["terminal"] is False and live["r"]["filled"]==1 and live["obs"] is not None
            and live["obs"].requested_qty==3 and live["obs"].cumulative_qty==1
            and rr is not None and rr["state"]=="APPLIED" and cap.book==self.books[SPEC.stage] and cap.ack==self.acks[SPEC.stage]
            and h["snapshot_id"]==cap.snapshot==live["p"]["custody_snapshot_id"]
            and h["revision"]==cap.revision==live["p"]["custody_revision"]+1 and h["holding"]==h["orderable"]==2
            and h["uncertain"] is True and h["uncertain_reason"]=="FILL_REQUIRES_FRESH_CUSTODY"
            and source.observed_at<=self.fx.now and ack is not None
            and verify_selected_native_cancel_rows(source,cap,live["obs"],ack,identity=self.identity,symbol=self.symbol,scope=self.scope,
                attempt_id=SPEC.attempt,client_key=SPEC.client,parent_odno=SPEC.odno,child_odno=SECOND_CHILD))
        return root,first,live,h,ack

    def allow_selected_cancel(self,recovery,kw):
        ctx=self.cancel_context.get()
        return (recovery is self.cancel_recovery and ctx is not None and kw.get("identity")==self.identity
            and kw.get("attempt_id")==SPEC.attempt and kw.get("symbol")==self.symbol and kw.get("proof") is ctx["proof"])

    def apply_cancel(self,cap,source,*,fault=None):
        need(self._installed and self.cancel_context.get() is None)
        try:
            with self.g.engine.connect() as c:root,first,live,h,ack=self.validate_cancel_transition(c,cap,source)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):
            return "FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN"
        proof=self.cancel_proof(cap,source,ack);payload=self.source_payload(cap,source)
        ctx=dict(proof=proof,source=source,cap=cap,conn=None,verified=None,inserted=False)
        token=self.cancel_context.set(ctx);old_begin=self.g.engine.begin;record=self.g.claims.record_observation
        def record_exact(identity,**kw):
            need(ctx["verified"] is not None and not ctx["inserted"] and identity==self.identity
                and kw==dict(attempt_id=SPEC.attempt,state="CANCELLED",cumulative_filled_qty=1,authoritative=True,_conn=ctx["conn"]))
            result=record(identity,**kw)
            need(result.active_attempt_id is None and result.cumulative_filled_qty==3 and result.remaining_target_qty==2
                and result.target_qty==5 and result.action_state=="PARTIALLY_SATISFIED")
            ctx["conn"].execute(self.cancel_sidecar.insert().values(attempt_id=SPEC.attempt,body=dump(payload),digest=digest(payload)))
            ctx["inserted"]=True
            if fault is not None:fault("AFTER_SIDECAR")
            return result
        @contextmanager
        def begin_exact():
            need(ctx["conn"] is None)
            with old_begin() as c:
                ctx["conn"]=c;yield c
                if ctx["inserted"]:
                    root,first,live,h=self.chain(c,current=False)
                    need(live["t"]["attempt_state"]=="CANCELLED_PARTIAL_FILL" and live["r"]["terminal"] is True
                        and live["a"]["cumulative_filled_qty"]==3 and live["a"]["remaining_target_qty"]==2
                        and h["snapshot_id"]==cap.snapshot and h["revision"]==cap.revision+1
                        and h["holding"]==h["orderable"]==2 and h["uncertain"] is True
                        and h["uncertain_reason"]=="TERMINAL_REQUIRES_FRESH_CUSTODY")
                    if fault is not None:fault("BEFORE_ORIGINAL_COMMIT")
        try:
            with patch.object(self.g.engine,"begin",begin_exact),patch.object(self.g.claims,"record_observation",record_exact):
                result=self.cancel_recovery.apply(identity=self.identity,symbol=self.symbol,attempt_id=SPEC.attempt,proof=proof)
            if result=="CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED":
                need(ctx["inserted"]);self.closed[SPEC.stage]=cap
            return result
        finally:self.cancel_context.reset(token)

    def second_leg(self,c,root,first,live):
        cap=self.partial_cap;source=self.cancel2;obs=live["obs"];p=live["p"];item=live["item"];j=live["j"]
        need(cap is not None and source is not None and live["t"]["attempt_state"]=="CANCELLED_PARTIAL_FILL"
            and live["r"]["terminal"] is True and obs is not None and obs.cumulative_qty==1)
        ack=one(c,self.g.ack_bindings,attempt_id=SPEC.attempt);rr=one(c,self.g.receipts,digest=cap.receipt)
        app=one(c,applications,settlement_key=canonical_settlement_key(obs));ev=one(c,evidence,evidence_id=_evidence_id(obs))
        need(ack is not None and rr is not None and rr["state"]=="APPLIED" and app is not None and ev is not None
            and cap.receipt==rr["digest"] and cap.snapshot==p["custody_snapshot_id"] and cap.revision==p["custody_revision"]+1)
        ed=digest(dict(receipt=cap.receipt,native_proof=rr["native_kr_book_proof"]["digest"],settlement_key=app["settlement_key"],
            evidence_id=ev["evidence_id"],qty=1,notional=str(int(obs.cumulative_notional)),row_digest=obs.evidence_digest))
        return StageAttemptTerminalAudit(2,SPEC.attempt,SPEC.client,self.identity.action_key,root.target_digest,
            first.terminal_chain_digest(root),self.scope.trading_date,"KRX",SPEC.odno,3,1,obs.cumulative_notional,
            "CANCELLED_PARTIAL_FILL",kr_proof_digest(p),KIND,p["event_id"],p["event_digest"],item.event.observed_at,
            datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]),ack["native_receipt_digest"],
            digest(dict(intent=j["kr_native_intent"],token=j["token_digest"],status=j["status"])),cap.receipt,ed,
            source.sha256,source.observed_at,cap.snapshot,cap.revision,source)

    def remaining_evidence(self,c):
        root,first,live,h=self.chain(c,current=False);self.current_inventory(c,h,2)
        second=self.second_leg(c,root,first,live);cap=self.partial_cap
        need(self.closed.get(SPEC.stage)==cap and h["revision"]>cap.revision+1 and h["snapshot_id"]!=cap.snapshot
            and self.balance.observed_at>self.cancel2.observed_at)
        a=live["a"];p=live["p"];bp=h["account_source_proof"]
        proof=self.expected_proof(root,first,live["item"],p["custody_snapshot_id"],p["custody_revision"])
        need(type(proof) is KRSecondPartialProof and proof.payload()==p and proof.attempt_mode==MODE)
        act=StageActionAudit(a["action_key"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
            a["filled_qty_before_attempt"],a["active_attempt_id"],a["action_state"],a["trade_date"])
        custody=ContinuationCustodyAudit("KR",self.identity.account_id,self.scope.epoch,self.identity.lifecycle_id,self.symbol,
            h["snapshot_id"],h["revision"],h["holding"],h["orderable"],self.balance.observed_at,self.fx.now,timedelta(seconds=30),
            False,False,True,0,bp["source_digest"])
        return root,first,second,proof,act,custody

    def read_remainder(self):
        try:
            with self.g.engine.begin() as c:
                root,first,second,proof,act,custody=self.remaining_evidence(c)
                def actual_second(r,l,s,p):
                    # Mandatory independent market callback under same writer
                    # re-reads original ACK/book/economics/cancel and current
                    # actual account generation, not an arbitrary bool.
                    rr,ll,ss,pp,aa,hh=self.remaining_evidence(c)
                    return (rr,ll,ss,pp,aa,hh)==(r,l,s,p,act,custody)
                return audit_kr_native_second_cancelled_terminal_fixture(root=root,legs=(first,second),action=act,custody=custody,
                    second_proof=proof,verify_root=lambda r:r==root,verify_attempt=lambda r,l:r==root and l in (first,second),
                    verify_current=lambda r,ls,a,h:r==root and ls==(first,second) and a==act and h==custody,
                    verify_actual_second_proof=actual_second)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict):
            return ContinuationAudit("FIXTURE_SECOND_CANCEL_TERMINAL_UNPROVEN")
