"""Validation-only prospective third raw source capture at exact original
native transaction boundaries. No old source retrofit, process authority,
real order, fourth or product adoption.
"""
from contextlib import contextmanager,ExitStack
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime
import json
import sqlalchemy as sa
from unittest.mock import patch
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,verify_original_ack
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,verify_native_kr_book_proof,native_kr_book_proof
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from kr_tp1_third_final_fixture import KRThirdFinalFixture,KRThirdFinalProof,THIRD_SPEC,SelectedThirdSettlement
from kr_tp1_selected_cancel_fixture import one
from kr_tp1_selective_fake_execution_fixture import need
from tp1_common_orderless_continuation import dump,digest,hash_text

PHASES=("ADMISSION","ACK","PENDING","TERMINAL")
DOMAIN="KR_ORDINAL3_PROSPECTIVE_RAW_SOURCE_FIXTURE_V1"

def raw_ack(a):
    need(type(a) is RetainedKRAck)
    return dict(source=a.source,authoritative=a.authoritative, intent=a.intent,dispatch_token_digest=a.dispatch_token_digest,
        received_at=a.received_at.isoformat(),response=a.response)

def raw_book(b):
    need(type(b) is NativeKRSellBook)
    return dict(account=b.account_scope,epoch=b.trading_epoch_id,day=b.original_date.isoformat(),query_id=b.query_id,pages=b.pages,
        rows=list(b.rows),rows_sha256=b.rows_sha256,source=b.source,verified=b.verified,complete=b.complete)

def prior_capture(cap,cancel):
    # Retain actually available, already independently verified prior raw
    # witnesses at NEW third admission. Not atomic capture of older events,
    # no retrofit of any missing prior source and no authentication claim.
    return dict(receipt=cap.receipt,book=raw_book(cap.book),ack=raw_ack(cap.ack),
        observed=cap.observed.isoformat(),snapshot=cap.snapshot,revision=cap.revision,
        cancel=cancel.payload(),retention_semantics="ACTUAL_AVAILABLE_PRIOR_RAW_AT_NEW_THIRD_ADMISSION",
        actual_source_authenticated=False)

class ProspectiveThird:
    def __init__(self,m):
        need(type(m) is KRThirdFinalFixture)
        self.m=m;self.g=m.g;self.rt=m.rt;self.meta=sa.MetaData()
        self.table=sa.Table("cc_v4_fixture_kr_tp1_ordinal3_raw_source",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("phase",sa.String,primary_key=True),
            sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.fault=ContextVar("prospective_third_fault",default=None)
        self.source_clock=ContextVar("prospective_third_original_source_clock",default=None)
        self.retained_inputs={}
        self.active=False

    def prefix(self,c):
        rows=c.execute(sa.select(self.table).limit(5)).mappings().all()
        need(len(rows)<=4 and all(r["attempt_id"]==THIRD_SPEC.attempt and r["phase"] in PHASES for r in rows))
        by={r["phase"]:r for r in rows};need(len(by)==len(rows) and set(by)==set(PHASES[:len(by)]))
        out=[];previous=None;prior_clock=None
        for phase in PHASES[:len(by)]:
            r=by[phase];b=json.loads(r["body"]);when=datetime.fromisoformat(b["captured_at"])
            need(r["body"]==dump(b) and r["digest"]==digest(b) and b["domain"]==DOMAIN
                and b["phase"]==phase and b["attempt_id"]==THIRD_SPEC.attempt and b["client_key"]==THIRD_SPEC.client
                and b["action_key"]==self.m.identity.action_key and b["account"]==self.m.identity.account_id and b["symbol"]==self.m.symbol
                and b["trade_date"]==self.m.scope.trading_date.isoformat() and b["epoch"]==self.m.scope.epoch
                and b["prior_digest"]==previous and b["fixture_only"] is True and b["order_authorized"] is False
                and when.tzinfo is not None and (prior_clock is None or prior_clock<=when))
            out.append((b,r["digest"]));previous=r["digest"];prior_clock=when
        return tuple(out)

    def store(self,c,phase,payload,*,inserted,when=None):
        need(self.active and c.engine is self.g.engine and c.in_transaction() and type(inserted) is bool)
        vals=self.prefix(c);index=PHASES.index(phase);now=self.m.fx.now if when is None else when
        need(now.tzinfo is not None)
        if not inserted:
            # Existing exact source is audit only, never use a new clock or
            # a changed query/response to overwrite it, never retrofit.
            need(len(vals)>index)
            b,d=vals[index]
            retained_clock=datetime.fromisoformat(b["captured_at"])
            need(b["payload"]==payload and retained_clock<=now)
            if phase=="ACK":need(retained_clock>=datetime.fromisoformat(payload["raw_ack"]["received_at"]))
            return d
        need(len(vals)==index)
        prev=vals[-1][1] if vals else None
        if vals:need(datetime.fromisoformat(vals[-1][0]["captured_at"])<=now)
        b=dict(domain=DOMAIN,phase=phase,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client,
            action_key=self.m.identity.action_key,account=self.m.identity.account_id,symbol=self.m.symbol,trade_date=self.m.scope.trading_date.isoformat(),
            epoch=self.m.scope.epoch,prior_digest=prev,captured_at=now.isoformat(),fixture_only=True,order_authorized=False,payload=payload)
        encoded=dump(b);need(len(encoded)<=1048576)
        d=digest(b);need(c.execute(self.table.insert().values(attempt_id=THIRD_SPEC.attempt,phase=phase,body=encoded,digest=d)).rowcount==1)
        hook=self.fault.get()
        if hook is not None:hook(phase,c)
        return d

    def capture_admission(self,c,*,claim,identity,attempt_id,client_key,native_proof):
        m=self.m
        if identity.action_key!=m.identity.action_key:return None
        ctx=m.explicit.get()
        need(self.active and ctx is not None and ctx["claim"]==claim and ctx["proof"] is native_proof
            and type(native_proof) is KRThirdFinalProof and identity==m.identity and attempt_id==THIRD_SPEC.attempt
            and client_key==THIRD_SPEC.client and ctx["verified"][0] is c and c.in_transaction() and c.engine is self.g.engine)
        root,(first,second),live,h=m.chain(c,current=False);p=live["p"]
        need(p==native_proof.payload() and live["t"]["attempt_state"]=="CREATED"
            and live["r"]["filled"]==0 and live["r"]["terminal"] is False and live["j"] is None
            and h["snapshot_id"]==p["custody_snapshot_id"] and h["revision"]==p["custody_revision"])
        side=one(c,m.bindings,attempt_id=attempt_id)
        self.store(c,"ADMISSION",dict(native_proof=p,native_proof_digest=kr_proof_digest(p),
            native_binding_digest=side["digest"],root_target_body=root.target_body,root_target_digest=root.target_digest,
            first_terminal_chain=first.terminal_chain_digest(root),second_terminal_chain=second.terminal_chain_digest(root),
            prior_first_source_digest=first.cancel.sha256,prior_second_source_digest=second.cancel.sha256,
            prior_first_capture=prior_capture(m.second.cap,m.second.cancel),
            prior_second_capture=prior_capture(m.second.partial_cap,m.second.cancel2),
            event_id=p["event_id"],event_digest=p["event_digest"],snapshot=p["custody_snapshot_id"],revision=p["custody_revision"]),inserted=True)

    def admission(self,c):
        m=self.m;v=self.prefix(c);need(v)
        a=v[0][0]["payload"];out=one(c,self.rt._sell.outcomes,attempt_id=THIRD_SPEC.attempt);side=one(c,m.bindings,attempt_id=THIRD_SPEC.attempt)
        need(out is not None and side is not None and out["native_kr_proof"]==a["native_proof"]
            and out["native_kr_proof_digest"]==a["native_proof_digest"]==kr_proof_digest(a["native_proof"])
            and side["digest"]==a["native_binding_digest"]==digest(m.binding_body(a["native_proof"]))
            and side["body"]==dump(m.binding_body(a["native_proof"]))
            and hash_text(a["root_target_body"])==a["root_target_digest"]==a["native_proof"]["root_target_digest"]
            and a["second_terminal_chain"]==a["native_proof"]["prior_terminal_chain"]
            and a["first_terminal_chain"]==a["native_proof"]["prior_first_terminal_chain"]
            and a["prior_first_capture"]==prior_capture(m.second.cap,m.second.cancel)
            and a["prior_second_capture"]==prior_capture(m.second.partial_cap,m.second.cancel2))
        return v,a

    def ack_payload(self,c,verified):
        m=self.m;raw=m.retention.get()[1];a=one(c,self.g.ack_bindings,attempt_id=THIRD_SPEC.attempt)
        need(type(raw) is RetainedKRAck and raw==m.acks.get(THIRD_SPEC.stage))
        actual=verify_original_ack(identity=m.identity,symbol=m.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client,receipt=raw)
        j=one(c,self.g.dispatch_journal,attempt_id=THIRD_SPEC.attempt)
        need(a is not None and j is not None and verified==actual and actual.intent==j["kr_native_intent"]
            and actual.dispatch_token_digest==j["token_digest"] and actual.broker_order_no==THIRD_SPEC.odno
            and a["native_receipt_digest"]==actual.receipt_digest and a["proof_digest"]==actual.proof_digest
            and a["native_received_at"]==actual.received_at and a["client_key"]==THIRD_SPEC.client
            and a["broker_order_no"]==THIRD_SPEC.odno)
        return dict(raw_ack=raw_ack(raw),native_receipt_digest=actual.receipt_digest,native_proof_digest=actual.proof_digest,
            original_journal_token=j["token_digest"],native_received_at=actual.received_at)

    def capture_ack(self,c,*,identity,physical,attempt_id,client_key,verified_native,inserted):
        m=self.m
        need(self.active and identity==m.identity and physical==m.physical and attempt_id==THIRD_SPEC.attempt
            and client_key==THIRD_SPEC.client and m.retention.get()[0]=="ACK")
        self.admission(c)
        observed=self.source_clock.get()
        need(observed is not None and observed[0]=="ACK" and observed[2]==dump(raw_ack(m.retention.get()[1])))
        now=observed[1];need(now<=m.fx.now and now>=m.retention.get()[1].received_at)
        self.store(c,"ACK",self.ack_payload(c,verified_native),inserted=inserted,when=now)

    def pending_payload(self,c,receipt,obs):
        m=self.m;vals,a=self.admission(c);need(len(vals)>=2)
        book=m.books.get(THIRD_SPEC.stage);raw=m.acks.get(THIRD_SPEC.stage)
        ack=one(c,self.g.ack_bindings,attempt_id=THIRD_SPEC.attempt);j=one(c,self.g.dispatch_journal,attempt_id=THIRD_SPEC.attempt)
        need(ack is not None and j is not None and type(raw) is RetainedKRAck and type(book) is NativeKRSellBook)
        got=verify_original_ack(identity=m.identity,symbol=m.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client,receipt=raw)
        saved=vals[1][0]["payload"]
        need(saved["raw_ack"]==raw_ack(raw) and saved["native_receipt_digest"]==ack["native_receipt_digest"]==got.receipt_digest
            and saved["native_proof_digest"]==ack["proof_digest"]==got.proof_digest and got.intent==j["kr_native_intent"]
            and saved["native_received_at"]==ack["native_received_at"]==got.received_at
            and datetime.fromisoformat(vals[1][0]["captured_at"])>=raw.received_at
            and got.dispatch_token_digest==j["token_digest"] and saved["original_journal_token"]==j["token_digest"])
        body,identity,actual,attempt,physical=_decode_sell_receipt(receipt,receipt["digest"])
        need(identity==m.identity and actual==obs and attempt==THIRD_SPEC.attempt and physical==m.physical
            and obs.cumulative_qty==obs.requested_qty==2 and obs.broker_order_no==THIRD_SPEC.odno
            and book.rows_sha256==raw_rows_digest(book.rows) and list(book.rows[:-1])==m.cutoff.rows and len(book.rows)==7
            and obs.evidence_digest==raw_rows_digest((book.rows[-1],))
            and receipt["native_kr_book_proof"]==native_kr_book_proof(identity=m.identity,symbol=m.symbol,obs=obs,book=book,raw=None)
            and verify_native_kr_book_proof(receipt["native_kr_book_proof"],body=body))
        return dict(receipt_digest=receipt["digest"],receipt_body=body,native_kr_book_proof=receipt["native_kr_book_proof"],raw_book=raw_book(book))

    def capture_pending(self,c,*,identity,physical,attempt_id,observation,body,digest,native_proof,inserted):
        m=self.m
        need(self.active and identity==m.identity and physical==m.physical and attempt_id==THIRD_SPEC.attempt
            and m.retention.get()[0]=="RECEIVE" and m.retention.get()[1]==m.books.get(THIRD_SPEC.stage))
        observed=self.source_clock.get()
        need(observed is not None and observed[0]=="PENDING" and observed[2]==dump(raw_book(m.retention.get()[1])))
        now=observed[1];need(now<=m.fx.now and now>=m.acks[THIRD_SPEC.stage].received_at)
        rr=one(c,self.g.receipts,digest=digest)
        need(rr is not None and rr["body"]==body and rr["native_kr_book_proof"]==native_proof
            and (rr["state"]=="PENDING" if inserted else rr["state"] in ("PENDING","APPLIED")))
        self.store(c,"PENDING",self.pending_payload(c,rr,observation),inserted=inserted,when=now)

    def before_apply(self,c,observation):
        vals,_=self.admission(c);need(len(vals)==3)
        rr=one(c,self.g.receipts,digest=vals[2][0]["payload"]["receipt_digest"])
        need(rr is not None and rr["state"]=="PENDING" and vals[2][0]["payload"]==self.pending_payload(c,rr,observation))

    def terminal_payload(self,c,receipt,observation):
        m=self.m;vals,a=self.admission(c);need(len(vals)>=3)
        rr=one(c,self.g.receipts,digest=receipt["digest"]);need(rr is not None and rr["state"]=="APPLIED")
        need(vals[2][0]["payload"]==self.pending_payload(c,rr,observation))
        h=m.locked(c);r=one(c,self.g.reservations,attempt_id=THIRD_SPEC.attempt);t=one(c,self.g.attempts,attempt_id=THIRD_SPEC.attempt)
        action=one(c,self.g.actions,action_key=m.identity.action_key);app=one(c,applications,settlement_key=canonical_settlement_key(observation))
        ev=one(c,evidence,evidence_id=_evidence_id(observation))
        p=a["native_proof"]
        need(r["terminal"] is True and r["filled"]==2 and t["attempt_state"]=="FILLED" and t["cumulative_filled_qty"]==2
            and action["target_qty"]==action["cumulative_filled_qty"]==5 and action["remaining_target_qty"]==0
            and action["active_attempt_id"] is None and action["action_state"]=="SATISFIED"
            and app["applied_qty"]==2 and app["applied_notional"]==observation.cumulative_notional
            and ev["evidence_id"]==app["last_evidence_id"] and ev["evidence_digest"]==observation.evidence_digest
            and h["snapshot_id"]==p["custody_snapshot_id"] and h["revision"]==p["custody_revision"]+1
            and h["holding"]==h["orderable"]==0 and h["uncertain"] is True)
        return dict(receipt_digest=rr["digest"],native_book_proof_digest=rr["native_kr_book_proof"]["digest"],
            settlement_key=app["settlement_key"],evidence_id=ev["evidence_id"],stage_filled=5,attempt_filled=2,
            cumulative_notional=str(int(observation.cumulative_notional)),snapshot=h["snapshot_id"],revision=h["revision"],
            holding=h["holding"],orderable=h["orderable"],uncertain=h["uncertain"],uncertain_reason=h["uncertain_reason"],
            clock_semantics="LOCAL_AFTER_ORIGINAL_FINALIZER_BEFORE_COMMIT_NOT_EXCHANGE_FILL")

    def capture_terminal(self,c,*,identity,physical,attempt_id,observation,receipt,replayed):
        m=self.m;need(self.active and identity==m.identity and physical==m.physical and attempt_id==THIRD_SPEC.attempt and replayed is False)
        seen=self.m.receipts.sell.apply_seen.get()
        need(self.original_call(c,attempt_id) and seen is not None and seen[0] is c and seen[1] is c.get_transaction()
            and seen[2] is c.get_nested_transaction() and seen[3]==receipt["digest"] and seen[4]==observation)
        self.store(c,"TERMINAL",self.terminal_payload(c,receipt,observation),inserted=True)

    def verify_terminal_history(self,c,receipt_digest):
        m=self.m;vals,a=self.admission(c);need(len(vals)==4)
        rr=one(c,self.g.receipts,digest=receipt_digest);need(rr is not None and rr["state"]=="APPLIED")
        _,identity,obs,attempt,physical=_decode_sell_receipt(rr,receipt_digest)
        need(identity==m.identity and attempt==THIRD_SPEC.attempt and physical==m.physical
            and vals[2][0]["payload"]==self.pending_payload(c,rr,obs))
        t=vals[3][0]["payload"];clock=datetime.fromisoformat(vals[3][0]["captured_at"])
        app=one(c,applications,settlement_key=canonical_settlement_key(obs));ev=one(c,evidence,evidence_id=_evidence_id(obs))
        need(t["receipt_digest"]==receipt_digest and t["native_book_proof_digest"]==rr["native_kr_book_proof"]["digest"]
            and t["settlement_key"]==app["settlement_key"] and t["evidence_id"]==ev["evidence_id"]==app["last_evidence_id"]
            and t["stage_filled"]==5 and t["attempt_filled"]==app["applied_qty"]==obs.cumulative_qty==2
            and t["cumulative_notional"]==str(int(obs.cumulative_notional)) and t["holding"]==t["orderable"]==0 and t["uncertain"] is True
            and t["snapshot"]==a["snapshot"] and t["revision"]==a["revision"]+1
            and t["clock_semantics"]=="LOCAL_AFTER_ORIGINAL_FINALIZER_BEFORE_COMMIT_NOT_EXCHANGE_FILL"
            and clock<=m.fx.now)
        cap=m.closed.get(THIRD_SPEC.stage)
        if cap is not None:
            need(cap.receipt==receipt_digest and cap.snapshot==t["snapshot"] and cap.revision==t["revision"] and cap.observed==clock)
        else:
            # Native same-digest immediate replay happens before the
            # fixture caller constructs its after-return memory cap.
            h=m.locked(c)
            need(h["snapshot_id"]==t["snapshot"] and h["revision"]==t["revision"] and h["holding"]==h["orderable"]==0 and h["uncertain"] is True)

    def original_call(self,c,attempt):
        # Selected actual settlement's original per-call receipt context
        # remains set through its native finalizer, even after apply witness.
        return (c.engine is self.g.engine and c.in_transaction()
            and self.m.receipts.sell.receipt_call.get()==(self.m.identity,self.m.symbol,attempt))

    def capture_source(self,phase,provider):
        # Retain exactly the independent fake native callback response and
        # local clock at return, before any later parsing/binding. Never
        # restamp on receipt retry or reconstruct from a stored digest.
        m=self.m
        need(self.active and phase in ("ACK","PENDING") and phase not in self.retained_inputs and callable(provider))
        returned=provider();clock=m.fx.now;raw=deepcopy(returned)
        if phase=="ACK":
            need(type(raw) is RetainedKRAck and raw.received_at<=clock)
            encoded=dump(raw_ack(raw));m.acks[THIRD_SPEC.stage]=raw
        else:
            need(type(raw) is NativeKRSellBook and "ACK" in self.retained_inputs
                and raw.rows_sha256==raw_rows_digest(raw.rows))
            encoded=dump(raw_book(raw));m.books[THIRD_SPEC.stage]=raw
        self.retained_inputs[phase]=(phase,clock,encoded)
        return raw

    @contextmanager
    def observed_source(self,phase):
        try:
            value=self.retained_inputs[phase];m=self.m
            encoded=dump(raw_ack(m.acks[THIRD_SPEC.stage])) if phase=="ACK" else dump(raw_book(m.books[THIRD_SPEC.stage]))
            need(self.source_clock.get() is None and phase in ("ACK","PENDING") and value[0]==phase and value[2]==encoded
                and value[1]<=m.fx.now)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("FIXTURE_PROSPECTIVE_SOURCE_CALLBACK_CAPTURE_UNPROVEN") from exc
        token=self.source_clock.set(value)
        try:yield
        finally:self.source_clock.reset(token)

    @contextmanager
    def inject(self,callback):
        need(self.fault.get() is None)
        token=self.fault.set(callback)
        try:yield
        finally:self.fault.reset(token)

    @contextmanager
    def installed(self):
        m=self.m;need(not self.active)
        original_sell=m.receipts.sell;actual_preio=m.complete_preio_roots
        def preio(c,p,r,j):
            actual_preio(c,p,r,j)
            vs,a=self.admission(c)
            need(len(vs)==1 and m.admission==(dump(a["native_proof"]),a["native_proof_digest"]))
        m.receipts.sell=ProspectiveSettlement(m,self)
        self.active=True
        try:
            with patch.object(self.rt._sell,"_fixture_capture_kr_admission",side_effect=self.capture_admission),patch.object(m,"complete_preio_roots",new=preio):
                yield
        finally:
            self.active=False;m.receipts.sell=original_sell

class ProspectiveSettlement(SelectedThirdSettlement):
    def __init__(self,m,source):
        super().__init__(m);self.source=source;self.applied_replay=ContextVar("prospective_third_applied_replay",default=None)
        self.apply_seen=ContextVar("prospective_third_actual_apply",default=None)

    def drain(self,digest,**kw):
        with self.engine.connect() as c:
            rr=one(c,self.g.receipts,digest=digest);need(rr is not None)
        token=self.applied_replay.set(digest if rr["state"]=="APPLIED" else None)
        seen_token=self.apply_seen.set(None)
        try:return super().drain(digest,**kw)
        finally:
            self.apply_seen.reset(seen_token);self.applied_replay.reset(token)

    def typed(self,c,identity,physical,attempt):
        result=super().typed(c,identity,physical,attempt)
        replay=self.applied_replay.get()
        if replay is not None:
            try:self.source.verify_terminal_history(c,replay)
            except (ValueError,KeyError,TypeError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
                raise SettlementConflict("FIXTURE_PROSPECTIVE_TERMINAL_SOURCE_UNPROVEN") from exc
        return result

    def _safe(self,fn,*a,**kw):
        try:return fn(*a,**kw)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_PROSPECTIVE_RAW_SOURCE_UNPROVEN") from exc

    def _fixture_capture_kr_ack(self,c,**kw):return self._safe(self.source.capture_ack,c,**kw)
    def _fixture_capture_kr_receipt(self,c,**kw):return self._safe(self.source.capture_pending,c,**kw)
    def _fixture_capture_kr_terminal(self,c,**kw):return self._safe(self.source.capture_terminal,c,**kw)

    def _kr_pb1_attempt_filled_base(self,c,**kw):
        base=super()._kr_pb1_attempt_filled_base(c,**kw)
        self._safe(self.source.before_apply,c,kw["observation"])
        ctx=self.x.atomic_apply.get()
        if not (ctx is not None and ctx[0] is c and ctx[3]==kw["observation"] and self.apply_seen.get() is None):
            raise SettlementConflict("FIXTURE_PROSPECTIVE_ACTUAL_ATOMIC_APPLY_UNPROVEN")
        self.apply_seen.set((c,c.get_transaction(),c.get_nested_transaction(),ctx[2],kw["observation"]))
        return base
