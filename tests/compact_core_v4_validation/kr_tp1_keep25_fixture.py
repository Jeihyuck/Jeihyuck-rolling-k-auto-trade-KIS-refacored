"""Actual fresh single-BUY KEEP25 validation-only source and typed prefix.
No old-cycle enrollment, no product stage/dispatch authority, no real source.
"""
from dataclasses import dataclass
from datetime import datetime,date,timedelta
from decimal import Decimal
import json
import sqlalchemy as sa
from kr_tp1_selective_fake_execution_fixture import (KRSelectiveFakeFixture,KRSelectiveTP1FixtureProof,
    PROOF_FIELDS,ClosedPriorRootsReadOnly,need,KIND)
from kr_tp1_selected_cancel_fixture import KRFixtureCancellationAudit,StageDiagnostic,stage_diagnostic
from kr_tp1_prior_stop_fixture_proof import _book_rows,_book_witness,_buy_row,dg,read_same_day_history_fixture
from tp1_common_target_fixture_registry import FixtureDecision,FixtureRegistry,dump,digest
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from kr_tp1_candidate_bridge import kr_target_review_binding
from trader.compact_core_v4.kr_selective_tp1_review import KRPreTP1StopHistory
from trader.compact_core_v4.kr_buy_native_amount import verify_linked_native_buy_book
from trader.compact_core_v4.settlement_inbox import _digest
from trader.compact_core_v4.buy_settlement_inbox import buy_receipt_body
from trader.settlement.schema import applications,evidence
from trader.settlement.core import ExactKRCumulativeBuyObservation,canonical_settlement_key,_evidence_id

REASON="STRICT_PRIOR_HIGH_BREAKOUT"
PREFIX_KIND="KR_TYPED_KEEP25_FIRST_STAGE_PREFIX_FIXTURE_V1"

def verify_buy_only(c,*,runtime,buy):
    """Bounded exact global fixture inventory, never a production account rule.
    Original full typed BUY enrollment verifier ran in same caller transaction;
    additionally bind its original partial receipt/evidence and reject all
    orphan sell/journal/receipt/economic/cancel/no-send roots.
    """
    g=runtime._gateway;ident=buy.context.identity;attempt=buy.context.attempt_id
    def rows(t,n):return c.execute(sa.select(t).limit(n)).mappings().all()
    def unique(t,k,v):
        rr=rows(t,len(v)+1);need(len(rr)==len(v) and {x[k] for x in rr}==v)
        return {x[k]:x for x in rr}
    a=unique(g.actions,"action_key",{ident.action_key})[ident.action_key]
    t=unique(g.attempts,"attempt_id",{attempt})[attempt]
    j=unique(g.dispatch_journal,"attempt_id",{attempt})[attempt]
    ack=unique(g.ack_bindings,"attempt_id",{attempt})[attempt]
    unique(runtime._cash_gate.reserved,"attempt_id",{attempt})
    unique(runtime._cash_gate.cash_refreshes,"attempt_id",{attempt})
    unique(runtime._buy.outcomes,"attempt_id",{attempt})
    need(not rows(g.reservations,1) and not rows(runtime._sell.outcomes,1)
        and not rows(g.cancel_proofs,1) and not rows(g.local_no_send,1)
        and not rows(g.tqqq_cancel_proofs,1) and not rows(g.tqqq_exit_proofs,1)
        and not rows(g.us_runner_proofs,1) and not rows(g.us_runner_quote_refresh,1)
        and not rows(runtime._cash_gate.sell_cash_refreshes,1))
    need(a["action_state"]=="SATISFIED" and a["active_attempt_id"] is None and a["target_qty"]==a["cumulative_filled_qty"]==buy.verified_applied_qty
        and a["remaining_target_qty"]==0 and t["attempt_state"]=="FILLED" and t["authoritative"] is True
        and t["requested_qty"]==t["cumulative_filled_qty"]==buy.verified_applied_qty)
    rs=rows(g.receipts,3);need(len(rs)==2 and all(r["state"]=="APPLIED" and r["attempt_id"]==attempt for r in rs))
    seen={};ids={};keys=set()
    fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key",
        "broker_trade_date","exchange","side","currency")
    for r in rs:
        body=r["body"];raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
        raw["execution_price"]=Decimal(raw["execution_price"]);raw["cumulative_notional"]=Decimal(raw["cumulative_notional"])
        obs=ExactKRCumulativeBuyObservation(**raw)
        need(_digest(body)==r["digest"] and buy_receipt_body(ident,buy.context.symbol,attempt,obs)==body
            and (r["market"],r["account"],r["symbol"])==(ident.market,ident.account_id,buy.context.symbol)
            and obs.side=="BUY" and obs.client_order_key==buy.context.client_key and obs.requested_qty==buy.verified_applied_qty
            and obs.broker_order_no==ack["broker_order_no"] and obs.cumulative_qty not in seen
            and obs.cumulative_notional>0 and verify_linked_native_buy_book(r["native_kr_book_proof"],identity=ident,
                symbol=buy.context.symbol,obs=obs,ack=ack,intent=j["kr_native_intent"]))
        seen[obs.cumulative_qty]=(obs.cumulative_notional,r["digest"])
        ids[_evidence_id(obs)]=obs;keys.add(canonical_settlement_key(obs))
    need(len(keys)==1 and len(ids)==2 and set(seen)=={4,buy.verified_applied_qty}
        and seen[4][0]<buy.verified_applied_notional and seen[buy.verified_applied_qty]==(buy.verified_applied_notional,buy.receipt_digest))
    app=unique(applications,"settlement_key",keys)
    ee=unique(evidence,"evidence_id",set(ids))
    for eid,obs in ids.items():
        row=ee[eid];need(all(row[k]==getattr(obs,k) for k in fields) and row["settlement_key"]==canonical_settlement_key(obs)
            and row["evidence_digest"]==obs.evidence_digest and row["confirmed_cumulative_qty"]==obs.cumulative_qty
            and row["broker_order_no"]==obs.broker_order_no and row["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL"
            and row["execution_price"]==obs.execution_price and row["execution_qty"]==obs.execution_qty)
    need(next(iter(app.values()))["applied_qty"]==buy.verified_applied_qty)

class KRKeepTargetRegistry(TypedNativeTargetRegistry):
    def __init__(self,fx):
        super().__init__(fx.rt,enrollment_table=fx.probe.table,identity=fx.ident,symbol=fx.symbol,
            receipt_digest=fx.original_buy.receipt_digest,verify_historical_buy=fx.verify_buy,
            verify_current_target=fx.verify_keep_current,verify_historical_target=fx.verify_keep_historical)
        self.fx=fx

    def exact_registry_inventory(self,c,key,buy,*,first):
        enroll=c.execute(sa.select(self.native_enrollment).limit(2)).mappings().all()
        need(len(enroll)==1 and enroll[0]["attempt_id"]==buy.context.attempt_id
            and all(enroll[0][k]==key[k] for k in ("market","account","owner","cycle")))
        targets=c.execute(sa.select(self.targets).limit(2)).mappings().all()
        if first:need(not targets)
        else:need(len(targets)==1 and all(targets[0][k]==key[k] for k in key))

    def _row(self,c,table,key):
        p=super()._row(c,table,key)
        if p is None or table is not self.enrollments or self._current_fixture.get() is None:return p
        try:
            claim,hp,d=self._current_fixture.get()
            first=FixtureRegistry._row(self,c,self.targets,key) is None
            _,buy=self._native_projection(c,key);need(buy is not None)
            self.exact_registry_inventory(c,key,buy,first=first)
            self.fx.verify_keep_current_source(c,buy,claim,hp,d,initial=first)
            verify_buy_only(c,runtime=self.runtime,buy=buy)
            return p
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None

    def _verified_target(self,c,row,key,enrollment):
        result=super()._verified_target(c,row,key,enrollment)
        if result is None:return None
        try:
            b=json.loads(result.body);_,buy=self._native_projection(c,key);need(buy is not None)
            self.exact_registry_inventory(c,key,buy,first=False)
            self.fx.verify_saved_absence(c,buy,b)
            return result
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None

@dataclass(frozen=True,kw_only=True)
class KRKeepTP1FixtureProof(KRSelectiveTP1FixtureProof):
    absence_source_digest:str
    def payload(self):
        return super().payload()|dict(classification="KEEP25",absence_source_digest=self.absence_source_digest)

class KRKeep25FakeFixture(KRSelectiveFakeFixture):
    proof_type=KRKeepTP1FixtureProof
    proof_fields=PROOF_FIELDS|{"classification","absence_source_digest"}
    def proof_specific_args(self,ev):
        return dict(prior_stop_delta_sha=None,absence_source_digest=ev["absence_source_digest"])
    def mode_matches(self,p,b,ev):
        return (p["classification"]==b["classification"]=="KEEP25" and p["prior_stop_delta_sha"] is None
            and p["absence_source_digest"]==ev["absence_source_digest"] and p["qty"]==b["target_qty"]==2
            and p["holding"]==b["holding"]==p["orderable"]==b["orderable"]==10)
    def legacy_qty_matches(self,legacy,p):
        return legacy["qty"]==p["qty"]==2
    @staticmethod
    def binding_body(p,pdg):
        return KRSelectiveFakeFixture.binding_body(p,pdg)|dict(classification="KEEP25",absence_source_digest=p["absence_source_digest"])
    def target(self,c):
        k=self.key();projection,buy=self.registry._native_projection(c,k);need(projection is not None and buy is not None)
        row=FixtureRegistry._row(self.registry,c,self.registry.targets,k);need(row is not None)
        retained=self.registry._verified_target(c,row,k,projection);need(retained is not None and retained.order_authorized is False)
        b=json.loads(retained.body);ev=json.loads(b["classifier_evidence"])
        need(b["classification"]=="KEEP25" and b["reason"]==REASON and b["target_qty"]==2
            and b["holding"]==b["orderable"]==buy.verified_applied_qty==10 and b["contract_sha"]==buy.candidate_sha
            and ev["prior_stop_delta"] is None and ev["prior_stop_delta_sha"] is None)
        return b,buy,retained
    def verify_selected_current(self,c,buy,proof,d,explicit):
        self.fx.verify_keep_current_source(c,buy,explicit["claim"],explicit["holdings"],d)
        verify_buy_only(c,runtime=self.rt,buy=buy)
        need(self.registry.verify_current_target(d,claim=explicit["claim"],holdings=explicit["holdings"],enrollment=buy) is True)
    def complete_preio_roots(self,c,p,r,j):
        b,buy,ret=self.target(c);g=self.g;rt=self.rt;attempt=p["attempt_id"]
        own=[(g.actions,"action_key",self.identity.action_key),(g.attempts,"attempt_id",attempt),
            (g.reservations,"attempt_id",attempt),(rt._sell.outcomes,"attempt_id",attempt)]
        if j is not None:own.append((g.dispatch_journal,"attempt_id",attempt))
        else:need(c.execute(sa.select(g.dispatch_journal.c.attempt_id).where(g.dispatch_journal.c.attempt_id==attempt)).first() is None)
        for tab,col,pk in own:need(c.execute(sa.select(tab.c[col]).where(tab.c[col]==pk)).scalars().all()==[pk])
        need(c.execute(sa.select(self.bindings.c.attempt_id).limit(2)).scalars().all()==[attempt]
            and len(c.execute(sa.select(self.registry.targets).limit(2)).all())==1
            and c.execute(sa.select(self.fx.probe.table.c.attempt_id).limit(2)).scalars().all()==[buy.context.attempt_id])
        verify_buy_only(ClosedPriorRootsReadOnly(c,own),runtime=rt,buy=buy)

@dataclass(frozen=True)
class TypedFirstPrefix:
    kind:str
    body:str
    digest:str
    next_stage_diagnostic:str
    order_authorized:bool=False
    stage_authorized:bool=False

def build_first_prefix(root,leg):
    """Exact historical typed first result, not a current custody certificate."""
    need(root.valid() and leg.valid(root) and leg.state=="FILLED" and leg.requested_qty==leg.filled_qty==root.target_qty==2
        and root.initial_holding==10)
    ev=json.loads(json.loads(root.target_body)["classifier_evidence"])
    body=dict(kind=PREFIX_KIND,fixture_only=True,order_authorized=False,stage_authorized=False,
        action_key=root.identity.action_key,symbol=root.symbol,cycle=root.identity.lifecycle_id,
        target=root.target_digest,candidate_contract=root.candidate_sha,legacy_contract=root.legacy_sha,
        original_buy_enrollment=root.original_buy_enrollment,original_buy_receipt=root.original_buy_receipt,
        absence_source_digest=ev["absence_source_digest"],typed_first_native_proof=leg.stage_proof_digest,
        original_receipt=leg.receipt_digest,native_terminal_chain=leg.terminal_chain_digest(root),
        confirmed_target=2,cumulative_notional=str(int(leg.cumulative_notional)),original_holding=10,
        original_policy_next_stage="TP2")
    return TypedFirstPrefix(PREFIX_KIND,dump(body),digest(body),"TP2")


class KRKeep25PrefixAudit(KRFixtureCancellationAudit):
    """Same original exact receipt/ack/custody verifier with BUY-only prior.
    Does not issue a native KRStageGuard, V2 state, order or stage permission.
    """
    def prior_rows(self,b):
        return json.loads(b["classifier_evidence"])["absence_source"]["current_complete_book"]["rows"]
    def prior_complete(self,c,b,buy,own):
        verify_buy_only(ClosedPriorRootsReadOnly(c,own),runtime=self.rt,buy=buy)
    def project_audit(self,root,leg,act,custody,audit):
        stage=stage_diagnostic(root,audit,custody)
        if (stage.status!="KEEP25_NEXT_LEGACY_STAGE_DIAGNOSTIC_ONLY" or stage.next_stage!="TP2"
                or root.target_qty!=2 or root.initial_holding!=10 or custody.holding!=8
                or leg.state!="FILLED" or leg.filled_qty!=2 or leg.cumulative_notional<=0):
            return audit,stage
        need(audit.terminal_chain_digest==leg.terminal_chain_digest(root))
        return audit,stage,build_first_prefix(root,leg)
