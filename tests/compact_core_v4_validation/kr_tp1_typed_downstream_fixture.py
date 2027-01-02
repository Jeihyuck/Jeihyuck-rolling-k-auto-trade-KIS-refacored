"""Isolated explicit KR KEEP25 downstream native TP2/TP3 fixture.
No production adapter, retry, real order, same-day Runner authority or
fabricated legacy TP1 row. Original V2 policy and native settlement are retained.
"""
from contextlib import ExitStack,contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime,timedelta
from decimal import Decimal
from unittest.mock import patch
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
import trader.compact_core_v4.kr_session_runtime as native_runtime
import trader.compact_core_v4.kr_tp_stage_ledger as native_stage
from kr_tp1_keep25_fixture import KRKeep25PrefixAudit,verify_buy_only,build_first_prefix
from kr_tp1_selective_fake_execution_fixture import (need,ClosedPriorRootsReadOnly,TypedFixturePreIO,
    TypedFixtureReceipt,SAFETY,FixtureFinalFence)
from kr_tp1_selected_cancel_fixture import one,canonical_no,cancel_qty,raw_clock,capture_payload,q,ATTEMPT
from tp1_common_orderless_continuation import dump,digest
from trader.compact_core_v4.kr_tp_stage_ledger import (KRStageGuard,KRStageLedger,STAGES,RUNNER_STAGES,stage_identity,
    _collect_stage_rows,_exact_terminal_stage_identity,_exact_terminal_stage_legacy_proof,_exact_terminal_stage_economics)
from trader.compact_core_v4.kr_pb1_native_proposal import KRProtectionProof,propose_pb1_protection,kr_proof_digest
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.decision_events import Lane,Scope
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4.kr_ack_evidence import verify_original_ack
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,verify_native_kr_book_proof
from trader.compact_core_v4.original_ack_identity import original_ack_for_observation,receipt_ack_matches
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.compact_core_v4.balance_custody_evidence import account_balance_current
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.reservation_gateway import ReservationResult
from trader.compact_core_v4.decision_reservation_handoff import HandoffResult
from trader.settlement.core import ExactKRCumulativeSellObservation,canonical_settlement_key,_evidence_id,SettlementConflict,preview_decision
from trader.settlement.schema import applications,evidence

KST=ZoneInfo("Asia/Seoul")
CHAIN="KR_TYPED_KEEP25_NATIVE_PREDECESSOR_FIXTURE_V1"
BIND="KR_TYPED_KEEP25_DOWNSTREAM_ORIGINAL_V2_FIXTURE_V1"
V2="KR_PB1_NATIVE_PROTECTION_V2"

@dataclass(frozen=True)
class StageSpec:
    stage:str
    attempt:str
    client:str
    odno:str
    tick:str

SPECS={s:StageSpec(s,"keep-"+s.lower(),"key-keep-"+s.lower(),str(n).zfill(10),"native-keep-"+s.lower())
       for s,n in (("TP2",778),("TP3",779))}

@dataclass(frozen=True)
class TypedLedger:
    status:str
    root:object=None
    first_prefix:object=None
    states:dict|None=None
    digest:str|None=None
    next_stage:str|None=None
    holding:int|None=None
    last_terminal_observed:datetime|None=None
    last_terminal_snapshot:str|None=None
    last_terminal_revision:int|None=None
    order_authorized:bool=False
    stage_authorized:bool=False
    eligible_runner:tuple=()

@dataclass(frozen=True)
class SelectedTypedStageGuard(KRStageGuard):
    """Explicit fixture-only guard type; ordinary native validator remains V2-only."""

class KRDownstreamRootAudit(KRKeep25PrefixAudit):
    def __init__(self,e):
        super().__init__(e);self.extras=ContextVar("kr_downstream_verified_extra_roots",default=None)
    @contextmanager
    def exact_extra_roots(self,c,own):
        need(c.engine is self.g.engine and c.in_transaction() and self.extras.get() is None)
        token=self.extras.set((c,tuple(own)))
        try:yield
        finally:self.extras.reset(token)
    def prior_complete(self,c,b,buy,own):
        ext=self.extras.get()
        if ext is not None:
            need(ext[0] is c)
            own=list(own)+list(ext[1])
        verify_buy_only(ClosedPriorRootsReadOnly(c,own),runtime=self.rt,buy=buy)

class KRDownstreamFixture:
    def __init__(self,e,first_audit,first_cap):
        self.e=e;self.fx=e.fx;self.g=e.g;self.rt=e.rt;self.scope=e.scope;self.symbol=e.symbol
        self.first=first_audit;self.first_cap=first_cap;self.read_rt=self.rt
        self.account=dict(market="KR",account=e.identity.account_id)
        self.physical=self.account|{"symbol":self.symbol}
        self.meta=sa.MetaData()
        self.bindings=sa.Table("cc_v4_fixture_kr_typed_downstream_binding",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("body",sa.Text,nullable=False),
            sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.closed={};self.acks={};self.books={};self.reserve_call=ContextVar("selected_kr_downstream_reserve",default=None)
        self.legacy_call=ContextVar("selected_native_runtime_claim",default=None)
        self.atomic_apply=ContextVar("typed_original_settlement_apply",default=None)
        self._installed=False

    def stage_specs(self):return SPECS
    def stage_scope(self,spec):return self.scope
    def stage_order(self):return ("TP2","TP3")
    def runner_eligibility(self,states,holding):return ()
    def allowed_stage(self,ledger,stage):return ledger.next_stage==stage or stage in ledger.eligible_runner
    def current(self,*args):return self.e.current(*args)
    def position_for(self,spec,holding):return self.fx.position(holding)
    def daily_for(self,spec):return None
    def stage_binding_extension(self,spec):return {}
    def current_custody_extra(self,c,h,ledger):return ledger.holding>0
    def identity(self,spec):return stage_identity(self.stage_scope(spec),self.e.identity.lifecycle_id,spec.stage)

    def prior_rows(self,spec):
        day=self.stage_scope(spec).trading_date
        out=list(self.first_cap.book.rows) if day==self.e.scope.trading_date else []
        for st in self.stage_order():
            if st==spec.stage:break
            if self.stage_scope(self.stage_specs()[st]).trading_date==day:
                need(st in self.closed);out.append(self.closed[st].book.rows[-1])
        return out

    def binding_body(self,spec,p,*,term,snapshot,revision,first,target,candidate,legacy):
        identity=self.identity(spec)
        return dict(kind=BIND,fixture_only=True,real_order_authorized=False,stage=spec.stage,
            action_key=identity.action_key,attempt_id=spec.attempt,client_key=spec.client,tick=spec.tick,
            symbol=self.symbol,cycle=identity.lifecycle_id,market=identity.market,account=identity.account_id,
            epoch=identity.trading_epoch_id,trade_date=identity.trade_date.isoformat(),
            root_target=target,first_prefix=first,candidate_contract=candidate,legacy_contract=legacy,
            predecessor=p["stage_ledger_digest"],native_proof_digest=kr_proof_digest(p),
            event_id=p["event_id"],event_digest=p["event_digest"],qty=p["qty"],holding=p["holding"],
            orderable=p["orderable"],writer_term=term,custody_snapshot=snapshot,custody_revision=revision)|self.stage_binding_extension(spec)

    def raw_ack(self,identity,spec,j,ack):
        if ack is None:return None
        ar=verify_original_ack(identity=identity,symbol=self.symbol,attempt_id=spec.attempt,client_key=spec.client,
            receipt=self.acks[spec.stage])
        need(j is not None and ar.intent==j["kr_native_intent"] and ar.dispatch_token_digest==j["token_digest"]
            and ar.broker_order_no==spec.odno and ack["native_receipt_digest"]==ar.receipt_digest
            and ack["proof_digest"]==ar.proof_digest and ack["native_received_at"]==ar.received_at
            and ack["client_key"]==spec.client and ack["side"]=="SELL" and ack["symbol"]==self.symbol
            and ack["market"]=="KR" and ack["account"]==identity.account_id and ack["trade_date"]==identity.trade_date
            and ack["exchange"]=="KRX" and ack["broker_order_no"]==spec.odno)
        return ar

    def own_economics(self,c,spec,identity,p,r,j,*,require_terminal=False):
        g=self.g;extra=[]
        ack=one(c,g.ack_bindings,attempt_id=spec.attempt);ar=self.raw_ack(identity,spec,j,ack)
        if ack is not None:extra.append((g.ack_bindings,"attempt_id",spec.attempt))
        rec=c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==spec.attempt).limit(2)).mappings().all()
        need(len(rec)<=1)
        if not rec:
            need(r["filled"]==0 and not r["terminal"] and not require_terminal)
            return extra,None
        rr=rec[0];need(ack is not None and rr["state"] in ("PENDING","APPLIED"))
        body,actual,obs,attempt,phys=_decode_sell_receipt(rr,rr["digest"])
        need(actual==identity and attempt==spec.attempt and phys==self.physical and type(obs) is ExactKRCumulativeSellObservation
            and obs.broker_order_no==spec.odno and obs.client_order_key==spec.client and obs.exchange=="KRX" and obs.currency=="KRW"
            and obs.requested_qty==p["qty"]
            and obs.cumulative_qty==p["qty"] and obs.cumulative_notional>0 and receipt_ack_matches(ack,obs))
        # Independently retained exact original native fake book, full only.
        # Never promote partial, cancel, missing source or a reconstructed
        # historical execution time to a complete later stage.
        book=self.books[spec.stage];rp=rr["native_kr_book_proof"]
        need(type(book) is NativeKRSellBook and book.account_scope==identity.account_id
            and book.trading_epoch_id==identity.trading_epoch_id and book.original_date==identity.trade_date
            and book.source=="kis_authenticated_order_book" and book.complete is book.verified is True
            and book.pages==1 and book.rows_sha256==raw_rows_digest(book.rows)
            and list(book.rows[:-1])==self.prior_rows(spec) and len({canonical_no(x["odno"]) for x in book.rows})==len(book.rows))
        raw=book.rows[-1]
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        need(verify_native_kr_book_proof(rp,body=body) and rp["data"]["query_id"]==book.query_id
            and rp["data"]["pages"]==book.pages and rp["data"]["book_rows_sha256"]==book.rows_sha256
            and raw_rows_digest((raw,))==obs.evidence_digest and canonical_no(raw["odno"])==spec.odno
            and raw["pdno"]==self.symbol and raw["market"]=="J" and raw["ord_dt"]==identity.trade_date.strftime("%Y%m%d")
            and raw["sll_buy_dvsn_cd"]=="01" and raw["ord_dvsn_cd"]=="01"
            and q(raw,"ord_qty")==q(raw,"tot_ccld_qty")==p["qty"]
            and Decimal(raw["tot_ccld_amt"])==obs.cumulative_notional and q(raw,"rmn_qty")==cancel_qty(raw)==q(raw,"rjct_qty")==0
            and submitted.replace(microsecond=0)<=raw_clock(raw)<=self.acks[spec.stage].received_at)
        extra.append((g.receipts,"digest",rr["digest"]))
        app=one(c,applications,settlement_key=canonical_settlement_key(obs));ev=one(c,evidence,evidence_id=_evidence_id(obs))
        fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key",
            "broker_trade_date","exchange","side","currency")
        if r["filled"]==0:
            need(rr["state"]=="PENDING" and not r["terminal"] and not require_terminal)
            if app is not None or ev is not None:
                # Original settle_atomic inserts this zero application and
                # exact evidence BEFORE its economic apply callback. Accept
                # only the actual same-connection native callback transient,
                # never a persisted pre-existing placeholder/evidence pair.
                ctx=self.atomic_apply.get()
                need(ctx is not None and ctx==(c,spec,rr["digest"],obs,preview_decision(obs))
                    and c.in_transaction() and app is not None and ev is not None
                    and all(app[k]==getattr(obs,k) and ev[k]==getattr(obs,k) for k in fields)
                    and app["requested_qty"]==obs.requested_qty
                    and app["applied_qty"]==app["priced_qty"]==0 and app["applied_notional"]==0
                    and app["price_status"]=="PRICE_PENDING" and app["settlement_status"]=="QUANTITY_PENDING"
                    and app["last_evidence_id"] is None and ev["settlement_key"]==app["settlement_key"]
                    and ev["evidence_id"]==_evidence_id(obs) and ev["evidence_digest"]==obs.evidence_digest
                    and ev["confirmed_cumulative_qty"]==obs.cumulative_qty and ev["broker_order_no"]==spec.odno
                    and ev["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL" and ev["execution_price"]==obs.execution_price
                    and ev["execution_qty"]==obs.execution_qty)
                extra.extend(((applications,"settlement_key",app["settlement_key"]),(evidence,"evidence_id",ev["evidence_id"])))
        else:
            need(r["filled"]==obs.cumulative_qty==p["qty"] and r["terminal"] is True and app is not None and ev is not None
                and all(app[k]==getattr(obs,k) and ev[k]==getattr(obs,k) for k in fields)
                and app["requested_qty"]==app["applied_qty"]==app["priced_qty"]==p["qty"]
                and app["applied_notional"]==obs.cumulative_notional and app["settlement_status"]=="SETTLED"
                and app["price_status"]=="CONFIRMED" and app["last_evidence_id"]==ev["evidence_id"]
                and ev["settlement_key"]==app["settlement_key"] and ev["evidence_digest"]==obs.evidence_digest
                and ev["confirmed_cumulative_qty"]==p["qty"] and ev["broker_order_no"]==spec.odno
                and ev["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL" and ev["execution_price"]==obs.execution_price
                and ev["execution_qty"]==obs.execution_qty)
            extra.extend(((applications,"settlement_key",app["settlement_key"]),(evidence,"evidence_id",ev["evidence_id"])))
        if require_terminal:
            cap=self.closed[spec.stage];need(rr["state"]=="APPLIED" and r["terminal"] is True and cap.receipt==rr["digest"]
                and cap.book==book and cap.ack==self.acks[spec.stage] and self.acks[spec.stage].received_at<=cap.observed)
        return extra,obs

    def local_link(self,c,spec,*,terminal=False):
        """Exact original selected V2 candidate but no predecessor authority yet.
        Root/chain and complete global closure are checked independently below.
        """
        g=self.g;rt=self.read_rt;identity=self.identity(spec)
        o=one(c,rt._sell.outcomes,attempt_id=spec.attempt);side=one(c,self.bindings,attempt_id=spec.attempt)
        need(o is not None and side is not None)
        p=o["native_kr_proof"];b=json.loads(side["body"])
        need(type(p) is dict and p["kind"]==V2 and kr_proof_digest(p)==o["native_kr_proof_digest"]
            and b==self.binding_body(spec,p,term=b["writer_term"],snapshot=b["custody_snapshot"],revision=b["custody_revision"],
                first=b["first_prefix"],target=b["root_target"],candidate=b["candidate_contract"],legacy=b["legacy_contract"])
            and side["body"]==dump(b) and side["digest"]==digest(b) and type(b["custody_revision"]) is int and b["custody_revision"]>=0
            and p["action_key"]==identity.action_key==o["action_key"] and p["cycle"]==identity.lifecycle_id
            and p["symbol"]==self.symbol and p["stage"]=="KR_US_"+spec.stage and p["reason"]=="KR_TAKE_PROFIT_"+spec.stage
            and p["contract_sha"]==self.fx.base["sha256"]==b["legacy_contract"]
            and p["native_lifecycle"]==self.fx.fixture_native_lifecycle and p["portfolio_epoch"]=="portfolio-A"
            and p["qty"]==o["qty"] and p["event_id"]==o["identity"] and p["event_digest"]==o["digest"]
            and o["client_key"]==spec.client and o["native_quote_deadline"]==p["quote_deadline"]
            and o["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(p["event_id"],p["event_digest"],
                identity.action_key,spec.attempt,p["quote_deadline"]))
        ev=one(c,rt._inbox.events,identity=p["event_id"]);need(ev is not None and ev["state"]=="DONE" and ev["digest"]==p["event_digest"])
        item=decode(ev["payload"],ev["digest"])
        need(event_identity(item)==p["event_id"] and encode(item)[1]==p["event_digest"] and item.event.scope==self.stage_scope(spec)
            and item.event.symbol==self.symbol and item.lane is Lane.PB1_PROTECTION)
        projected=p|dict(attempt_id=spec.attempt,client_key=spec.client,writer_term=b["writer_term"],custody_snapshot_id=b["custody_snapshot"],_native_payload=p)
        tt=one(c,g.attempts,attempt_id=spec.attempt);need(tt is not None)
        pp,item,r,j=self.e._linked_attempt_state(c,identity,self.symbol,spec.attempt,projected,item,
            require_journal=tt["attempt_state"]!="CREATED",historical_cancel=False,verified_stage_scope=self.stage_scope(spec))
        extra=[(g.actions,"action_key",identity.action_key),(g.attempts,"attempt_id",spec.attempt),
            (g.reservations,"attempt_id",spec.attempt),(rt._sell.outcomes,"attempt_id",spec.attempt)]
        if j is not None:extra.append((g.dispatch_journal,"attempt_id",spec.attempt))
        else:need(one(c,g.dispatch_journal,attempt_id=spec.attempt) is None)
        econ,obs=self.own_economics(c,spec,identity,p,r,j,require_terminal=terminal)
        if terminal:
            cap=self.closed[spec.stage];need(cap.snapshot==b["custody_snapshot"] and cap.revision==b["custody_revision"]+1)
        return dict(spec=spec,identity=identity,p=p,b=b,item=item,r=r,j=j,projected=projected,extra=extra+econ,obs=obs)

    def policy_replay(self,link,ledger):
        spec=link["spec"];p=link["p"];item=link["item"];b=link["b"]
        need(self.allowed_stage(ledger,spec.stage) and ledger.holding==p["holding"]==p["orderable"]
            and item.event.observed_at>ledger.last_terminal_observed and b["custody_revision"]>ledger.last_terminal_revision
            and b["custody_snapshot"]!=ledger.last_terminal_snapshot
            and b["first_prefix"]==ledger.first_prefix.digest and b["root_target"]==ledger.root.target_digest
            and b["candidate_contract"]==ledger.root.candidate_sha and b["legacy_contract"]==ledger.root.legacy_sha
            and b["predecessor"]==p["stage_ledger_digest"]==ledger.digest)
        scope=self.stage_scope(spec)
        hp=verify_holdings(scope=scope,broker_rows=(BrokerHolding(scope,self.symbol,p["holding"],p["orderable"]),),
            ledger_rows=(OwnershipWitness(scope,self.symbol,"PB1",link["identity"].lifecycle_id,p["holding"]),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        actual=propose_pb1_protection(item,holdings=hp,position=self.position_for(spec,p["holding"]),contract=self.fx.base,
            stage_states=ledger.states,native_tick_id=spec.tick,native_mark=float(item.quote.bid),native_price_field="bid",
            now=item.event.observed_at,max_quote_age=timedelta(seconds=5),verified_quote_owner=True,verified_native_policy=True,
            verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,order_type="MARKET",stage_ledger_digest=ledger.digest,runner_daily=self.daily_for(spec))
        need(type(actual.proof) is KRProtectionProof and actual.proof.payload()==p)

    def seed(self,root,prefix,states,prior,cap):
        ordered=tuple(s for s in STAGES if s in states)
        need(ordered==STAGES[:len(ordered)] and len(ordered)>=1)
        runner=tuple(x for x in RUNNER_STAGES if x in states)
        need(not runner or len(ordered)==len(STAGES))
        holding=root.initial_holding-sum(states[x]["filled_qty"] for x in ordered+runner)
        need(holding>=0)
        d=digest(dict(kind=CHAIN,first_prefix=prefix.digest,market="KR",account=root.identity.account_id,
            epoch=root.identity.trading_epoch_id,cycle=root.identity.lifecycle_id,symbol=root.symbol,
            original_buy_date=root.identity.trade_date.isoformat(),candidate=root.candidate_sha,legacy=root.legacy_sha,
            native_lifecycle=self.fx.fixture_native_lifecycle,portfolio="portfolio-A",prior=prior))
        return TypedLedger("KR_TYPED_PREFIX_AUDIT_ONLY",root,prefix,dict(states),d,
            STAGES[len(ordered)] if len(ordered)<len(STAGES) else None,
            holding,cap.observed,cap.snapshot,cap.revision,eligible_runner=self.runner_eligibility(states,holding))

    def chain(self,c,*,active=None,current=False):
        """Typed exact global closed-world prefix + optional known own action.
        No native stage authority returned; adapter invokes original guarded
        native route only within explicit separate current call.
        """
        need(c.engine is self.g.engine and type(self.scope) is Scope)
        g=self.g;e=self.e;rt=self.read_rt
        writer=g._locked(c,g.writer,self.account,"term");h=g._locked(c,g.custody,self.physical,"holding")
        binding=one(c,g.binding,**self.physical)
        need(c.in_transaction() and writer is not None and h is not None and writer["epoch"]==self.scope.epoch and writer["term"]==1
            and binding is not None and binding["epoch"]==self.scope.epoch and binding["owner"]=="PB1"
            and binding["lifecycle"]==e.identity.lifecycle_id
            and not c.execute(sa.select(self.first.cancel_source).limit(1)).first())
        order=self.stage_order();specs=self.stage_specs();closed=tuple(s for s in order if s in self.closed)
        need(set(closed)==set(self.closed) and closed==order[:len(closed)] and (active is None or (active.stage not in closed and active==specs[active.stage])))
        known={specs[s].attempt for s in closed}|({active.attempt} if active is not None else set())
        need(set(c.execute(sa.select(self.bindings.c.attempt_id).limit(len(known)+1)).scalars().all())==known)
        # All original bounded canonical stages, excluding ONLY known own
        # active stage that will be independently linked and globally counted.
        stages=tuple(s for s in STAGES+RUNNER_STAGES if active is None or s!=active.stage)
        collected=_collect_stage_rows(c,g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
            native_lifecycle=self.fx.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.fx.base["sha256"],
            outcomes=rt._sell.outcomes,events=rt._inbox.events,stages=stages)
        need(not isinstance(collected,KRStageLedger));rows,retired,keys=collected;need(not retired)
        by={keys[row[g.actions.c.action_key]]:row for row in rows}
        need(len(rows)==len(by) and set(by)=={"TP1"}|set(closed))
        extra=[];links={}
        for st in closed:
            spec=specs[st];row=by[st];link=self.local_link(c,spec,terminal=True);links[st]=link
            requested,day,account=_exact_terminal_stage_identity(row,g=g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                stage=st,outcomes=rt._sell.outcomes,events=rt._inbox.events)
            p=_exact_terminal_stage_legacy_proof(row,g=g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                native_lifecycle=self.fx.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.fx.base["sha256"],
                stage=st,outcomes=rt._sell.outcomes,events=rt._inbox.events,requested=requested,day=day)
            obs=_exact_terminal_stage_economics(row,g=g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,stage=st,
                outcomes=rt._sell.outcomes,events=rt._inbox.events,requested=requested,day=day,account=account)
            need(p==link["p"] and obs==link["obs"] and row[g.reservations.c.attempt_id]==spec.attempt)
            extra+=link["extra"]
        live=None
        if active is not None:
            live=self.local_link(c,active);extra+=live["extra"]
        # Verify exact typed TP1 historical source, its actual native first
        # receipt and BUY-only closure, excluding individually verified later
        # PKs from the complete underlying inventory (not arbitrary actions).
        with self.first.exact_extra_roots(c,extra):first=self.first.econ(c,self.first_cap)
        p,item,r,j,obs,ack,ed,root=first
        row=by["TP1"];requested,day,account=_exact_terminal_stage_identity(row,g=g,scope=self.scope,symbol=self.symbol,
            cycle=e.identity.lifecycle_id,stage="TP1",outcomes=rt._sell.outcomes,events=rt._inbox.events)
        actual=_exact_terminal_stage_economics(row,g=g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
            stage="TP1",outcomes=rt._sell.outcomes,events=rt._inbox.events,requested=requested,day=day,account=account)
        need(actual==obs and requested==2 and row[rt._sell.outcomes.c.native_kr_proof]==p and row[g.receipts.c.digest]==self.first_cap.receipt)
        leg=self.first.stage_leg(self.first_cap,first);prefix=build_first_prefix(root,leg)
        states={"TP1":dict(status="FILLED",broker_fill_proven=True,target_qty=2,filled_qty=2)};prior=[]
        ledger=self.seed(root,prefix,states,prior,self.first_cap)
        for st in closed:
            link=links[st];self.policy_replay(link,ledger);o=link["obs"]
            states[st]=dict(status="FILLED",broker_fill_proven=True,target_qty=o.requested_qty,filled_qty=o.cumulative_qty)
            if st in RUNNER_STAGES:states[st].update(cumulative_filled_qty=o.cumulative_qty,broker_odno=o.broker_order_no)
            prior.append(dict(stage=st,trade_date=link["identity"].trade_date.isoformat(),binding_digest=digest(link["b"]),
                action_key=link["identity"].action_key,attempt=link["spec"].attempt,client=link["spec"].client,
                native_proof_digest=kr_proof_digest(link["p"]),receipt=self.closed[st].receipt,
                evidence=_evidence_id(o),qty=o.cumulative_qty,notional=str(int(o.cumulative_notional)),
                terminal_source_digest=digest(capture_payload(self.closed[st]))))
            ledger=self.seed(root,prefix,states,prior,self.closed[st])
        if live is not None:self.policy_replay(live,ledger)
        if current:
            need(h["uncertain"] is False and h["uncertain_reason"] is None and h["holding"]==h["orderable"]==ledger.holding
                and self.current_custody_extra(c,h,ledger) and h["revision"]>ledger.last_terminal_revision and h["snapshot_id"]!=ledger.last_terminal_snapshot
                and isinstance(h["account_source_proof"],dict)
                and datetime.fromisoformat(h["account_source_proof"]["observed"])>ledger.last_terminal_observed
                and account_balance_current(h,self.scope,e.identity,1,lambda:self.fx.now,conn=c,gateway=g))
            if live is not None:need(live["r"]["filled"]==0 and live["r"]["terminal"] is False
                and h["revision"]==live["b"]["custody_revision"] and h["snapshot_id"]==live["b"]["custody_snapshot"])
        return ledger,live,h

    @contextmanager
    def installed(self):
        need(not self._installed);self._installed=True
        g=self.g;rt=self.rt;e=self.e
        old_reader=native_runtime.read_stage_ledger;old_validator=native_stage.validate_stage_guard
        old_runtime=rt.reserve_pb1_protection;old_handoff=rt._sell.reserve_then_complete;old_gateway=g.reserve_sell
        old_arm=rt._sell_fence.arm;old_drain=rt.receipts.sell.drain
        def selected(i,symbol):return e.selected(i,symbol)
        def runtime_call(claim,**kw):
            if claim.scope!=self.scope or claim.item.event.symbol!=self.symbol:return old_runtime(claim,**kw)
            token=self.legacy_call.set(claim)
            try:return old_runtime(claim,**kw)
            finally:self.legacy_call.reset(token)
        def reader(c,gw,**kw):
            ctx=self.reserve_call.get()
            if (ctx is None or gw is not g or kw.get("scope")!=self.scope or kw.get("symbol")!=self.symbol
                    or kw.get("cycle")!=e.identity.lifecycle_id):return old_reader(c,gw,**kw)
            try:
                need(gw is g and kw["scope"]==self.scope and kw["symbol"]==self.symbol and kw["cycle"]==e.identity.lifecycle_id
                    and kw["native_lifecycle"]==self.fx.fixture_native_lifecycle and kw["portfolio_epoch"]=="portfolio-A"
                    and kw["include_runner"] is True and kw["contract_sha"]==self.fx.base["sha256"] and kw["outcomes"] is rt._sell.outcomes and kw["events"] is rt._inbox.events
                    and self.legacy_call.get()==ctx["claim"])
                ledger,_,h=self.chain(c,current=True)
                expected=ctx["spec"].stage if ctx["spec"] is not None else None
                need(self.allowed_stage(ledger,expected))
                # Explicit runtime adapter only. This original API-shaped
                # state is not exported by the read-only typed proof.
                return KRStageLedger("KR_NATIVE_STAGE_LEDGER_VERIFIED",ledger.states,ledger.digest,ledger.next_stage,ledger.eligible_runner)
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):
                return KRStageLedger("KR_TYPED_STAGE_PREFIX_UNPROVEN",{})
        def validator(c,gw,guard,*,scope,identity,symbol):
            if not selected(identity,symbol):return old_validator(c,gw,guard,scope=scope,identity=identity,symbol=symbol)
            ctx=self.reserve_call.get()
            try:
                need(ctx is not None and gw is g and type(guard) is SelectedTypedStageGuard and guard is ctx["guard"]
                    and scope==self.scope and identity==self.identity(ctx["spec"]) and symbol==self.symbol
                    and guard.scope==scope and guard.symbol==symbol and guard.cycle==identity.lifecycle_id
                    and guard.native_lifecycle==self.fx.fixture_native_lifecycle and guard.portfolio_epoch=="portfolio-A"
                    and guard.contract_sha==self.fx.base["sha256"] and guard.outcomes is rt._sell.outcomes
                    and guard.events is rt._inbox.events and guard.include_runner is True and guard.next_stage==ctx["spec"].stage)
                ledger,_,h=self.chain(c,current=True)
                need(ledger.digest==guard.digest==ctx["proof"].stage_ledger_digest and self.allowed_stage(ledger,ctx["spec"].stage)
                    and h["snapshot_id"]==ctx["snapshot"] and ledger.holding==ctx["proof"].holding==ctx["proof"].orderable
                    and self.current(ctx["claim"].item,datetime.fromisoformat(ctx["proof"].quote_deadline),h))
                ctx["verified"]=(c,ledger,h);return True
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):return False
        def handoff(claim,**kw):
            identity=kw["identity"];symbol=claim.item.event.symbol
            if not selected(identity,symbol):return old_handoff(claim,**kw)
            ctx=self.reserve_call.get();p=kw.get("_kr_native_proof");guard=kw.get("_kr_stage_guard")
            if (ctx is not None and ctx["spec"] is not None and claim==ctx["claim"]==self.legacy_call.get() and type(p) is KRProtectionProof
                    and identity==self.identity(ctx["spec"])==p.identity and type(guard) is SelectedTypedStageGuard
                    and kw["attempt_id"]==ctx["spec"].attempt and kw["client_order_key"]==ctx["spec"].client
                    and p.reason=="KR_TAKE_PROFIT_"+ctx["spec"].stage and p.stage=="KR_US_"+ctx["spec"].stage
                    and p.event_id==claim.identity and p.event_digest==encode(claim.item)[1] and p.qty==kw["qty"]
                    and guard.digest==p.stage_ledger_digest and kw["custody_snapshot_id"]==ctx["snapshot"]):
                ctx["proof"]=p;ctx["guard"]=guard
                return old_handoff(claim,**kw)
            if ctx is not None and ctx["spec"] is None:
                return HandoffResult("FIXTURE_RUNNER_READ_ONLY",kw["attempt_id"])
            # Preserve independent actual original hard/soft stop outside
            # typed stage reader, no TP ledger prerequisite.
            if (self.legacy_call.get()==claim and type(p) is KRProtectionProof and p.reason in SAFETY
                    and p.identity==identity and p.event_id==claim.identity and p.event_digest==encode(claim.item)[1]):
                token=e.safety_call.set(p)
                try:return old_handoff(claim,**kw)
                finally:e.safety_call.reset(token)
            return HandoffResult("FIXTURE_TYPED_DOWNSTREAM_ONLY",kw["attempt_id"])
        def gateway(**kw):
            identity=kw["identity"];symbol=kw["symbol"];attempt=kw["attempt_id"]
            if not selected(identity,symbol):return old_gateway(**kw)
            safety=e.safety_call.get()
            if (type(safety) is KRProtectionProof and safety.identity==identity and safety.reason in SAFETY and safety.qty==kw["qty"]):
                return old_gateway(**kw)
            ctx=self.reserve_call.get()
            if (ctx is None or ctx["spec"] is None or type(ctx.get("proof")) is not KRProtectionProof
                    or type(ctx.get("guard")) is not SelectedTypedStageGuard or identity!=self.identity(ctx["spec"]) or attempt!=ctx["spec"].attempt
                    or kw.get("_kr_stage_guard") is not ctx.get("guard") or kw.get("_conn") is None
                    or kw.get("client_order_key")!=ctx["spec"].client or kw.get("qty")!=ctx["proof"].qty):
                return ReservationResult("FIXTURE_TYPED_DOWNSTREAM_ONLY",attempt)
            result=old_gateway(**kw)
            if result.status=="RESERVED_NOT_DISPATCH_AUTHORIZED":
                c,ledger,h=ctx["verified"]
                need(c is kw["_conn"] and c.in_transaction())
                p=ctx["proof"].payload();root=ledger.root
                body=self.binding_body(ctx["spec"],p,term=kw["writer_term"],snapshot=ctx["snapshot"],revision=h["revision"],first=ledger.first_prefix.digest,
                    target=root.target_digest,candidate=root.candidate_sha,legacy=root.legacy_sha)
                c.execute(self.bindings.insert().values(attempt_id=attempt,body=dump(body),digest=digest(body)))
                if ctx["fault"] is not None:ctx["fault"]()
                if not self.current(ctx["claim"].item,datetime.fromisoformat(p["quote_deadline"]),h):
                    raise FixtureFinalFence("typed downstream late native quote")
            return result
        def arm(**kw):
            if selected(kw.get("identity"),kw.get("symbol")) and not e._legacy_safety_outcome(kw["identity"],kw["attempt_id"]):return None
            return old_arm(**kw)
        def lower(method):
            original=getattr(rt.receipts.sell,method)
            def guarded(*a,**kw):
                identity=kw.get("identity",a[0] if a else None)
                if selected(identity,kw.get("symbol")) and not e._legacy_safety_outcome(identity,kw.get("attempt_id")):
                    raise SettlementConflict("FIXTURE_TYPED_DOWNSTREAM_RECEIPT_ONLY")
                return original(*a,**kw)
            return guarded
        def drain(d,*args,**kw):
            with g.engine.connect() as c:r=one(c,g.receipts,digest=d)
            if r is not None:
                _,identity,_,attempt,physical=_decode_sell_receipt(r,d)
                if selected(identity,physical["symbol"]) and not e._legacy_safety_outcome(identity,attempt):
                    raise SettlementConflict("FIXTURE_TYPED_DOWNSTREAM_RECEIPT_ONLY")
            return old_drain(d,*args,**kw)
        try:
            with ExitStack() as stack:
                stack.enter_context(patch.object(native_runtime,"read_stage_ledger",reader))
                def guard_factory(*a,**kw):
                    ctx=self.reserve_call.get()
                    selected_call=(ctx is not None and ctx["spec"] is not None and len(a)>=3
                        and a[0]==self.scope and a[1]==self.symbol and a[2]==e.identity.lifecycle_id)
                    return (SelectedTypedStageGuard if selected_call else KRStageGuard)(*a,**kw)
                stack.enter_context(patch.object(native_runtime,"KRStageGuard",guard_factory))
                stack.enter_context(patch.object(native_stage,"validate_stage_guard",validator))
                stack.enter_context(patch.object(rt,"reserve_pb1_protection",side_effect=runtime_call))
                stack.enter_context(patch.object(rt._sell,"reserve_then_complete",side_effect=handoff))
                stack.enter_context(patch.object(g,"reserve_sell",side_effect=gateway))
                stack.enter_context(patch.object(rt._sell_fence,"arm",side_effect=arm))
                for m in ("bind_ack","bind_kr_original_ack","recover_kr_historical_ack","receive"):
                    stack.enter_context(patch.object(rt.receipts.sell,m,side_effect=lower(m)))
                stack.enter_context(patch.object(rt.receipts.sell,"drain",side_effect=drain))
                yield self
        finally:self._installed=False

    def reserve_stage(self,spec,claim,hp,snapshot,*,fault=None,other=False):
        need(self._installed and spec==self.stage_specs()[spec.stage] and self.reserve_call.get() is None and claim.scope==self.scope
            and claim.item.event.symbol==self.symbol)
        ctx=dict(spec=spec,claim=claim,snapshot=snapshot,fault=fault,proof=None,guard=None)
        token=self.reserve_call.set(ctx)
        try:
            native=self.e.native_args(claim,hp,self.position_for(spec,hp.proven[0].quantity),spec.tick,other)
            daily=self.daily_for(spec)
            if daily is not None:native["runner_daily"]=daily
            return self.rt.reserve_pb1_protection(claim,attempt_id=spec.attempt,client_order_key=spec.client,writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_custody=True,**native)
        finally:self.reserve_call.reset(token)

    def probe_runner_same_day(self,claim,hp,snapshot,daily):
        """Read-only original actual strategy probe. No stage reservation even if a runner candidate appears."""
        need(self._installed and self.reserve_call.get() is None)
        token=self.reserve_call.set(dict(spec=None,claim=claim,snapshot=snapshot,fault=None,proof=None,guard=None))
        try:
            native=self.e.native_args(claim,hp,self.fx.position(hp.proven[0].quantity)|{"entry_date":self.e.buy_identity.trade_date.isoformat()},"same-day-runner",False)|{"runner_daily":daily}
            return self.rt.reserve_pb1_protection(claim,attempt_id="runner-denied",client_order_key="runner-denied",
                writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,**native)
        finally:self.reserve_call.reset(token)

    def read_current(self):
        try:
            with self.g.engine.begin() as c:return self.chain(c,current=True)[0]
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):
            return TypedLedger("KR_TYPED_PREFIX_UNPROVEN")

class StageExecutionFixture:
    """Reuse actual selected scratch preIO and receipt kernel, new exact V2
    link is independently verified against typed predecessor and whole-root
    inventory. This is not an ordinary runtime or generic stage grant.
    """
    def __init__(self,manager,spec):
        self.manager=manager;self.spec=spec;self.identity=manager.identity(spec);self.scope=manager.scope
        self.symbol=manager.symbol;self.g=manager.g;self.rt=manager.rt
        self.preio=TypedFixturePreIO(self);self.receipts=SelectedDownstreamReceipt(self)
    def current(self,*args):return self.manager.current(*args)
    def link(self,c,identity,symbol,attempt,*,require_journal):
        need(identity==self.identity and symbol==self.symbol and attempt==self.spec.attempt)
        if self.spec.stage in self.manager.closed:
            # Closed later native stage retained exact original prefix and
            # original receipt through all subsequent completed stages.
            ledger,_,h=self.manager.chain(c,current=False)
            need(self.spec.stage in ledger.states)
            live=self.manager.local_link(c,self.spec,terminal=True)
        else:
            ledger,live,h=self.manager.chain(c,active=self.spec,current=False)
        need(live is not None and (not require_journal or live["j"] is not None))
        return live["projected"],live["item"],live["r"],live["j"]
    def complete_preio_roots(self,c,p,r,j):
        need(self.manager._installed and self.spec.stage not in self.manager.closed)
        ledger,live,h=self.manager.chain(c,active=self.spec,current=True)
        need(live["projected"]==p and live["r"]==r and live["j"]==j and self.manager.allowed_stage(ledger,self.spec.stage))

class SelectedDownstreamReceipt(TypedFixtureReceipt):
    def drain_sell(self,receipt_digest,*,lock_timeout_ms=None):
        # Bind strictly to this existing original native receipt/drain call.
        # The original atomic kernel creates initial evidence before apply;
        # only its true callback, on its own txn, gets this ephemeral context.
        manager=self.x.manager;spec=self.x.spec
        with self.x.g.engine.connect() as c:
            rr=one(c,self.x.g.receipts,digest=receipt_digest)
            need(rr is not None)
            _,identity,obs,attempt,physical=_decode_sell_receipt(rr,receipt_digest)
            need(identity==self.x.identity and attempt==spec.attempt and physical==manager.physical)
        import trader.compact_core_v4.settlement_inbox as native_settle
        original=native_settle.settle_atomic
        def exact_settle(engine,observation,apply,**kw):
            need(engine is manager.g.engine and observation==obs and manager.atomic_apply.get() is None)
            inserted=[];key=canonical_settlement_key(obs);eid=_evidence_id(obs)
            def after_insert(conn,cursor,statement,parameters,context,executemany):
                compiled=getattr(context,"compiled",None);stmt=getattr(compiled,"statement",None)
                table=getattr(stmt,"table",None);params=getattr(context,"compiled_parameters",None)
                if (not executemany and getattr(stmt,"is_insert",False) and (table is applications or table is evidence)
                        and type(params) is list and len(params)==1 and params[0].get("settlement_key")==key
                        and (table is applications or params[0].get("evidence_id")==eid)):
                    inserted.append((conn,table,cursor.rowcount))
            def exact_apply(c,actual,decision):
                # Evidence/app shape is not enough: original INSERT ON
                # CONFLICT DO NOTHING must actually insert BOTH exact rows
                # in this very transaction. A persisted app-only marker can
                # otherwise reach the real callback. Observe DML only; no
                # added SQL/lock or altered original rowcount.
                native_inserts=[(table,count) for conn,table,count in inserted if conn is c]
                if not (c.engine is manager.g.engine and c.in_transaction() and actual==obs and decision==preview_decision(obs)
                        and len(native_inserts)==2 and native_inserts[0][0] is applications and native_inserts[0][1]==1
                        and native_inserts[1][0] is evidence and native_inserts[1][1]==1 and manager.atomic_apply.get() is None):
                    raise SettlementConflict("FIXTURE_DOWNSTREAM_ATOMIC_INSERT_WITNESS_UNPROVEN")
                token=manager.atomic_apply.set((c,spec,receipt_digest,obs,decision))
                try:return apply(c,actual,decision)
                finally:manager.atomic_apply.reset(token)
            sa.event.listen(engine,"after_cursor_execute",after_insert)
            try:return original(engine,observation,exact_apply,**kw)
            finally:sa.event.remove(engine,"after_cursor_execute",after_insert)
        with patch.object(native_settle,"settle_atomic",side_effect=exact_settle):
            return super().drain_sell(receipt_digest,lock_timeout_ms=lock_timeout_ms)

    def receive_sell(self,**kw):
        # This downstream fixture implements only actual complete original
        # terminal fill, not a production partial/cancel adapter. Never queue
        # a caller-invented cumulative receipt through this isolated bridge.
        try:
            spec=self.x.spec;manager=self.x.manager;book=kw.get("book")
            need(kw.get("identity")==self.x.identity and kw.get("attempt_id")==spec.attempt
                and kw.get("client_key")==spec.client and kw.get("symbol")==self.x.symbol
                and kw.get("broker_order_no")==spec.odno and book==manager.books.get(spec.stage))
            raw=book.rows[-1];need(q(raw,"ord_qty")==q(raw,"tot_ccld_qty") and q(raw,"rmn_qty")==0
                and cancel_qty(raw)==0 and q(raw,"rjct_qty")==0)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("FIXTURE_DOWNSTREAM_FULL_NATIVE_CAPTURE_REQUIRED") from exc
        return super().receive_sell(**kw)
    def _validate_sell_link(self,row,*,identity,symbol,attempt_id,client_key,infinite):
        try:
            need(not infinite and row is not None)
            with self.x.g.engine.connect() as c:p,item,r,j=self.x.link(c,identity,symbol,attempt_id,require_journal=True)
            raw=p["_native_payload"]
            need(row["native_kr_proof"]==raw and row["native_kr_proof_digest"]==kr_proof_digest(raw)
                and row["kr_native_intent"]==j["kr_native_intent"] and row["token_digest"]==j["token_digest"]
                and row["identity"]==raw["event_id"] and row["digest"]==raw["event_digest"] and row["qty"]==raw["qty"]
                and client_key==p["client_key"])
            return row
        except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_SELECTED_DOWNSTREAM_NATIVE_V2_LINK_UNPROVEN") from exc
