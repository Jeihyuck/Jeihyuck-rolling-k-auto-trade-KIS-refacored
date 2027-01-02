"""Validation-only exact US typed TP1 stage completion/downstream audit.

Separate from orderless remaining/retry proof. Reads actual terminal first
and optional actual ordinal2 proof rows (never relabel their proof kinds).
No stage flag mutation, order authority, live source auth or product route.
"""
from dataclasses import dataclass,asdict
from datetime import datetime,date,timedelta
from decimal import Decimal
from hashlib import sha256
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.decision_events import ClockSource,EventKind,Lane
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4.balance_custody_evidence import account_balance_current,account_source_digest
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1Proof,USStandardTP1FixtureRoute,tp1_identity
from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondFixture,USStandardTP1SecondProof,KIND as SECOND_KIND
from tp1_common_target_fixture_registry import key_for
from tp1_common_locked_continuation import (PriorTerminalRoot,LinkedAttempt,BoundedLinkedInventory,_receipt_economics,_primitive,IncompleteInventory)
from tp1_common_orderless_continuation import StageTargetRoot,digest,dump,hash_text,is_sha
from us_tp1_native_cancel_fixture import FakeBook,verify_book,exact_original,exact_terminal_cancel,dg
from trader.us.data_provider import normalize_us_order_status_row
from trader.us.utils.order_no import normalize_us_order_no

FIRST_KIND="US_STANDARD_TP1_NATIVE_VALIDATION_V1"
MODE="ISOLATED_TYPED_COMPLETION_READ_ONLY_NO_AUTHORITY"

def require(ok,why):
    if not ok:raise ValueError("US_COMPLETION_FIXTURE:"+why)

@dataclass(frozen=True)
class ActualFullLeg:
    """Exact local full native evidence; unlike common synthetic continuation,
    actual second proof kind is retained verbatim. No authorization."""
    ordinal:int
    attempt_id:str
    client_key:str
    requested_qty:int
    filled_qty:int
    cumulative_notional:Decimal
    state:str
    stage_proof_digest:str
    proof_kind:str
    event_id:str
    event_digest:str
    event_observed_at:datetime
    submitted_at:datetime
    trade_date:date
    exchange:str
    broker_order_no:str
    ack_digest:str
    journal_digest:str
    receipt_digest:str
    terminal_source_digest:str
    terminal_observed_at:datetime
    cancel:None=None

@dataclass(frozen=True)
class CompletionAudit:
    status:str
    target_qty:int|None=None
    confirmed_qty:int|None=None
    remaining_target:int|None=None
    current_holding:int|None=None
    sell_notional:Decimal|None=None
    candidate_sha:str|None=None
    original_target_digest:str|None=None
    proof_digest:str|None=None
    stage_done_diagnostic:bool=False
    product_stage_completed:bool=False
    order_authorized:bool=False

class USCompletionFixture:
    def __init__(self,runtime,registry,source_table,*,mode):
        require(mode==MODE and registry.runtime is runtime and registry.g is runtime._gateway
                and type(source_table) is sa.Table and set(source_table.c.keys())=={"attempt","kind","body","digest"},"explicit fixture")
        self.rt,self.reg,self.g,self.source=runtime,registry,runtime._gateway,source_table

    def _one(self,c,table,where):
        return c.execute(sa.select(table).where(self.g._where(table,where))).mappings().one_or_none()

    def root(self,c,identity,symbol):
        key=key_for(self.rt._scope,symbol,identity.lifecycle_id)
        en,b=self.reg._native_projection(c,key);row=self._one(c,self.reg.targets,key)
        require(en is not None and b is not None and row is not None and b.order_authorized is False,"original typed BUY/root")
        target=self.reg._verified_target(c,row,key,en)
        require(target is not None and target.order_authorized is False,"actual frozen target")
        d=json.loads(target.body);binding=json.loads(b.binding_json)
        root=StageTargetRoot(identity,symbol,target.body,target.digest,binding["candidate_sha"],binding["legacy_sha"],FIRST_KIND,
            b.enrollment_digest,b.receipt_digest,d["target_qty"],d["holding"],d["event_id"],d["event_digest"],datetime.fromisoformat(d["observed_at"]))
        prior=PriorTerminalRoot(b.context.identity,b.context.attempt_id,b.context.client_key,"BUY",b.verified_applied_qty,
            b.verified_applied_notional,b.receipt_digest,b.enrollment_digest)
        require(root.valid() and prior.valid(root) and prior.quantity==root.initial_holding,"exact root economics")
        return root,prior

    def _anchor(self,c,root,buy):
        g=self.g;rt=self.rt;i=root.identity;key=dict(market="US",account=i.account_id,owner="US_STANDARD",cycle=i.lifecycle_id)
        target=self._one(c,self.reg.targets,dict(**key,stage="TP1"));enroll=self._one(c,self.reg.native_enrollment,key)
        refresh=self._one(c,rt._cash_gate.cash_refreshes,dict(attempt_id=buy.attempt_id))
        event=self._one(c,rt._inbox.events,dict(identity=root.first_event_id))
        require(all(x is not None for x in (target,enroll,refresh,event))
            and target["body"]==root.target_body and hash_text(target["body"])==target["digest"]==root.target_digest
            and target["contract_sha"]==root.candidate_sha and target["symbol"]==root.symbol
            and hash_text(enroll["body"])==enroll["digest"]==root.original_buy_enrollment
            and enroll["attempt_id"]==buy.attempt_id and enroll["contract_sha"]==root.candidate_sha
            and refresh["market"]=="US" and refresh["account"]==i.account_id and bool(refresh["proof_digest"])
            and refresh["snapshot_id"]!=refresh["previous_snapshot_id"]
            and event["state"]=="NO_ORDER" and event["no_order_reason"]=="US_NATIVE_PROTECTION_HOLD"
            and event["token"] is None and event["term"] is None and event["symbol"]==root.symbol and event["digest"]==root.first_event_digest,"exact original root+first target event")
        for table,row in ((self.reg.targets,target),(self.reg.native_enrollment,enroll),(rt._cash_gate.cash_refreshes,refresh)):
            rows=[dict(x) for x in c.execute(sa.select(table).limit(2)).mappings().all()]
            require(rows==[dict(row)],"closed original typed root/cash inventory "+table.name)
        item=decode(event["payload"],event["digest"])
        require(event_identity(item)==root.first_event_id and encode(item)[1]==root.first_event_digest
            and item.event.scope==rt._scope and item.event.symbol==root.symbol and item.event.observed_at==root.first_event_observed_at
            and item.event.clock_source is ClockSource.NATIVE_EXCHANGE and item.lane is Lane.PB1_PROTECTION,
            "exact original first target native event")
        # This selected fixture froze the target on an original completed
        # HOLD; no phantom stage order may be linked to the anchor event.
        require(self._one(c,rt._sell.outcomes,dict(identity=root.first_event_id)) is None
            and self._one(c,rt._buy.outcomes,dict(identity=root.first_event_id)) is None,"first target is original HOLD, not a send")
        return digest(_primitive([dict(target),dict(enroll),dict(refresh),dict(event)]))

    def _linked(self,c,attempt,action):
        g=self.g;rt=self.rt;k=dict(attempt_id=attempt)
        a=self._one(c,g.actions,dict(action_key=action));t=self._one(c,g.attempts,k)
        cols=(rt._cash_gate.reserved,g.reservations,g.ack_bindings,g.dispatch_journal,rt._buy.outcomes,rt._sell.outcomes)
        require(a is not None and t is not None and t["action_key"]==a["action_key"],"actual native terminal links")
        rows=[self._one(c,tab,k) for tab in cols]
        return LinkedAttempt(dict(a),dict(t),*(None if r is None else dict(r) for r in rows))

    def _action_exact(self,row,identity):
        return row is not None and all(row[k]==v for k,v in dict(action_key=identity.action_key,env=identity.env,
            market=identity.market,account_id=identity.account_id,trading_epoch_id=identity.trading_epoch_id,
            strategy_owner=identity.strategy_owner,lifecycle_id=identity.lifecycle_id,action=identity.action,
            action_instance=identity.action_instance,trade_date=identity.trade_date).items())

    def _full(self,c,root,buy,proof,linked,*,ordinal,prior=None):
        g=self.g;rt=self.rt;i=root.identity;aid=linked.attempt_id;d=json.loads(proof.body)
        require(proof.valid() and proof.identity==i and proof.symbol==root.symbol and proof.attempt_id==aid
            and d["target_digest"]==root.target_digest and d["original_buy_enrollment"]==root.original_buy_enrollment
            and d["original_buy_receipt"]==root.original_buy_receipt and d["candidate_sha"]==root.candidate_sha
            and d["legacy_sha"]==root.legacy_sha and ((ordinal==1 and type(proof) is USStandardTP1Proof and prior is None
                and proof.qty==root.target_qty==root.initial_holding) or (ordinal==2 and type(proof) is USStandardTP1SecondProof
                and prior is not None and d["terminal_chain_digest"]==prior.terminal_chain_digest(root)
                and d["prior_leg"]==prior.payload() and proof.qty==root.target_qty-prior.filled_qty)),
            "actual exact first/ordinal2 proof kind, target and source")
        r=linked.sell_reservation;t=linked.attempt;k=linked.ack;j=linked.journal;o=linked.sell_outcome
        phys=dict(market="US",account=i.account_id,symbol=root.symbol)
        require(all(x is not None for x in (r,k,j,o)) and self._action_exact(linked.action,i)
            and t["attempt_id"]==r["attempt_id"]==k["attempt_id"]==o["attempt_id"]==j["attempt_id"]==aid
            and linked.cash_reservation is None and linked.buy_outcome is None
            and all(r[z]==k[z]==v for z,v in phys.items()) and t["attempt_no"]==ordinal and t["attempt_state"]=="FILLED"
            and t["authoritative"] is True and t["requested_qty"]==t["cumulative_filled_qty"]==r["requested"]==r["filled"]==proof.qty
            and r["terminal"] is True and r["action_key"]==t["action_key"]==o["action_key"]==j["action_key"]==i.action_key
            and r["client_key"]==t["client_order_key"]==o["client_key"]==k["client_key"]==proof.client_key
            and j["writer_term"]==r["writer_term"]==d["term"] and j["snapshot_id"]==d["snapshot_id"] and is_sha(j["token_digest"])
            and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED") and j["kr_native_intent"] is None
            and k["side"]=="SELL" and k["trade_date"]==i.trade_date and k["exchange"]=="NASD"
            and o["qty"]==proof.qty and o["identity"]==proof.event_id and o["digest"]==proof.event_digest
            and o["native_quote_deadline"]==proof.deadline.isoformat() and o["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(
                    proof.event_id,proof.event_digest,i.action_key,aid,proof.deadline.isoformat()),"exact terminal full attempt/ACK/outcome")
        ev=self._one(c,rt._inbox.events,dict(identity=proof.event_id));item=decode(ev["payload"],ev["digest"])
        require(ev["state"]=="DONE" and ev["token"] is None and ev["term"] is None and ev["digest"]==proof.event_digest
            and event_identity(item)==proof.event_id and encode(item)[1]==proof.event_digest
            and item.event.scope==proof.scope and item.event.symbol==root.symbol and item.event.kind is EventKind.QUOTE
            and item.event.clock_source is ClockSource.NATIVE_EXCHANGE and item.lane is Lane.PB1_PROTECTION,
            "actual native linked quote")
        rec=c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==aid).limit(2)).mappings().all()
        require(len(rec)==1 and rec[0]["state"]=="APPLIED","one exact original full terminal receipt")
        rr=rec[0];ob=dict(rr["body"]["observation"]);ob["broker_trade_date"]=date.fromisoformat(ob["broker_trade_date"])
        ob["execution_price"]=Decimal(ob["execution_price"]);obs=SettlementObservation(**ob)
        require(obs.requested_qty==obs.cumulative_qty==proof.qty and obs.client_order_key==proof.client_key
            and obs.broker_order_no==k["broker_order_no"] and obs.execution_qty is None,"own full native economics")
        raw=self._one(c,self.source,dict(attempt=aid,kind="FIRST_FULL_BOOK" if ordinal==1 else "SECOND_BOOK"))
        require(raw is not None and hash_text(raw["body"])==raw["digest"],"exact retained full source")
        data=json.loads(raw["body"]);rows=[r for p in data["pages"] for r in p["response"]["output"]]
        book=FakeBook(proof.scope,datetime.fromisoformat(data["observed_at"]),raw["body"],raw["digest"],data["query"]["query_id"],
              len(data["pages"]),tuple(normalize_us_order_status_row(r) for r in rows))
        parsed=verify_book(book);matches=[] if parsed is None else [x for x in parsed if x["canonical_order_no"]==normalize_us_order_no(obs.broker_order_no)]
        buy_ack=self._one(c,g.ack_bindings,dict(attempt_id=buy.attempt_id))
        buy_receipt=self._one(c,g.receipts,dict(digest=buy.terminal_receipt_digest))
        require(buy_ack is not None and buy_receipt is not None and buy_receipt["state"]=="APPLIED","exact terminal original BUY raw identity")
        buy_number=normalize_us_order_no(buy_ack["broker_order_no"])
        expected_ids={buy_number,normalize_us_order_no(obs.broker_order_no)}
        if prior is not None:expected_ids|={normalize_us_order_no(prior.broker_order_no),normalize_us_order_no(prior.cancel.cancel_order_no)}
        require(parsed is not None and len(parsed)==len(expected_ids)==(2 if prior is None else 4)
            and {x["canonical_order_no"] for x in parsed}==expected_ids,"closed complete source identities")
        buyrows=[x for x in parsed if x["canonical_order_no"]==buy_number];require(len(buyrows)==1,"one native original BUY row")
        braw=buyrows[0];bobs=buy_receipt["body"]["observation"];buy_at=datetime.fromisoformat(braw["submitted_at_utc"])
        require(braw["normalization_result"]=="normalized" and braw["broker_operation"]=="ORDER" and braw["side"]=="BUY"
            and braw["symbol"]==root.symbol and braw["exchange"]==buy_ack["exchange"]=="NASD" and braw["status"]=="FILLED"
            and braw["requested_qty_present"] is True and braw["filled_qty_present"] is True and braw["remaining_qty_present"] is True
            and braw["broker_open_qty_present"] is True
            and (braw["requested_qty"],braw["filled_qty"],braw["broker_open_qty"])==(buy.quantity,buy.quantity,0)
            and bobs["requested_qty"]==bobs["cumulative_qty"]==buy.quantity and bobs["broker_order_no"]==buy_ack["broker_order_no"]
            and Decimal(braw["raw"]["ft_ccld_unpr3"])*buy.quantity==Decimal(str(braw["avg_price"]))*buy.quantity
                ==Decimal(bobs["execution_price"])*buy.quantity==buy.notional
            and braw["us_trade_date"]==i.trade_date.isoformat() and
            braw["order_timestamp_source"]=="KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
            and buy_at<root.first_event_observed_at,
            "exact fake native BUY economics and explicit source clock, not authenticated execution clock")
        require(len(matches)==1,"one actual full source row");at=datetime.fromisoformat(matches[0]["submitted_at_utc"])
        src=exact_original(book,symbol=root.symbol,broker_order_no=obs.broker_order_no,requested=proof.qty,
             filled=proof.qty,open_qty=0,price=obs.execution_price,submitted_at=at,status="FILLED")
        require(src is not None and item.event.observed_at<=at<book.observed_at,"actual full source chronology")
        source_kind="US_ORIGINAL_NATIVE_FIRST_FULL_FAKE_BOOK_V1" if ordinal==1 else "US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1"
        require(dg(dict(kind=source_kind,attempt_id=aid,client_key=proof.client_key,book=book.raw_pages_digest,
                      raw=src["raw"]))==obs.evidence_digest==k["proof_digest"],"exact source retained local full ACK/receipt")
        if prior is not None:
            require(at>prior.terminal_observed_at and normalize_us_order_no(obs.broker_order_no) not in {
                normalize_us_order_no(prior.broker_order_no),normalize_us_order_no(prior.cancel.cancel_order_no)}
                and exact_terminal_cancel(book,symbol=root.symbol,broker_order_no=prior.broker_order_no,
                    cancel_order_no=prior.cancel.cancel_order_no,requested=prior.requested_qty,filled=prior.filled_qty,
                    cancelled=prior.cancel.cancelled,price=prior.cumulative_notional/prior.filled_qty,submitted_at=prior.submitted_at) is not None,
                    "actual ordinal2 original terminal source retains prior cancel")
        return ActualFullLeg(ordinal,aid,proof.client_key,proof.qty,obs.cumulative_qty,obs.execution_price*obs.cumulative_qty,
               "FILLED",proof.digest,d["kind"],proof.event_id,proof.event_digest,item.event.observed_at,at,
               i.trade_date,obs.exchange,obs.broker_order_no,k["proof_digest"],dg(dict(j)),rr["digest"],book.raw_pages_digest,book.observed_at)
    def _inventory(self,c,root,buy,legs,proof_rows):
        g=self.g;rt=self.rt;i=root.identity
        links=(self._linked(c,buy.attempt_id,buy.identity.action_key),)+tuple(self._linked(c,l.attempt_id,i.action_key) for l in legs)
        require(self._action_exact(links[0].action,buy.identity) and all(self._action_exact(x.action,i) for x in links[1:]),"exact economic action scope")
        tables=(g.actions,g.attempts,rt._cash_gate.reserved,g.reservations,g.ack_bindings,g.dispatch_journal,rt._buy.outcomes,rt._sell.outcomes)
        field_names=("action","attempt","cash_reservation","sell_reservation","ack","journal","buy_outcome","sell_outcome")
        snapshots=[]
        for tab,name in zip(tables,field_names):
            expected={}
            for link in links:
                row=getattr(link,name)
                if row is None:continue
                pk=tuple(row[k.name] for k in tab.primary_key.columns)
                require(pk not in expected or expected[pk]==row,"consistent shared action")
                expected[pk]=row
            rows=[dict(r) for r in c.execute(sa.select(tab).limit(len(expected)+1)).mappings().all()]
            require(len(rows)==len(expected) and {tuple(row[k.name] for k in tab.primary_key.columns):row for row in rows}==expected,
                 "closed actual terminal fixture "+tab.name)
            snapshots.append(rows)
        receipts=[dict(r) for r in c.execute(sa.select(g.receipts).limit(129)).mappings().all()]
        require(len(receipts)<129 and all(r["attempt_id"] in {x.attempt_id for x in links} and r["market"]=="US"
            and r["account"]==i.account_id and r["symbol"]==root.symbol and r["state"]=="APPLIED" for r in receipts),
            "no unresolved/orphan terminal receipt")
        cancel=[dict(r) for r in c.execute(sa.select(g.cancel_proofs).limit(4)).mappings().all()]
        require(set(r["attempt_id"] for r in cancel)=={l.attempt_id for l in legs if l.cancel is not None}
             and len(cancel)==len([l for l in legs if l.cancel is not None]),"no unexpected cancel")
        eventids=[(x.buy_outcome or x.sell_outcome)["identity"] for x in links]
        require(len(eventids)==len(set(eventids)),"distinct actual event linkage")
        events=[dict(r) for r in c.execute(sa.select(rt._inbox.events).where(rt._inbox.events.c.identity.in_(eventids)).limit(len(eventids)+1)).mappings().all()]
        require(len(events)==len(eventids) and all(r["state"]=="DONE" for r in events),"exact actual order events")
        apps=[dict(r) for r in c.execute(sa.select(applications).limit(8)).mappings().all()]
        evd=[dict(r) for r in c.execute(sa.select(evidence).limit(129)).mappings().all()]
        require(len(apps)==len(links) and len(evd)==len(receipts),"complete exact per-order economics")
        for t in (g.local_no_send,g.tqqq_cancel_proofs,g.tqqq_exit_proofs,g.us_runner_proofs,g.us_runner_quote_refresh):
            require(not c.execute(sa.select(t.c.attempt_id).limit(1)).first(),"no conflicting specialized proof")
        inv=BoundedLinkedInventory("TERMINAL_COMPLETION_LOCAL_AUDIT_ONLY",links,tuple(events),tuple(receipts),tuple(cancel),
                                   tuple(apps),tuple(evd),tuple(proof_rows))
        # Common exact receipt↔evidence↔economic application verification,
        # supplied original actual separate first/ordinal2 proof rows, never
        # projected into a fake proof table or relabeled synthetic kind.
        _receipt_economics(inv,root,(buy,),legs)
        ordered=lambda rows:sorted(rows,key=lambda row:dump(_primitive(row)))
        return digest(_primitive([tuple(ordered(rows) for rows in snapshots),ordered(events),ordered(receipts),
                                  ordered(cancel),ordered(apps),ordered(evd),ordered(proof_rows)]))
    def _source_current(self,c,root,holding,term,after,clock,snapshot):
        g=self.g;i=root.identity;key=dict(market="US",account=i.account_id);phys=dict(**key,symbol=root.symbol)
        w=g._locked(c,g.writer,key,"term");inv=g._locked(c,g.custody,phys,"holding")
        require(w is not None and w["epoch"]==i.trading_epoch_id and w["term"]==term and inv is not None
             and type(snapshot) is str and snapshot.startswith("account-balance-") and inv["snapshot_id"]==snapshot and (inv["holding"],inv["orderable"])==(holding,holding)
             and inv["uncertain"] is False,"fresh exact residual custody")
        owned=c.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(g._where(g.binding,dict(**phys,epoch=i.trading_epoch_id))).limit(2)).all()
        require(owned==[("US_STANDARD",i.lifecycle_id)],"exact old cycle custody binding")
        p=self._one(c,g.balance_poll_state,key);source=inv["account_source_proof"]
        require(p is not None and source is not None and p["failures"]==0 and p["next_ms"]==0 and p["active_token"] is None
            and p["lease_until_ms"] is None and p["verified_roster"] is not None
            and all(source[k]==v for k,v in dict(snapshot=snapshot,market="US",account=i.account_id,symbol=root.symbol,owner="US_STANDARD",
                lifecycle=i.lifecycle_id,epoch=i.trading_epoch_id,date=i.trade_date.isoformat(),term=term,revision=inv["revision"],
                holding=holding,orderable=holding).items()),"complete original account source")
        roster=p["verified_roster"];rows=tuple(CustodyRow(*r) for r in roster["rows"])
        require(len({row.symbol for row in rows})==len(rows) and all(type(row.symbol) is str and bool(row.symbol)
            and type(row.holding) is int and type(row.orderable) is int and 0<=row.orderable<=row.holding for row in rows)
            and balance_rows_digest(rows)==roster["rows_sha256"]==source["rows_sha256"] and
            [row for row in rows if row.symbol==root.symbol]==[CustodyRow(root.symbol,holding,holding)],
            "explicit residual or explicit zero, never missing-as-zero")
        observed=datetime.fromisoformat(roster["observed"]);now=clock()
        src=account_source_digest(self.rt._scope,term,p["verified_token"],roster["observed"],roster["rows_sha256"])
        require(after<observed<=now<observed+timedelta(seconds=30) and source["observed"]==roster["observed"]
            and source["source_token"]==p["verified_token"] and source["source_digest"]==p["verified_source_digest"]==src
            and account_balance_current(inv,self.rt._scope,i,term,clock),"actual fresh complete account source after terminal fill")
        return src,digest(_primitive([dict(w),dict(inv),dict(p)]))
    def read(self,identity,symbol,*,writer_term,snapshot_id,clock):
        with self.g.engine.begin() as c:
            return self.read_locked(c,identity,symbol,writer_term=writer_term,snapshot_id=snapshot_id,clock=clock)

    def read_locked(self,c,identity,symbol,*,writer_term,snapshot_id,clock):
        fail=lambda reason: CompletionAudit(reason)
        try:
            g=self.g;rt=self.rt
            require(c.engine is g.engine and c.in_transaction(),"same original connection/writer")
            if identity!=tp1_identity(rt._scope,identity.lifecycle_id) or symbol=="TQQQ":return fail("COMPLETION_IDENTITY_UNPROVEN")
            key=dict(market="US",account=identity.account_id);phys=dict(**key,symbol=symbol)
            w=g._locked(c,g.writer,key,"term");inv=g._locked(c,g.custody,phys,"holding")
            require(w is not None and w["epoch"]==identity.trading_epoch_id and w["term"]==writer_term and inv is not None,
                    "same original writer/custody lock")
            if c.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
                return fail("WAIT_UNRESOLVED_NATIVE_EVIDENCE")
            root,buy=self.root(c,identity,symbol)
            anchor=self._anchor(c,root,buy)
            a=self._one(c,g.actions,dict(action_key=identity.action_key))
            require(self._action_exact(a,identity) and a["target_qty"]==root.target_qty,"actual stage action identity")
            if (a["action_state"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"])!=("SATISFIED",root.target_qty,0,None):
                return fail("STAGE_ECONOMICS_NOT_FULLY_CONFIRMED")
            first=c.execute(sa.select(g.us_standard_tp1_proofs).limit(2)).mappings().all()
            second=c.execute(sa.select(g.us_standard_tp1_second_proofs).limit(2)).mappings().all()
            require(len(first)==1 and len(second)<=1,"exact original stage proof inventory")
            f=first[0];fd=json.loads(f["payload"])
            fp=USStandardTP1Proof(rt._scope,identity,fd["event_id"],fd["event_digest"],f["attempt_id"],fd["client_key"],fd["qty"],f["payload"],f["proof_digest"])
            require(fp.valid() and fp.symbol==symbol and f["market"]=="US" and f["account"]==identity.account_id and f["cycle"]==identity.lifecycle_id
                    and f["stage"]=="TP1","actual first canonical typed proof")
            if second:
                route=g._us_standard_tp1_fixture
                require(type(route) is USStandardTP1FixtureRoute and type(route.second) is USStandardTP1SecondFixture,"explicit original ordinal2 fixture")
                p2=route.second.stored(c,identity,second[0]["attempt_id"])
                rr,bb,leg1=route.second._prefix(c,p2)
                require((rr,bb)==(root,buy) and leg1.attempt_id==fp.attempt_id and leg1.stage_proof_digest==fp.digest,
                        "exact original retained cancelled first leg")
                leg2=self._full(c,root,buy,p2,self._linked(c,p2.attempt_id,identity.action_key),ordinal=2,prior=leg1)
                require(a["filled_qty_before_attempt"]==leg1.filled_qty,"actual ordinal2 stage base")
                legs=(leg1,leg2);expected_sources={(leg1.attempt_id,"PARTIAL_BOOK"),(leg1.attempt_id,"CANCEL_SOURCE"),(leg2.attempt_id,"SECOND_BOOK")}
            else:
                leg1=self._full(c,root,buy,fp,self._linked(c,fp.attempt_id,identity.action_key),ordinal=1)
                require(a["filled_qty_before_attempt"]==0,"exact first stage base")
                legs=(leg1,);expected_sources={(leg1.attempt_id,"FIRST_FULL_BOOK")}
            require(sum(l.filled_qty for l in legs)==root.target_qty and len({l.client_key for l in legs})==len(legs),"stage-wide exact terminal conservation")
            raw=[dict(x) for x in c.execute(sa.select(self.source).limit(len(expected_sources)+1)).mappings().all()]
            require(len(raw)==len(expected_sources) and {(z["attempt"],z["kind"]) for z in raw}==expected_sources
                    and all(hash_text(x["body"])==x["digest"] for x in raw),"closed actual full native source rows")
            proof_rows=tuple(dict(x) for x in first+second)
            econ=self._inventory(c,root,buy,legs,proof_rows)
            holding=root.initial_holding-root.target_qty;total=sum(l.cumulative_notional for l in legs)
            src,source_fingerprint=self._source_current(c,root,holding,writer_term,legs[-1].terminal_observed_at,clock,snapshot_id)
            # Final exact read-only revalidation; do not infer an active
            # stage permission or perform stage DML from this audit.
            require(self.root(c,identity,symbol)==(root,buy) and self._anchor(c,root,buy)==anchor,"retained original root final")
            latest_proofs=tuple(dict(x) for t in (g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs)
                   for x in c.execute(sa.select(t).limit(3)).mappings().all())
            latest_raw=[dict(x) for x in c.execute(sa.select(self.source).limit(len(expected_sources)+1)).mappings().all()]
            require(digest(_primitive(latest_proofs))==digest(_primitive(proof_rows))
                and digest(_primitive(sorted(latest_raw,key=dump)))==digest(_primitive(sorted(raw,key=dump))),
                "exact actual proof and raw source inventory final")
            require(self._inventory(c,root,buy,legs,latest_proofs)==econ
                and self._source_current(c,root,holding,writer_term,legs[-1].terminal_observed_at,clock,snapshot_id)==(src,source_fingerprint),
                "exact final stage and residual source")
            proof_digest=digest(dict(kind="US_TYPED_STAGE_DONE_AUDIT_ONLY",target=root.target_digest,candidate=root.candidate_sha,
                 original_buy=root.original_buy_receipt,receipt_digests=[l.receipt_digest for l in legs],
                 local_economics=econ,native_source_rows=digest(_primitive(sorted(raw,key=dump))),account=src,holding=holding,quantity=root.target_qty,
                 amount=str(total),typed_actual_proof_kinds=[l.proof_kind for l in legs]))
            return CompletionAudit("DONE_CONFIRMED_AUDIT_ONLY",root.target_qty,root.target_qty,0,holding,total,
                                   root.candidate_sha,root.target_digest,proof_digest,True)
        except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
            return fail("TYPED_STAGE_COMPLETION_UNPROVEN")
