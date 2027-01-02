"""Decision-only exact original US STR05 selected fixture gate.

No reserve, dispatch, stage completion, product/default or current broker
authority. Distinct strategy from TP1; original hard/soft/Runner priority
and current source preserved, no retrospective enrollment or hidden retry.
"""
from dataclasses import dataclass,asdict
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json,sqlite3,traceback
import sqlalchemy as sa
from contextlib import closing
from pathlib import Path

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import encode,event_identity,_dump
from trader.compact_core_v4.balance_custody_evidence import account_balance_current,account_source_digest
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest
from trader.compact_core_v4.holding_ownership import HoldingProof
from trader.compact_core_v4.us_tp1_native_target import AppliedBuyFixture,_original_clear
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.settlement_inbox import _digest as original_digest
from trader.compact_core_v4.us_tp1_policy_review import (FirstObservation,GivebackObservation,ReviewScope,ReviewContract,
    verify_review,first_tp_review,giveback_review,choose_review)
from trader.us.market_state_overlay import resolve_profit_capture_stage_quantity,build_profit_capture_intents
from trader.us.entry_timing.opening_observer import load_bars
from trader.settlement.schema import applications,evidence as settlement_evidence
from tp1_common_locked_continuation import PriorTerminalRoot,LinkedAttempt,BoundedLinkedInventory,_receipt_economics,IncompleteInventory,_primitive
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry,read_typed_enrollment
from tp1_common_target_fixture_registry import key_for
from us_str05_held_minute_source_0102 import series,verify_capture,require
from us_tp1_native_cancel_fixture import dg,dump
from us_str05_debt_gate_0102 import identity_for,one,locked_scope,_stage_debt

AGE=timedelta(seconds=5)
ACTION="SELL:STR05_B"

@dataclass(frozen=True)
class STR05DecisionAudit:
    status:str
    target_qty:int=0
    body:str|None=None
    digest:str|None=None
    order_authorized:bool=False

@dataclass(frozen=True)
class TerminalBuyLocalSeal:
    body:str
    digest:str

@dataclass(frozen=True)
class SelectedTerminalBuyLocalWitness:
    """Explicit selected fixture retained observation, not exchange fill time
    or cold/runtime source authentication. Captured only at actual original
    terminal receipt readback while writer/custody held."""
    seal:TerminalBuyLocalSeal
    buy_identity:SemanticActionIdentity
    enrollment_table:object
    receipt_digest:str
    symbol:str
    engine:object
    verify_historical_buy:object

    @property
    def observed_at(self):
        return datetime.fromisoformat(json.loads(self.seal.body)["terminal_local_observed_at"])

    @classmethod
    def capture(cls,c,rt,*,enrollment_table,buy_identity,receipt_digest,symbol,verify_historical_buy,snapshot,term,cash_proof):
        g=rt._gateway;sc=rt._scope;phys=dict(market="US",account=buy_identity.account_id,symbol=symbol)
        require(c.engine is g.engine and c.in_transaction() and c.dialect.name=="postgresql"
            and buy_identity.market=="US" and buy_identity.action=="ENTRY" and buy_identity.env=="practice"
            and buy_identity==SemanticActionIdentity("practice",sha256(sc.account.encode()).hexdigest(),"US",sc.epoch,
                "US_STANDARD",buy_identity.lifecycle_id,"ENTRY",sc.trading_date),"exact original prospective BUY scope")
        w=g._locked(c,g.writer,dict(market="US",account=buy_identity.account_id),"term")
        v=g._locked(c,g.custody,phys,"holding")
        owner=c.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
             g._where(g.binding,dict(**phys,epoch=sc.epoch))).limit(2)).all()
        require(w is not None and w["epoch"]==sc.epoch and w["term"]==term==rt._writer_term and v is not None
            and v["snapshot_id"]==snapshot and v["uncertain"] is False and owner==[("US_STANDARD",buy_identity.lifecycle_id)],
            "same original terminal BUY writer/custody/owner")
        buy=read_typed_enrollment(c,runtime=rt,enrollment_table=enrollment_table,identity=buy_identity,
                 symbol=symbol,receipt_digest=receipt_digest,verify_historical_adapter=verify_historical_buy)
        require(buy.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and not buy.order_authorized
            and buy.verified_applied_qty==v["holding"]==v["orderable"],"actual terminal original BUY receipt readback")
        observed=rt._gate.clock()
        require(observed>=buy.context.decision_at and observed.tzinfo is not None,"actual local BUY observation clock")
        require(getattr(rt,"_str05_selected_local_buy_witness",None) is None
            and type(cash_proof) is TerminalBuyCashProof and cash_proof.authoritative is True
            and cash_proof.spendable_after_debit_before_local_reserves is True and cash_proof.currency=="USD"
            and cash_proof.writer_term==term and cash_proof.debit==buy.verified_applied_notional and cash_proof.fee>=0,
            "one selected actual original BUY cash proof")
        cash_payload=dict(action=buy_identity.action_key,symbol=symbol,attempt_id=buy.context.attempt_id,
            proof={k:str(v) if isinstance(v,Decimal) else v for k,v in asdict(cash_proof).items()})
        refresh=one(c,g,rt._cash_gate.cash_refreshes,dict(attempt_id=buy.context.attempt_id))
        cash=one(c,g,rt._cash_gate.cash,dict(market="US",account=buy_identity.account_id))
        require(refresh is not None and cash is not None and refresh["proof_digest"]==original_digest(cash_payload)
            and refresh["market"]=="US" and refresh["account"]==buy_identity.account_id
            and refresh["snapshot_id"]==cash["snapshot_id"]==cash_proof.snapshot_id
            and refresh["previous_snapshot_id"]==cash_proof.previous_snapshot_id
            and cash["currency"]=="USD" and cash["epoch"]==sc.epoch and cash["uncertain"] is False
            and cash["spendable_micros"]==_micros(cash_proof.spendable,"USD"),"actual retained original BUY cash refresh preimage")
        roots=cls._read_immutable(c,rt,enrollment_table,buy)
        body=dump(dict(kind="US_STR05_SELECTED_TERMINAL_BUY_LOCAL_OBSERVATION",market="US",account=buy_identity.account_id,
            epoch=sc.epoch,cycle=buy_identity.lifecycle_id,symbol=symbol,term=term,terminal_local_observed_at=observed.isoformat(),
            original_buy_receipt=receipt_digest,original_buy_enrollment=buy.enrollment_digest,original_buy_event=buy.context.bar_event_id,
            original_immutable_roots=roots,original_cash_refresh_preimage=cash_payload,original_cash_refresh_digest=refresh["proof_digest"],
            actual_fixture_buy_fee=str(cash_proof.fee),local_custody_snapshot=snapshot,local_custody_revision=v["revision"],
            fixture_only=True,exchange_fill_timestamp_proven=False,order_authorized=False))
        minted=cls(TerminalBuyLocalSeal(body,sha256(body.encode()).hexdigest()),buy_identity,enrollment_table,
                   receipt_digest,symbol,g.engine,verify_historical_buy)
        # Explicit selected in-process fixture binding only. Reopened runtime
        # has no such witness; no restoration or historical source auth.
        rt._str05_selected_local_buy_witness=minted
        return minted

    @staticmethod
    def _read_immutable(c,rt,enrollment_table,buy):
        g=rt._gateway;i=buy.context.identity;k=dict(market=i.market,account=i.account_id,owner=i.strategy_owner,cycle=i.lifecycle_id)
        rows=(one(c,g,enrollment_table,k),one(c,g,g.receipts,dict(digest=buy.receipt_digest)),
              one(c,g,rt._inbox.events,dict(identity=buy.context.bar_event_id)),
              one(c,g,rt._cash_gate.cash_refreshes,dict(attempt_id=buy.context.attempt_id)))
        require(all(x is not None for x in rows),"exact original immutable local BUY observation roots")
        return dg(_primitive(tuple(dict(x) for x in rows)))

    def verify(self,c,rt,reg,seal,buy,*,term):
        g=rt._gateway;sc=rt._scope;i=self.buy_identity;b=json.loads(seal.body)
        require(type(self) is SelectedTerminalBuyLocalWitness and type(seal) is TerminalBuyLocalSeal
            and getattr(rt,"_str05_selected_local_buy_witness",None) is self and seal is self.seal and dump(b)==seal.body and sha256(seal.body.encode()).hexdigest()==seal.digest
            and c.engine is self.engine is g.engine and c.in_transaction()
            and reg.buy_identity==i and reg.native_enrollment is self.enrollment_table
            and reg.original_receipt_digest==self.receipt_digest and reg.buy_symbol==self.symbol
            and reg.verify_historical_buy is self.verify_historical_buy and buy.context.identity==i
            and all(b[k]==v for k,v in dict(kind="US_STR05_SELECTED_TERMINAL_BUY_LOCAL_OBSERVATION",market="US",account=i.account_id,
                epoch=sc.epoch,cycle=i.lifecycle_id,symbol=self.symbol,term=term,original_buy_receipt=buy.receipt_digest,
                original_buy_enrollment=buy.enrollment_digest,original_buy_event=buy.context.bar_event_id,
                fixture_only=True,exchange_fill_timestamp_proven=False,order_authorized=False).items())
            and b["original_immutable_roots"]==self._read_immutable(c,rt,self.enrollment_table,buy)
            and b["original_cash_refresh_digest"]==original_digest(b["original_cash_refresh_preimage"])
                ==one(c,g,rt._cash_gate.cash_refreshes,dict(attempt_id=buy.context.attempt_id))["proof_digest"]
            and b["actual_fixture_buy_fee"]==b["original_cash_refresh_preimage"]["proof"]["fee"]
            and self.observed_at>=buy.context.decision_at,"same retained selected local original terminal BUY observation")
        return self.observed_at

@dataclass(frozen=True)
class SingleBuyAuditScope:
    identity:SemanticActionIdentity
    symbol:str

def _closed_single_buy(c,rt,reg,identity,symbol,buy):
    """Reuse original common receipt/evidence/application audit for exact
    one BUY root, with no fabricated TP1 target or sell stage."""
    g=rt._gateway;ctx=buy.context;aid=ctx.attempt_id
    def full(tab,limit):
        rows=[dict(r) for r in c.execute(sa.select(tab).limit(limit+1)).mappings().all()]
        require(len(rows)<=limit,"bounded selected BUY inventory "+tab.name)
        return sorted(rows,key=lambda r:dump(_primitive(r)))
    def only(tab):
        rows=full(tab,1);require(len(rows)==1,"exact selected root inventory "+tab.name);return rows[0]
    a=only(g.actions);t=only(g.attempts);br=only(rt._cash_gate.reserved);ack=only(g.ack_bindings)
    en=only(reg.native_enrollment);refresh=only(rt._cash_gate.cash_refreshes);poll=only(g.balance_poll_state)
    i=ctx.identity
    # Original BuyCashGateTest.setUp (unchanged d232 fixture) explicitly
    # creates two account cash rows, US and inert KR. Never drop or broaden
    # the second market's original cash; close both exact fixture rows.
    cash_rows=full(rt._cash_gate.cash,2)
    require(len(cash_rows)==2 and {(r["market"],r["account"]) for r in cash_rows}=={("US",i.account_id),("KR",i.account_id)},
        "exact original two independent fixture market cash rows")
    cash=next(r for r in cash_rows if r["market"]=="US");kr=next(r for r in cash_rows if r["market"]=="KR")
    require(kr==dict(market="KR",account=i.account_id,currency="KRW",epoch=i.trading_epoch_id,snapshot_id="cash",
         spendable_micros=100_000_000,uncertain=False,revision=0),"unchanged exact original independent KR fixture cash")
    require(en["market"]=="US" and en["account"]==i.account_id and en["owner"]=="US_STANDARD" and en["cycle"]==i.lifecycle_id
            and en["attempt_id"]==aid and en["digest"]==buy.enrollment_digest and en["contract_sha"]==buy.candidate_sha
            and refresh["attempt_id"]==aid and refresh["market"]=="US" and refresh["account"]==i.account_id
            and refresh["snapshot_id"]!=refresh["previous_snapshot_id"] and type(refresh["proof_digest"]) is str
            and len(refresh["proof_digest"])==64 and all(ch in "0123456789abcdef" for ch in refresh["proof_digest"])
            and cash["market"]=="US" and cash["account"]==i.account_id and cash["epoch"]==i.trading_epoch_id and cash["currency"]=="USD"
            and cash["snapshot_id"]==refresh["snapshot_id"] and cash["uncertain"] is False
            and poll["market"]=="US" and poll["account"]==i.account_id,"exact one original BUY enrollment/cash refresh/current cash")
    journal=only(g.dispatch_journal);bo=only(rt._buy.outcomes)
    require(a["action_key"]==ctx.identity.action_key and t["attempt_id"]==br["attempt_id"]==ack["attempt_id"]==
        journal["attempt_id"]==bo["attempt_id"]==aid and t["action_key"]==br["action_key"]==journal["action_key"]==bo["action_key"]==a["action_key"],
        "exact original selected BUY physical linkage")
    for tab in (reg.targets,rt._cash_gate.sell_cash_refreshes,g.reservations,rt._sell.outcomes,g.cancel_proofs,g.local_no_send,g.tqqq_cancel_proofs,g.tqqq_exit_proofs,
                g.us_runner_proofs,g.us_runner_quote_refresh,g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs,g.us_standard_tp1_third_proofs):
        require(not full(tab,0),"no other selected economic or stage root")
    rs=full(g.receipts,32);ev=full(settlement_evidence,32);apps=full(applications,1)
    require(rs and len(rs)==len(ev) and len(apps)==1 and all(r["attempt_id"]==aid and r["state"]=="APPLIED" for r in rs),"complete original BUY receipts only")
    evrow=one(c,g,rt._inbox.events,dict(identity=bo["identity"]))
    require(evrow is not None and evrow["state"]=="DONE","exact original BUY event")
    link=LinkedAttempt(a,t,br,None,ack,journal,bo,None)
    root=SingleBuyAuditScope(identity,symbol)
    prior=PriorTerminalRoot(ctx.identity,aid,ctx.client_key,"BUY",buy.verified_applied_qty,buy.verified_applied_notional,
        buy.receipt_digest,buy.enrollment_digest)
    inventory=BoundedLinkedInventory("STR05_SINGLE_BUY_LOCAL_AUDIT_ONLY",(link,),(dict(evrow),),tuple(rs),(),tuple(apps),tuple(ev),())
    _receipt_economics(inventory,root,(prior,),())
    return tuple((t.name,tuple(full(t,256 if t is rt._inbox.events else 32))) for t in
         (g.actions,g.attempts,rt._cash_gate.reserved,g.ack_bindings,g.dispatch_journal,rt._buy.outcomes,
          g.receipts,applications,settlement_evidence,rt._cash_gate.cash_refreshes,rt._cash_gate.cash,rt._cash_gate.sell_cash_refreshes,g.balance_poll_state,reg.native_enrollment,reg.targets,rt._inbox.events))

def read_selected_decision(c,*,rt,reg,claim,holdings,position,evidence,risk,runner,gate,owner,
                           peak,current,db_path,local_witness,local_seal,snapshot,term,basis):
    fail=lambda why:STR05DecisionAudit(why)
    try:
        g=rt._gateway;sc=rt._scope;item=claim.item;event=item.event;symbol=event.symbol;now=rt._gate.clock()
        require(type(reg) is TypedNativeTargetRegistry and reg.runtime is rt and reg.g is g
            and type(holdings) is HoldingProof and holdings.account_proven is True and holdings.scope==sc
            and claim.scope==sc==event.scope and claim.lane is Lane.PB1_PROTECTION
            and claim.identity==event_identity(item) and claim.term==term and event.clock_source is ClockSource.NATIVE_EXCHANGE
            and event.source_id=="US_WS_COLLECTOR" and item.quote is not None and item.quote.bid is not None and item.quote.ask is not None
            and 0<item.quote.bid<=item.quote.ask and not any(x[0] in (symbol,"*") for x in holdings.blocked),
            "exact current native quote claim/owner context")
        ident=identity_for(sc,reg.buy_identity.lifecycle_id)
        initial=locked_scope(c,rt,ident,symbol,term,snapshot)
        _,inv,_=initial;debt=_stage_debt(c,rt,ident,symbol,inv)
        if debt.status!="STR05_NO_PRIOR_SELL_DEBT":return fail(debt.status)
        matched=[h for h in holdings.proven if h.symbol==symbol]
        require(len(matched)==1 and matched[0].owner=="US_STANDARD" and matched[0].cycle_id==ident.lifecycle_id
            and (matched[0].quantity,matched[0].orderable)==(inv["holding"],inv["orderable"]),"fresh holding identity and quantities")
        live=rt._native_quote_fence.read_bound_observation(gate,owner,symbol,now=now,max_source_age=AGE,max_observed_age=AGE,
            require_two_sided=True,require_exchange_clock=True)
        require(live==item.quote and rt._native_quote_fence.current(event),"genuine current selected native fixture source")
        buy=read_typed_enrollment(c,runtime=rt,enrollment_table=reg.native_enrollment,identity=reg.buy_identity,
             symbol=symbol,receipt_digest=reg.original_receipt_digest,verify_historical_adapter=reg.verify_historical_buy)
        require(buy.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and not buy.order_authorized
            and buy.verified_applied_qty==inv["holding"] and buy.verified_applied_notional>0
            and buy.price_basis=="ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE","exact single original terminal BUY gross economics")
        require(type(local_witness) is SelectedTerminalBuyLocalWitness and type(local_seal) is TerminalBuyLocalSeal
                and getattr(rt,"_str05_selected_local_buy_witness",None) is local_witness,"exact retained selected local observation capability")
        terminal_observed_at=local_witness.verify(c,rt,reg,local_seal,buy,term=term)
        closed=_closed_single_buy(c,rt,reg,ident,symbol,buy)
        binding=json.loads(buy.binding_json);p=binding["candidate_payload"];base=binding["base_payload"]
        revscope=ReviewScope(**p["scope"]);review=ReviewContract(json.dumps(p,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),binding["candidate_sha"])
        require(verify_review(review,base_contract=base,scope=revscope) is not None and p["giveback_enabled"] is True
             and revscope.account==ident.account_id and revscope.epoch==ident.trading_epoch_id and revscope.symbol==symbol
             and revscope.cycle==ident.lifecycle_id and binding["lifecycle_provenance"]=="EXPLICIT_NEW_FIXTURE_V4"
             and binding["candidate_lifecycle_id"]==revscope.lifecycle,"exact prospective signed candidate policy, no retrofit")
        # Narrow positive selected new BUY only. Every physical original row
        # must link to that exact BUY and no prior SELL or orphan source.
        phys=dict(market="US",account=ident.account_id,symbol=symbol);buy_a=buy.context.attempt_id
        for tab in (rt._cash_gate.reserved,g.ack_bindings,g.receipts):
            require(not c.execute(sa.select(tab.c.attempt_id).where(g._where(tab,phys),tab.c.attempt_id!=buy_a).limit(1)).first(),
                "no other physical order/receipt root")
        require(not c.execute(sa.select(g.reservations.c.attempt_id).where(g._where(g.reservations,phys)).limit(1)).first(),
            "no physical SELL history")
        require(one(c,g,reg.targets,key_for(sc,symbol,ident.lifecycle_id)) is None,"no prior frozen TP1 target")
        ev=one(c,g,rt._inbox.events,dict(identity=claim.identity))
        require(ev is not None and (ev["payload"],ev["digest"])==encode(item)
            and ev["state"]=="CLAIMED" and ev["token"]==claim.token and ev["term"]==term,"exact original current event claim")
        # Actual original bar store read-only; source captures were persisted
        # separately via actual original KIS read/normalizer path.
        win=rt._gate.window
        first,second,peak_at=series(peak,current,sc,symbol=symbol,session_open=win.start,session_close=win.market_close,
                   terminal_observed_at=terminal_observed_at,now=now)
        bars,rows=verify_capture(current,sc,symbol=symbol,session_open=win.start,session_close=win.market_close,
                  terminal_observed_at=terminal_observed_at,now=now,minimum=2)
        def store_current():
            with closing(sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro",uri=True)) as store:
                store.execute("PRAGMA query_only=ON")
                return load_bars(store,trade_date=sc.trading_date.isoformat(),symbol=symbol,owner="US_STANDARD",limit=120)==rows
        require(store_current(),"actual original held minute store readback; conflict/gap deny")
        cost=buy.verified_applied_notional;qty=buy.verified_applied_qty;entry=cost/qty
        applied=AppliedBuyFixture(qty,cost,buy.receipt_digest,ident.account_id,symbol,ident.lifecycle_id,basis,buy.price_basis)
        require(applied.verified(revscope)==entry,"actual original gross fill cost")
        require(_original_clear(item,holdings,position,evidence,risk,runner,now,AGE,entry,revscope,
                     binding["candidate_portfolio_epoch_id"],base),"original hard/soft/Runner priority")
        # No prior sell in this selected fresh candidate, therefore original
        # half budget with frozen 40% Runner floor is fully unused.
        shared=resolve_profit_capture_stage_quantity(holding_qty=qty,sell_fraction=.50,
                runner_min_remain_pct=float(base["management"]["profit_capture"]["runner_min_remain_pct"]))
        mark=item.quote.bid;event_digest=encode(item)[1];pe=first.close*qty-cost
        # Actual original signed profit-capture overlay, same verified cost
        # and native decision price; existing TP is never shadowed by STR05.
        original_position=dict(position,current_price=float(mark),broker_avg_price=float(entry),
            broker_avg_price_source="kis_pchs_avg_pric",broker_avg_price_currency="USD",broker_avg_price_asof=now.isoformat(),
            balance_source="kis_balance_authoritative",authoritative_positions=True,
            resolved_quote_asof=event.source_at.isoformat(),resolved_quote_source="KIS_WEBSOCKET_COLLECTOR")
        old_tp=build_profit_capture_intents([original_position],{"profit_capture_enabled":True},now=now,
            profit_capture_state={symbol:{}},defer_pending_until_claim=True,decision_clock=lambda:now)
        if old_tp:return fail("STR05_ORIGINAL_TP_PRIORITY")
        tp=first_tp_review(review=review,base_contract=base,observation=FirstObservation(revscope,review.digest,
              claim.identity,event_digest,now,event.source_at,event.observed_at,mark,entry,qty,inv["orderable"],basis,
              None,None,AGE,"NOT_TRIGGERED","CLEAR",True,True,True))
        gb=giveback_review(review=review,base_contract=base,observation=GivebackObservation(revscope,review.digest,now,
             second.event.source_at,second.close,mark,event.source_at,event.observed_at,peak_at,pe,cost,cost,Decimal(0),
             qty,inv["orderable"],shared,True,True,True,True,"NOT_TRIGGERED","CLEAR",basis,claim.identity,event_digest,current.digest,peak.digest))
        selected=choose_review(original_exit_active=False,original_exit_state="CLEAR",tp1=tp,giveback=gb)
        # Final independent original current source/semantic debt and event.
        require(locked_scope(c,rt,ident,symbol,term,snapshot)==initial and _stage_debt(c,rt,ident,symbol,inv)==debt
            and dict(one(c,g,rt._inbox.events,dict(identity=claim.identity)))==dict(ev)
            and _closed_single_buy(c,rt,reg,ident,symbol,buy)==closed
            and local_witness.verify(c,rt,reg,local_seal,buy,term=term)==terminal_observed_at and store_current(),
            "final exact original current writer/claim/no debt/source")
        final=rt._gate.clock()
        require(rt._native_quote_fence.read_bound_observation(gate,owner,symbol,now=final,max_source_age=AGE,max_observed_age=AGE,
            require_two_sided=True,require_exchange_clock=True)==item.quote and final-event.source_at<=AGE
            and final-second.event.source_at<timedelta(minutes=1) and account_balance_current(inv,sc,ident,term,lambda:final),
            "final pure original source freshness")
        if selected.status!="STR05_REVIEW_TARGET":return fail(selected.status)
        require(0<selected.target_qty<=shared and selected.target_qty<qty,"exact isolated shared partial capacity")
        body=dump(dict(kind="US_STR05_TYPED_DECISION_AUDIT_ONLY",scope=revscope.payload(),buy_enrollment=buy.enrollment_digest,
            original_buy_receipt=buy.receipt_digest,terminal_buy_local_observed=terminal_observed_at.isoformat(),
            original_local_observation_seal=local_seal.digest,
            peak_source=peak.digest,current_source=current.digest,candidate_contract=review.digest,legacy_contract=base["sha256"],
            gross_price_basis=buy.price_basis,actual_fixture_buy_fee=json.loads(local_seal.body)["actual_fixture_buy_fee"],advisory=json.loads(selected.evidence_body),order_authorized=False,
            source_authenticated=False,stage_completed=False))
        return STR05DecisionAudit("STR05_TYPED_TARGET_AUDIT_ONLY",selected.target_qty,body,sha256(body.encode()).hexdigest())
    except (IncompleteInventory,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sqlite3.Error,sa.exc.SQLAlchemyError) as exc:
        # Scratch-only controlled reason; never dump SQL parameters or raw source.
        frames=traceback.extract_tb(exc.__traceback__)
        own=[(Path(f.filename).name,f.lineno) for f in frames if Path(f.filename).name.startswith("us_str05")]
        label=str(exc) if (isinstance(exc,IncompleteInventory) or isinstance(exc,ValueError) and str(exc).startswith(("STR05_HELD_MINUTE:","STR05_DEBT:"))) else None
        print("US_STR05_DECISION_DIAGNOSTIC "+json.dumps(dict(error=type(exc).__name__,where=own,controlled_reason=label),sort_keys=True),flush=True)
        return fail("STR05_TYPED_INPUT_UNPROVEN")
