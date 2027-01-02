"""Decision-only exact original US STR05 selected fixture gate.

No reserve, dispatch, stage completion, product/default or current broker
authority. Distinct strategy from TP1; original hard/soft/Runner priority
and current source preserved, no retrospective enrollment or hidden retry.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json,sqlite3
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
from trader.compact_core_v4.us_tp1_policy_review import (FirstObservation,GivebackObservation,ReviewScope,ReviewContract,
    verify_review,first_tp_review,giveback_review,choose_review)
from trader.us.market_state_overlay import resolve_profit_capture_stage_quantity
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
class SingleBuyAuditScope:
    identity:SemanticActionIdentity
    symbol:str

def _closed_single_buy(c,rt,reg,identity,symbol,buy):
    """Reuse original common receipt/evidence/application audit for exact
    one BUY root, with no fabricated TP1 target or sell stage."""
    g=rt._gateway;ctx=buy.context;aid=ctx.attempt_id
    def full(tab,limit):
        rows=[dict(r) for r in c.execute(sa.select(tab).limit(limit+1)).mappings().all()]
        require(len(rows)<=limit,"bounded selected BUY inventory")
        return sorted(rows,key=lambda r:dump(_primitive(r)))
    def only(tab):
        rows=full(tab,1);require(len(rows)==1,"exact selected root inventory "+tab.name);return rows[0]
    a=only(g.actions);t=only(g.attempts);br=only(rt._cash_gate.reserved);ack=only(g.ack_bindings)
    journal=only(g.dispatch_journal);bo=only(rt._buy.outcomes)
    require(a["action_key"]==ctx.identity.action_key and t["attempt_id"]==br["attempt_id"]==ack["attempt_id"]==
        journal["attempt_id"]==bo["attempt_id"]==aid and t["action_key"]==br["action_key"]==journal["action_key"]==bo["action_key"]==a["action_key"],
        "exact original selected BUY physical linkage")
    for tab in (g.reservations,rt._sell.outcomes,g.cancel_proofs,g.local_no_send,g.tqqq_cancel_proofs,g.tqqq_exit_proofs,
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
          g.receipts,applications,settlement_evidence,rt._cash_gate.cash_refreshes,reg.native_enrollment,reg.targets,rt._inbox.events))

def read_selected_decision(c,*,rt,reg,claim,holdings,position,evidence,risk,runner,gate,owner,
                           peak,current,db_path,terminal_observed_at,snapshot,term,basis):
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
            and _closed_single_buy(c,rt,reg,ident,symbol,buy)==closed and store_current(),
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
            peak_source=peak.digest,current_source=current.digest,candidate_contract=review.digest,legacy_contract=base["sha256"],
            gross_price_basis=buy.price_basis,advisory=json.loads(selected.evidence_body),order_authorized=False,
            source_authenticated=False,stage_completed=False))
        return STR05DecisionAudit("STR05_TYPED_TARGET_AUDIT_ONLY",selected.target_qty,body,sha256(body.encode()).hexdigest())
    except (IncompleteInventory,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sqlite3.Error,sa.exc.SQLAlchemyError):
        return fail("STR05_TYPED_INPUT_UNPROVEN")
