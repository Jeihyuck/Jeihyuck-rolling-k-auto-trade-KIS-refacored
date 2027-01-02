"""Actual selected TP1 residual vs separate STR05 decision-only diagnostic.
No stage write, order authorization, reserve or send; one known synthetic BUY4
and native first terminal partial-cancel geometry only. Gross PnL basis.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta
from decimal import Decimal as D
from hashlib import sha256
from contextlib import closing
from pathlib import Path
import json,sqlite3
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import encode,decode,event_identity
from trader.compact_core_v4.balance_custody_evidence import account_balance_current
from trader.compact_core_v4.holding_ownership import HoldingProof
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from trader.compact_core_v4.us_tp1_native_target import AppliedBuyFixture,_original_clear
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope,ReviewContract,verify_review,FirstObservation,GivebackObservation,first_tp_review,giveback_review,choose_review
from trader.us.market_state_overlay import resolve_profit_capture_stage_quantity,build_profit_capture_intents
from trader.us.entry_timing.opening_observer import load_bars
from trader.settlement.schema import applications,evidence as settlement_evidence
from tp1_common_locked_continuation import read_locked_continuation,MODE,_primitive
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry,read_typed_enrollment
from us_str05_debt_gate_0102 import identity_for,locked_scope,_stage_debt,one
from us_str05_typed_decision_0102 import SelectedTerminalBuyLocalWitness,TerminalBuyLocalSeal
from us_str05_held_minute_source_0102 import series,verify_capture,require
from us_tp1_native_cancel_fixture import dump,dg

AGE=timedelta(seconds=5)

@dataclass(frozen=True)
class ResidualAudit:
    status:str
    target_qty:int=0
    body:str|None=None
    digest:str|None=None
    order_authorized:bool=False

def read_selected_residual(c,*,rt,reg,historical_rt,local_witness,local_seal,sell,claim,holdings,
    position,evidence,risk,runner,gate,owner,peak,current,db_path,snapshot,term,basis,
    source_table,read_root,read_leg,read_current,verify_market_inventory):
    fail=lambda why:ResidualAudit(why)
    try:
        g=rt._gateway;sc=rt._scope;item=claim.item;event=item.event;symbol=event.symbol
        now=rt._gate.clock();ident=identity_for(sc,reg.buy_identity.lifecycle_id)
        require(type(reg) is TypedNativeTargetRegistry and reg.runtime is rt and reg.g is g
            and historical_rt is not rt and historical_rt._gateway.engine is c.engine is g.engine
            and historical_rt._scope==sc and historical_rt._writer_term==term
            and getattr(historical_rt,"_str05_selected_local_buy_witness",None) is local_witness
            and getattr(rt,"_str05_selected_local_buy_witness",None) is None
            and type(local_witness) is SelectedTerminalBuyLocalWitness and type(local_seal) is TerminalBuyLocalSeal
            and type(holdings) is HoldingProof and holdings.account_proven is True and holdings.scope==sc
            and claim.scope==sc==event.scope and claim.lane is Lane.PB1_PROTECTION
            and claim.identity==event_identity(item) and claim.term==term and event.clock_source is ClockSource.NATIVE_EXCHANGE
            and event.source_id=="US_WS_COLLECTOR" and item.quote is not None and item.quote.bid is not None and item.quote.ask is not None
            and 0<item.quote.bid<=item.quote.ask and not any(x[0] in (symbol,"*") for x in holdings.blocked),
            "exact reopened current native claim, separate retired historical witness")
        # Original advisory lane -> writer -> custody lock order. Never
        # acquire lane after economic writer. Exact durable roster and term
        # must still agree with reopened runtime's current claim.
        lane_key=rt._inbox.key(sc,Lane.PB1_PROTECTION)
        def lane_context(lock=False):
            lane=rt._inbox._lock(c,lane_key) if lock else one(c,g,rt._inbox.lanes,dict(key=lane_key))
            members=c.execute(sa.select(rt._inbox.symbols.c.symbol).where(
                rt._inbox.symbols.c.lane_key==lane_key).limit(129)).scalars().all()
            expected=tuple(sorted(rt._workset.pb1_holdings))
            require(lane is not None and lane["term"]==term and type(lane["symbol_capacity"]) is int and lane["symbol_capacity"]>0
                and lane["capacity"]==lane["symbol_capacity"]*len(expected)
                and tuple(sorted(members))==expected and len(expected)<=128 and symbol in expected and rt._valid_claim(claim),
                "exact original durable current advisory lane/roster")
            return dict(lane),tuple(sorted(members))
        same_lane=lane_context(True)
        initial=locked_scope(c,rt,ident,symbol,term,snapshot);_,inv,_=initial
        require((inv["holding"],inv["orderable"])==(3,3),"exact selected residual current custody")
        def raw_state():
            tables=list(g.metadata.tables.values())+[applications,settlement_evidence,reg.targets,reg.native_enrollment,
               rt._inbox.events,rt._inbox.lanes,rt._inbox.symbols,rt._buy.outcomes,rt._sell.outcomes,source_table,
               rt._cash_gate.cash,rt._cash_gate.reserved,rt._cash_gate.cash_refreshes,rt._cash_gate.sell_cash_refreshes]
            seen={}
            for tab in tables:
                if tab.fullname in seen:
                    require(seen[tab.fullname][0] is tab,"exact fixture table identity")
                    continue
                rows=c.execute(sa.select(tab).limit(513)).mappings().all()
                require(len(rows)<=512,"bounded exact synthetic fixture inventory")
                seen[tab.fullname]=(tab,tuple(sorted(dump(_primitive(dict(row))) for row in rows)))
            return tuple(sorted((name,value[1]) for name,value in seen.items()))
        raw=raw_state()
        matched=[h for h in holdings.proven if h.symbol==symbol]
        require(len(matched)==1 and matched[0].owner=="US_STANDARD" and matched[0].cycle_id==ident.lifecycle_id
            and (matched[0].quantity,matched[0].orderable)==(3,3),"exact current owner holding and orderable")
        require(rt._native_quote_fence.read_bound_observation(gate,owner,symbol,now=now,max_source_age=AGE,max_observed_age=AGE,
            require_two_sided=True,require_exchange_clock=True)==item.quote and rt._native_quote_fence.current(event),
            "exact current genuine native-shaped quote")
        # All prior SELL facts remain actual native retained root, receipt,
        # cancel source and current projection; never take caller arithmetic.
        args=dict(runtime=rt,identity=sell,symbol=symbol,writer_term=term,snapshot_id=snapshot,
            market_proof_table=g.us_standard_tp1_proofs,market_source_tables=(source_table,),
            market_root_tables=(reg.native_enrollment,reg.targets),read_root=read_root,read_leg=read_leg,read_current=read_current,
            verify_market_inventory=verify_market_inventory,mode=MODE)
        prior=read_locked_continuation(c,**args)
        if prior.status!="REMAINDER_AUDIT_ONLY" or prior.order_authorized or prior.stage_completed:
            return fail("STR05_PRIOR_SELL_AUDIT_UNPROVEN")
        audit=prior.continuation
        require((audit.confirmed_stage_fill,audit.remaining_target,audit.diagnostic_qty)==(1,2,2)
            and type(audit.cumulative_notional) is D and audit.cumulative_notional>0,"exact original terminal partial SELL audit")
        root,roots,root_source=read_root(c)
        require(root.identity==sell and root.initial_holding==4 and root.target_qty==3 and root.valid()
            and len(roots)==1 and roots[0].side=="BUY" and roots[0].quantity==4,"exact original first target and BUY root")
        buy=read_typed_enrollment(c,runtime=rt,enrollment_table=reg.native_enrollment,identity=reg.buy_identity,
              symbol=symbol,receipt_digest=reg.original_receipt_digest,verify_historical_adapter=reg.verify_historical_buy)
        require(buy.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and not buy.order_authorized
            and buy.verified_applied_qty==4 and buy.verified_applied_notional==roots[0].notional
            and buy.price_basis=="ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE"
            and buy.receipt_digest==root.original_buy_receipt and buy.enrollment_digest==root.original_buy_enrollment,
            "actual terminal original BUY cost")
        # Original retired runtime reference is retained *solely* for local
        # historical minted seal; current live source is never restored.
        terminal_at=local_witness.verify(c,historical_rt,reg,local_seal,buy,term=term)
        current_event=one(c,g,rt._inbox.events,dict(identity=claim.identity))
        target_event=one(c,g,rt._inbox.events,dict(identity=root.first_event_id))
        require(current_event is not None and (current_event["payload"],current_event["digest"])==encode(item)
            and current_event["state"]=="CLAIMED" and current_event["token"]==claim.token and current_event["term"]==term
            and current_event["lane_key"]==lane_key and current_event["symbol"]==symbol
            and target_event is not None and target_event["state"]=="NO_ORDER" and target_event["token"] is None and target_event["term"] is None
            and target_event["digest"]==root.first_event_digest and target_event["no_order_reason"]=="US_NATIVE_PROTECTION_HOLD"
            and target_event["lane_key"]==lane_key and target_event["symbol"]==symbol,"actual original current claim, original frozen first target event")
        target_item=decode(target_event["payload"],target_event["digest"])
        require(event_identity(target_item)==root.first_event_id and target_item.event.observed_at==root.first_event_observed_at,
            "exact retained first native target event")
        p=json.loads(buy.binding_json);base=p["base_payload"];payload=p["candidate_payload"]
        revscope=ReviewScope(**payload["scope"]);review=ReviewContract(json.dumps(payload,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),p["candidate_sha"])
        require(verify_review(review,base_contract=base,scope=revscope) is not None and payload["giveback_enabled"] is True
             and payload["tp1_mode"]=="SELECTIVE" and p["legacy_sha"]==root.legacy_sha and p["candidate_sha"]==root.candidate_sha
             and (revscope.account,revscope.epoch,revscope.cycle,revscope.symbol)==(ident.account_id,sc.epoch,ident.lifecycle_id,symbol),
             "separate signed selective TP1 and STR05 policy")
        win=rt._gate.window;kwargs=dict(symbol=symbol,session_open=win.start,session_close=win.market_close,
                                         terminal_observed_at=terminal_at)
        first,second,peak_at=series(peak,current,sc,now=now,**kwargs)
        bars,rows=verify_capture(current,sc,now=now,minimum=2,**kwargs)
        def store_current():
            with closing(sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro",uri=True)) as store:
                store.execute("PRAGMA query_only=ON")
                return load_bars(store,trade_date=sc.trading_date.isoformat(),symbol=symbol,owner="US_STANDARD",limit=120)==rows
        require(store_current() and first.event.source_at<peak_at<target_item.event.observed_at<second.event.source_at,
            "actual separate pre-sale completed peak and current complete minute")
        source_rows=c.execute(sa.select(source_table).limit(3)).mappings().all()
        require(len(source_rows)==2 and {r["kind"] for r in source_rows}=={"PARTIAL_BOOK","CANCEL_SOURCE"},"closed native SELL source")
        source_native=next(r for r in source_rows if r["kind"]=="CANCEL_SOURCE")
        cancel=json.loads(source_native["body"]);cancel_at=datetime.fromisoformat(cancel["observed_at"])
        partial_native=next(r for r in source_rows if r["kind"]=="PARTIAL_BOOK")
        partial_at=datetime.fromisoformat(json.loads(partial_native["body"])["observed_at"])
        require(peak_at<target_item.event.observed_at<partial_at<=cancel_at<second.event.source_at and second.low<=audit.cumulative_notional<=second.high
            and D(str(runner["verified_high"]))==max(first.high,second.high),
            "native terminal SELL observed inside following completed minute; high not erased")
        cost=buy.verified_applied_notional;entry=cost/4
        applied=AppliedBuyFixture(4,cost,buy.receipt_digest,ident.account_id,symbol,ident.lifecycle_id,basis,buy.price_basis)
        require(applied.verified(revscope)==entry and D(str(position["entry_price"]))==entry
            and D(str(evidence["verified_entry_price"]))==entry and position["entry_exit_contract"]==base
            and (position["qty"],position["orderable_qty"])==(3,3),"exact initial cost and current position")
        def stage_truth():
            return read_runner_stages(c,g,scope=sc,symbol=symbol,cycle=ident.lifecycle_id,
                native_lifecycle=revscope.lifecycle,portfolio_epoch=p["candidate_portfolio_epoch_id"],
                contract_sha=base["sha256"],outcomes=rt._sell.outcomes,events=rt._inbox.events)
        truth=stage_truth()
        require((truth.partial,truth.final)==(runner["partial_stage_status"],runner["final_stage_status"])==("NOT_TRIGGERED","NOT_TRIGGERED"),
            "actual original independent Runner stage truth")
        realized=audit.cumulative_notional-entry*audit.confirmed_stage_fill
        remaining_cost=entry*inv["holding"];peak_profit=first.close*4-cost
        # Counterfactual raw economic target using the original initial
        # shared half budget minus actual prior SELL1. This calculation is
        # not a policy permission: the unpaid TP1 target is still reserved
        # semantically, so the actual new STR05 candidate must be zero.
        shared=max(0,resolve_profit_capture_stage_quantity(holding_qty=4,sell_fraction=.50,
            runner_min_remain_pct=float(base["management"]["profit_capture"]["runner_min_remain_pct"]))-audit.confirmed_stage_fill)
        mark=item.quote.bid;evd=encode(item)[1]
        gb=GivebackObservation(revscope,review.digest,now,second.event.source_at,second.close,mark,event.source_at,event.observed_at,
            peak_at,peak_profit,cost,remaining_cost,realized,3,3,shared,True,True,True,True,"NOT_TRIGGERED","CLEAR",basis,
            claim.identity,evd,current.digest,peak.digest)
        economic=giveback_review(review=review,base_contract=base,observation=gb)
        blocked=first_tp_review(review=review,base_contract=base,observation=FirstObservation(revscope,review.digest,
              claim.identity,evd,now,event.source_at,event.observed_at,mark,entry,3,3,basis,
              None,None,AGE,"PARTIALLY_SATISFIED","CLEAR",True,True,True))
        debt=_stage_debt(c,rt,ident,symbol,inv)
        require(debt.status=="STR05_UNPAID_SIBLING_TARGET" and debt.target_remaining==2
            and blocked.status=="TP1_STAGE_OR_EXIT_BLOCKED","original unpaid sibling target cannot be discarded")
        original_position=dict(position,current_price=float(mark),broker_avg_price=float(entry),
            broker_avg_price_source="kis_pchs_avg_pric",broker_avg_price_currency="USD",broker_avg_price_asof=now.isoformat(),
            balance_source="kis_balance_authoritative",authoritative_positions=True,
            resolved_quote_asof=event.source_at.isoformat(),resolved_quote_source="KIS_WEBSOCKET_COLLECTOR")
        old_tp=build_profit_capture_intents([original_position],{"profit_capture_enabled":True},now=now,
            profit_capture_state={symbol:{"tp1_done":False,"tp1_pending":False}},defer_pending_until_claim=True,decision_clock=lambda:now)
        priority=not _original_clear(item,holdings,position,evidence,risk,runner,now,AGE,entry,revscope,p["candidate_portfolio_epoch_id"],base)
        selected=choose_review(original_exit_active=priority or bool(old_tp),original_exit_state="CLEAR",tp1=blocked,giveback=economic)
        require(selected.target_qty==0,"no additive quantity, prior residual untouched")
        # Independent final original rows after all mutable callbacks and
        # exact raw first target/receipt/source/account/owner proof comparison.
        require(locked_scope(c,rt,ident,symbol,term,snapshot)==initial and _stage_debt(c,rt,ident,symbol,inv)==debt
            and local_witness.verify(c,historical_rt,reg,local_seal,buy,term=term)==terminal_at and stage_truth()==truth and store_current()
            and lane_context()==same_lane and raw_state()==raw,"final same-writer original raw source and economic closure")
        final=rt._gate.clock()
        require(rt._native_quote_fence.read_bound_observation(gate,owner,symbol,now=final,max_source_age=AGE,max_observed_age=AGE,
            require_two_sided=True,require_exchange_clock=True)==item.quote and rt._native_quote_fence.current(event)
            and rt._valid_claim(claim) and final-event.source_at<=AGE and final-second.event.source_at<timedelta(minutes=1)
            and account_balance_current(inv,sc,ident,term,lambda:final),"final pure original native/account freshness")
        status="STR05_ORIGINAL_EXIT_PRIORITY" if priority or old_tp else debt.status
        body=dump(dict(kind="US_STR05_RESIDUAL_COLLISION_AUDIT_ONLY",candidate_contract=review.digest,legacy_contract=base["sha256"],
            target=root.target_qty,confirmed=audit.confirmed_stage_fill,unpaid=audit.remaining_target,holding=3,orderable=3,
            gross_initial_cost=str(cost),gross_remaining_cost=str(remaining_cost),gross_realized_pnl=str(realized),
            gross_peak_cycle_profit=str(peak_profit),gross_completed_profit=str(realized+3*second.close-remaining_cost),
            gross_fresh_profit=str(realized+3*mark-remaining_cost),actual_fixture_buy_fee=json.loads(local_seal.body)["actual_fixture_buy_fee"],
            sell_fee_verified=False,source_authenticated=False,raw_economic_status=economic.status,raw_economic_qty=economic.target_qty,
            raw_economic_advisory=json.loads(economic.evidence_body) if economic.evidence_body else None,
            existing_tp1_frozen_digest=root.target_digest,prior_inventory_digest=prior.inventory_digest,original_tp_priority=bool(old_tp),
            original_exit_priority=priority,selected_status=selected.status,source_peak=peak.digest,source_current=current.digest,
            stage_completed=False,order_authorized=False,new_str05_qty=0))
        return ResidualAudit(status,0,body,sha256(body.encode()).hexdigest())
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
        return fail("STR05_RESIDUAL_INPUT_UNPROVEN")
