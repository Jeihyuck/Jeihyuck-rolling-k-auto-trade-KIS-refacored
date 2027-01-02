"""Validation-only bounded orderless continuation inventory, no authority.

Dedicated selected-cycle fixture closed-world inventory. Deliberately rejects
unrelated economic roots in the isolated fixture; never use this broad closed
world as a production multi-symbol history gate. Market adapter owns original
native raw source/authentication and verifies exact same-connection proof.
"""
from copy import deepcopy
from dataclasses import dataclass
from datetime import date,datetime
from decimal import Decimal
from types import SimpleNamespace
from math import isfinite
import json
import sqlalchemy as sa
from sqlalchemy.sql.elements import quoted_name

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import EventKind,ClockSource,Lane
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.original_ack_identity import receipt_ack_matches,receipt_order_identity
from trader.compact_core_v4.settlement_inbox import _digest as original_receipt_digest
from trader.settlement.core import SettlementObservation,ExactKRCumulativeBuyObservation,ExactKRCumulativeSellObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from tp1_common_orderless_continuation import (
    StageTargetRoot,StageAttemptTerminalAudit,StageActionAudit,ContinuationCustodyAudit,ContinuationAudit,
    audit_continuation,audit_us_native_second_cancelled_terminal_fixture,ACTUAL_US_SECOND_KIND,
    generic_cancel_row_is_source_proof,MAX_LEGS,digest,dump,is_sha,qty,text,amount,clock,hash_text)

MAX_PRIOR=8
MAX_RECEIPTS=256
MAX_MARKET_SOURCE_ROWS=256
MAX_MARKET_SOURCE_BODY=524288
MODE="ISOLATED_SELECTED_CYCLE_CLOSED_WORLD_NO_AUTHORITY"
ACTUAL_US_TERMINAL2_MODE="ISOLATED_US_TWO_NATIVE_CANCELED_TERMINAL_PREFIX_NO_AUTHORITY"


class IncompleteInventory(ValueError):
    pass


def need(condition,status):
    if not condition:raise IncompleteInventory(status)


def _primitive(v):
    if v is None:return ["null"]
    if type(v) is bool:return ["bool",v]
    if type(v) is int:return ["int",str(v)]
    if type(v) in (str,quoted_name):return ["str",str(v)]
    if type(v) is float:
        need(isfinite(v),"INVENTORY_VALUE_NONFINITE_FLOAT")
        return ["float_IEEE_exact",v.hex()]
    if type(v) is Decimal:
        need(v.is_finite(),"INVENTORY_VALUE_NONFINITE_DECIMAL")
        return ["Decimal",str(v)]
    if type(v) is datetime:return ["datetime",v.isoformat()]
    if type(v) is date:return ["date",v.isoformat()]
    if type(v) is dict:
        normal={}
        for k,value in v.items():
            # SQLAlchemy Column.name/RowMapping keys are frequently exact
            # quoted_name string subclasses; use their literal label, never
            # generic str() on arbitrary key objects or numeric coercion.
            need(type(k) in (str,quoted_name),"INVENTORY_KEY_UNPROVEN:"+type(k).__name__)
            label=str(k)
            need(label not in normal,"INVENTORY_KEY_COLLISION")
            normal[label]=_primitive(value)
        return ["dict",normal]
    if type(v) in (list,tuple):return [type(v).__name__,[_primitive(x) for x in v]]
    # No repr, float-to-decimal coercion or hidden objects in the canonical
    # DB witness. Finite binary floats above retain their exact IEEE value.
    # Report only type, never raw field/content.
    raise IncompleteInventory("INVENTORY_VALUE_UNPROVEN:"+type(v).__name__)


def _row_digest(row):
    # Exact original market adapter journal JSON digest, not the internal
    # type-tagged full inventory fingerprint. Original dispatch row stores
    # only JSON-compatible fields and its opaque token/epoch/snapshot.
    return digest(row)
def _rows_digest(rows):return digest(sorted((_primitive(r) for r in rows),key=dump))


def _extract(row,table):
    if any(row[c] is None for c in table.primary_key.columns):return None
    return {c.name:deepcopy(row[c]) for c in table.columns}


def _unique(rows,col,status):
    values=[r[col] for r in rows]
    need(len(values)==len(set(values)),status)
    return {r[col]:r for r in rows}


@dataclass(frozen=True)
class PriorTerminalRoot:
    """Independently verified original typed BUY / exact pre-stage fully settled SELL."""
    identity:SemanticActionIdentity
    attempt_id:str
    client_key:str
    side:str
    quantity:int
    notional:Decimal
    terminal_receipt_digest:str
    original_proof_digest:str

    def valid(self,root):
        i=self.identity;ri=root.identity
        return (type(i) is SemanticActionIdentity and i.env==ri.env and i.market==ri.market
            and i.account_id==ri.account_id and i.trading_epoch_id==ri.trading_epoch_id and i.strategy_owner==ri.strategy_owner
            and i.lifecycle_id==ri.lifecycle_id and i.action_instance is None and i.action_key!=ri.action_key
            and type(i.trade_date) is date and i.trade_date<=ri.trade_date and self.side in ("BUY","SELL")
            and (i.action==("ENTRY" if i.market=="US" else "BUY_ENTRY:ENTRY") if self.side=="BUY" else i.action.startswith("SELL:"))
            and text(self.attempt_id) and text(self.client_key) and type(self.quantity) is int and self.quantity>0
            and amount(self.notional) and self.notional>0 and is_sha(self.terminal_receipt_digest) and is_sha(self.original_proof_digest))


@dataclass(frozen=True)
class LinkedAttempt:
    action:dict
    attempt:dict
    cash_reservation:dict|None
    sell_reservation:dict|None
    ack:dict|None
    journal:dict|None
    buy_outcome:dict|None
    sell_outcome:dict|None

    @property
    def attempt_id(self):return self.attempt["attempt_id"]


@dataclass(frozen=True)
class BoundedLinkedInventory:
    """Raw local fixture rows, not native proof or authorization."""
    status:str
    linked:tuple=()
    events:tuple=()
    receipts:tuple=()
    cancel:tuple=()
    applications:tuple=()
    evidence:tuple=()
    typed_proofs:tuple=()
    market_sources:tuple=()
    market_roots:tuple=()
    cash_refreshes:tuple=()
    fingerprint:str|None=None
    order_authorized:bool=False


def read_bounded_linked_inventory(c,*,runtime,identity,symbol,prior,root_anchor,market_proof_table,market_source_tables,market_root_tables,mode,_actual_us_second_table=None):
    """One bounded linked projection + complete dedicated fixture closure.

    No write/commit, no KIS I/O, no order permission. Caller holds original
    writer/custody locks, checked by outer read_locked_continuation.
    Prior objects are source-derived exact roots; never inferred by symbol.
    """
    fail=lambda status:BoundedLinkedInventory(status)
    try:
        g=runtime._gateway;cash=runtime._cash_gate;i=identity
        need(mode==MODE and c.engine is g.engine and c.in_transaction() and type(prior) is tuple
            and 1<=len(prior)<=MAX_PRIOR and all(type(p) is PriorTerminalRoot for p in prior)
            and type(market_proof_table) is sa.Table and {"attempt_id","proof_digest"}<=set(market_proof_table.c.keys())
            and market_proof_table.metadata is g.metadata
            and type(market_source_tables) is tuple and 1<=len(market_source_tables)<=4
            and all(type(tab) is sa.Table and {"kind","body","digest"}<=set(tab.c.keys()) and
                    ("attempt" in tab.c or "attempt_id" in tab.c) for tab in market_source_tables)
            and len({tab.name for tab in market_source_tables})==len(market_source_tables)
            and type(root_anchor) is StageTargetRoot and root_anchor.valid() and root_anchor.identity==i and root_anchor.symbol==symbol
            and type(market_root_tables) is tuple and len(market_root_tables)==2
            and all(type(tab) is sa.Table and {"market","account","owner","cycle","contract_sha","body","digest"}<=set(tab.c.keys()) for tab in market_root_tables)
            and sum("stage" in tab.c for tab in market_root_tables)==1
            and len({tab.name for tab in market_root_tables})==2,"INVENTORY_CONTEXT_UNPROVEN")
        if _actual_us_second_table is not None:
            need(i.market=="US" and i.strategy_owner=="US_STANDARD" and i.action=="SELL:TAKE_PROFIT_TP1"
                and market_proof_table is g.us_standard_tp1_proofs
                and _actual_us_second_table is g.us_standard_tp1_second_proofs
                and type(_actual_us_second_table) is sa.Table and _actual_us_second_table.metadata is g.metadata
                and _actual_us_second_table.name=="cc_v4_iso_us_standard_tp1_second_proof"
                and {"attempt_id","proof_digest","payload","market","account","cycle","stage","ordinal","prior_chain_digest"}<=set(_actual_us_second_table.c.keys()),
                "ACTUAL_US_TWO_TERMINAL_PROOF_TABLES_UNPROVEN")
            third=getattr(g,"us_standard_tp1_third_proofs",None)
            if third is not None:
                need(type(third) is sa.Table and third.metadata is g.metadata and "attempt_id" in third.c
                    and third.name=="cc_v4_iso_us_standard_tp1_third_proof"
                    and not c.execute(sa.select(third.c.attempt_id).limit(1)).first(),"EXISTING_THIRD_PROOF_UNPROVEN")
        keys={i.action_key}|{p.identity.action_key for p in prior}
        prior_ids={p.attempt_id for p in prior}
        need(len(keys)==len(prior)+1 and len(prior_ids)==len(prior),"PRIOR_ROOT_INVENTORY_UNPROVEN")
        a,t,r,br,k,j,bo,so=(g.actions,g.attempts,g.reservations,cash.reserved,g.ack_bindings,
                              g.dispatch_journal,runtime._buy.outcomes,runtime._sell.outcomes)
        tables=(a,t,br,r,k,j,bo,so)
        source=(a.outerjoin(t,t.c.action_key==a.c.action_key)
            .outerjoin(br,br.c.attempt_id==t.c.attempt_id).outerjoin(r,r.c.attempt_id==t.c.attempt_id)
            .outerjoin(k,k.c.attempt_id==t.c.attempt_id).outerjoin(j,j.c.attempt_id==t.c.attempt_id)
            .outerjoin(bo,bo.c.attempt_id==t.c.attempt_id).outerjoin(so,so.c.attempt_id==t.c.attempt_id))
        bound=MAX_LEGS+len(prior)
        rr=c.execute(sa.select(*tables).select_from(source).where(a.c.action_key.in_(keys))
            .order_by(a.c.action_key,t.c.attempt_no).limit(bound+1)).mappings().all()
        need(1<=len(rr)<=bound,"STAGE_ATTEMPT_INVENTORY_UNPROVEN")
        linked=[];by_table={tab:{} for tab in tables}
        for row in rr:
            v=[_extract(row,tab) for tab in tables]
            need(v[0] is not None and v[1] is not None,"UNMATCHED_ACTION_ATTEMPT")
            link=LinkedAttempt(*v);linked.append(link)
            for tab,data in zip(tables,v):
                if data is None:continue
                pk=tuple(data[col.name] for col in tab.primary_key.columns)
                old=by_table[tab].get(pk)
                need(old is None or old==data,"DUPLICATE_LINKED_ROW")
                by_table[tab][pk]=data
        need(len({x.attempt_id for x in linked})==len(linked),"DUPLICATE_LINKED_ATTEMPT")
        ids={x.attempt_id for x in linked};stage_ids=tuple(x.attempt_id for x in linked if x.action["action_key"]==i.action_key)
        need(1<=len(stage_ids)<=MAX_LEGS and ids==prior_ids|set(stage_ids) and not prior_ids&set(stage_ids),
            "STAGE_ATTEMPT_INVENTORY_UNPROVEN")
        # Dedicated isolated fixture may have unrelated holdings but no
        # unrelated economic histories. Bounded global exact comparisons
        # reject even an orphan without physical columns (journal/outcome).
        for tab in tables:
            expected=by_table[tab]
            raw=[dict(x) for x in c.execute(sa.select(tab).limit(len(expected)+1)).mappings().all()]
            inventory={tuple(x[col.name] for col in tab.primary_key.columns):x for x in raw}
            need(len(raw)==len(expected) and inventory==expected,"ORPHAN_OR_MISSING_"+tab.name.upper())
        prior_by_attempt={p.attempt_id:p for p in prior};phys=dict(market=i.market,account=i.account_id,symbol=symbol)
        action_map={i.action_key:i}|{p.identity.action_key:p.identity for p in prior}
        event_ids=[];clients={};event_expected=[];native_ack_keys=set()
        for link in linked:
            act,trow=link.action,link.attempt;aid=link.attempt_id;ident=action_map[act["action_key"]]
            side=prior_by_attempt[aid].side if aid in prior_by_attempt else "SELL"
            res=link.cash_reservation if side=="BUY" else link.sell_reservation
            out=link.buy_outcome if side=="BUY" else link.sell_outcome
            need(act["env"]==ident.env and act["market"]==ident.market and act["account_id"]==ident.account_id
                and act["trading_epoch_id"]==ident.trading_epoch_id and act["strategy_owner"]==ident.strategy_owner
                and act["lifecycle_id"]==ident.lifecycle_id and act["action"]==ident.action and act["action_instance"]==ident.action_instance
                and trow["action_key"]==act["action_key"] and text(trow["client_order_key"])
                and res is not None and out is not None and link.ack is not None and link.journal is not None
                and (link.sell_reservation is None and link.sell_outcome is None if side=="BUY" else
                     link.cash_reservation is None and link.buy_outcome is None),"LINKED_ATTEMPT_SCOPE_UNPROVEN")
            client=trow["client_order_key"];ack=link.ack;journal=link.journal
            need(client not in clients and all(res[v]==ack[v]==z for v,z in phys.items())
                and res["attempt_id"]==out["attempt_id"]==ack["attempt_id"]==journal["attempt_id"]==aid
                and out["action_key"]==res["action_key"]==journal["action_key"]==ident.action_key
                and res["client_key"]==out["client_key"]==ack["client_key"]==client and ack["side"]==side
                and out["qty"]==trow["requested_qty"]==(res["qty"] if side=="BUY" else res["requested"])
                and journal["writer_term"]==res["writer_term"] and is_sha(journal["token_digest"])
                and journal["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                and text(ack["exchange"]) and text(ack["broker_order_no"]) and type(ack["trade_date"]) is date,
                "LINKED_ATTEMPT_SCOPE_UNPROVEN")
            nk=(ident.market,ident.account_id,ack["trade_date"],ack["exchange"],receipt_order_identity(ident.market,ident.strategy_owner,ack["broker_order_no"]))
            need(nk not in native_ack_keys,"DUPLICATE_ORIGINAL_ACK_ORDER_IDENTITY");native_ack_keys.add(nk)
            clients[client]=aid;event_ids.append(out["identity"])
            event_expected.append((out,ident,ack,side))
        need(len(event_ids)==len(set(event_ids)),"DUPLICATE_OUTCOME_EVENT")
        # The immutable first TP1 classifier event may be distinct from the
        # subsequently submitted SELL event. Keep exact original first event
        # in each authoritative outer inventory fingerprint, including the
        # last no-callback comparison after independent current source read.
        event_keys=set(event_ids)|{root_anchor.first_event_id}
        events=[dict(x) for x in c.execute(sa.select(runtime._inbox.events).where(runtime._inbox.events.c.identity.in_(event_keys))
                .limit(len(event_keys)+1)).mappings().all()]
        by_event=_unique(events,"identity","DUPLICATE_OUTCOME_EVENT")
        need(set(by_event)==event_keys,"ORIGINAL_EVENT_UNPROVEN")
        first=by_event[root_anchor.first_event_id];target=json.loads(root_anchor.target_body)
        item=decode(first["payload"],first["digest"]);scope=item.event.scope;field=target["price_field"]
        need(first["state"] in ("CLAIMED","NO_ORDER","DONE") and first["symbol"]==symbol
            and first["digest"]==root_anchor.first_event_digest and event_identity(item)==root_anchor.first_event_id
            and encode(item)[1]==root_anchor.first_event_digest and scope.market==i.market and hash_text(scope.account)==i.account_id
            and scope.epoch==i.trading_epoch_id and scope.trading_date==i.trade_date and item.event.symbol==symbol
            and item.lane is Lane.PB1_PROTECTION and item.event.kind is EventKind.QUOTE
            and item.event.clock_source is ClockSource.NATIVE_EXCHANGE and item.quote is not None and field in ("bid","last")
            and getattr(item.quote,field)==Decimal(target["decision_price"])
            and item.event.source_at.isoformat()==target["source_at"]
            and item.event.observed_at==root_anchor.first_event_observed_at,"ORIGINAL_FIRST_TARGET_EVENT_UNPROVEN")
        for out,ident,ack,side in event_expected:
            ev=by_event[out["identity"]];item=decode(ev["payload"],ev["digest"]);scope=item.event.scope
            need(ev["state"]=="DONE" and ev["symbol"]==symbol and ev["digest"]==out["digest"]
                and event_identity(item)==out["identity"] and encode(item)[1]==out["digest"]
                and scope.market==ident.market and hash_text(scope.account)==ident.account_id and scope.epoch==ident.trading_epoch_id
                and scope.trading_date==ack["trade_date"] and item.event.symbol==symbol
                and (item.lane is Lane.ENTRY and item.event.kind is EventKind.MINUTE_COMPLETED if side=="BUY" else
                     item.lane is Lane.PB1_PROTECTION and item.event.kind is EventKind.QUOTE and item.event.clock_source is ClockSource.NATIVE_EXCHANGE),
                "ORIGINAL_EVENT_UNPROVEN")
        if _actual_us_second_table is None:
            proof_rows=[dict(x) for x in c.execute(sa.select(market_proof_table).limit(len(stage_ids)+1)).mappings().all()]
        else:
            stage_links=tuple(x for x in linked if x.attempt_id in stage_ids)
            need(len(stage_links)==2 and tuple(x.attempt["attempt_no"] for x in stage_links)==(1,2)
                and tuple(x.attempt_id for x in stage_links)==stage_ids,"ACTUAL_US_TWO_TERMINAL_ATTEMPTS_UNPROVEN")
            first_rows=[dict(x) for x in c.execute(sa.select(market_proof_table).limit(2)).mappings().all()]
            second_rows=[dict(x) for x in c.execute(sa.select(_actual_us_second_table).limit(2)).mappings().all()]
            need(len(first_rows)==len(second_rows)==1 and first_rows[0]["attempt_id"]==stage_ids[0]
                and second_rows[0]["attempt_id"]==stage_ids[1] and second_rows[0]["ordinal"]==2
                and is_sha(second_rows[0]["prior_chain_digest"])
                and all(p["market"]=="US" and p["account"]==i.account_id and p["cycle"]==i.lifecycle_id
                    and p["stage"]=="TP1" and type(p["payload"]) is str and hash_text(p["payload"])==p["proof_digest"]
                    for p in first_rows+second_rows),"ACTUAL_US_TWO_TERMINAL_PROOF_INVENTORY_UNPROVEN")
            proof_rows=first_rows+second_rows
        proof_by=_unique(proof_rows,"attempt_id","TYPED_STAGE_PROOF_INVENTORY_UNPROVEN")
        need(set(proof_by)==set(stage_ids) and all(is_sha(p["proof_digest"]) for p in proof_rows),"TYPED_STAGE_PROOF_INVENTORY_UNPROVEN")
        rec=[dict(x) for x in c.execute(sa.select(g.receipts).limit(MAX_RECEIPTS+1)).mappings().all()]
        need(len(rec)<=MAX_RECEIPTS and all(x["attempt_id"] in ids and all(x[q]==z for q,z in phys.items())
             and x["state"]=="APPLIED" for x in rec),"ORPHAN_OR_UNRESOLVED_RECEIPT")
        cancelled_ids={link.attempt_id for link in linked if link.attempt["attempt_state"] in ("CANCELLED_ZERO_FILL","CANCELLED_PARTIAL_FILL")}
        cancel=[dict(x) for x in c.execute(sa.select(g.cancel_proofs).limit(len(cancelled_ids)+1)).mappings().all()]
        need(set(_unique(cancel,"attempt_id","CANCEL_INVENTORY_UNPROVEN"))==cancelled_ids
             and not c.execute(sa.select(g.local_no_send.c.attempt_id).limit(1)).first(),"ORPHAN_OR_MISSING_CANCEL_OR_NO_SEND")
        for specialized in (g.tqqq_cancel_proofs,g.tqqq_exit_proofs,g.us_runner_proofs,g.us_runner_quote_refresh):
            need(not c.execute(sa.select(specialized.c.attempt_id).limit(1)).first(),"UNMATCHED_SPECIALIZED_PROOF")
        for row in cancel:
            nk=(i.market,i.account_id,row["trade_date"],row["exchange"],receipt_order_identity(i.market,i.strategy_owner,row["cancel_order_no"]))
            need(row["market"]==i.market and row["account"]==i.account_id and nk not in native_ack_keys,"DUPLICATE_OR_UNSCOPED_CANCEL_ORDER_IDENTITY")
            native_ack_keys.add(nk)
        apps=[dict(x) for x in c.execute(sa.select(applications).limit(len(ids)+1)).mappings().all()]
        evid=[dict(x) for x in c.execute(sa.select(evidence).limit(MAX_RECEIPTS+1)).mappings().all()]
        need(len(apps)<=len(ids) and len(evid)<=MAX_RECEIPTS
             and all(x["client_order_key"] in clients for x in apps+evid),"ORPHAN_OR_UNMATCHED_ECONOMICS")
        market_sources=[]
        for tab in market_source_tables:
            rows=[dict(x) for x in c.execute(sa.select(tab).limit(MAX_MARKET_SOURCE_ROWS+1)).mappings().all()]
            attempt_field="attempt_id" if "attempt_id" in tab.c else "attempt"
            need(1<=len(rows)<=MAX_MARKET_SOURCE_ROWS and all(row[attempt_field] in set(stage_ids) and text(row["kind"])
                and type(row["body"]) is str and 0<len(row["body"])<=MAX_MARKET_SOURCE_BODY
                and len(row["body"].encode("utf-8"))<=MAX_MARKET_SOURCE_BODY
                and is_sha(row["digest"]) and hash_text(row["body"])==row["digest"] for row in rows),
                "RETAINED_MARKET_SOURCE_INVENTORY_UNPROVEN")
            market_sources.append((tab.name,tuple(rows)))
        root_rows=[];buy_ids={p.attempt_id for p in prior if p.side=="BUY"}
        need(len(buy_ids)==1,"PRIOR_BUY_ROOT_UNPROVEN")
        for tab in market_root_tables:
            rows=[dict(x) for x in c.execute(sa.select(tab).limit(2)).mappings().all()]
            need(len(rows)==1,"RETAINED_MARKET_ROOT_INVENTORY_UNPROVEN");row=rows[0]
            need(row["market"]==i.market and row["account"]==i.account_id and row["owner"]==i.strategy_owner and row["cycle"]==i.lifecycle_id
                and row["contract_sha"]==root_anchor.candidate_sha and type(row["body"]) is str and 0<len(row["body"])<=MAX_MARKET_SOURCE_BODY
                and len(row["body"].encode("utf-8"))<=MAX_MARKET_SOURCE_BODY and is_sha(row["digest"]) and hash_text(row["body"])==row["digest"]
                and (row["stage"]=="TP1" and row["digest"]==root_anchor.target_digest and row["body"]==root_anchor.target_body
                     if "stage" in tab.c else row["attempt_id"] in buy_ids and row["digest"]==root_anchor.original_buy_enrollment),
                 "RETAINED_MARKET_ROOT_INVENTORY_UNPROVEN")
            root_rows.append((tab.name,tuple(rows)))
        refresh=[dict(x) for x in c.execute(sa.select(cash.cash_refreshes).limit(len(buy_ids)+1)).mappings().all()]
        need(set(_unique(refresh,"attempt_id","ORIGINAL_CASH_REFRESH_INVENTORY_UNPROVEN"))==buy_ids
            and all(row["market"]==i.market and row["account"]==i.account_id and text(row["snapshot_id"])
                and text(row["previous_snapshot_id"]) and row["snapshot_id"]!=row["previous_snapshot_id"]
                and text(row["proof_digest"]) for row in refresh),"ORIGINAL_CASH_REFRESH_INVENTORY_UNPROVEN")
        fingerprint_body=dict(linked={tab.name:_rows_digest(list(by_table[tab].values())) for tab in tables},
            events=_rows_digest(events),receipts=_rows_digest(rec),cancel=_rows_digest(cancel),
            applications=_rows_digest(apps),evidence=_rows_digest(evid),typed_proofs=_rows_digest(proof_rows),
            market_sources={name:_rows_digest(rows) for name,rows in market_sources},
            market_roots={name:_rows_digest(rows) for name,rows in root_rows},cash_refreshes=_rows_digest(refresh))
        if _actual_us_second_table is not None:
            fingerprint_body["typed_actual_us_terminal2"]={market_proof_table.name:_rows_digest(first_rows),
                _actual_us_second_table.name:_rows_digest(second_rows)}
        fingerprint=digest(fingerprint_body)
        return BoundedLinkedInventory("BOUNDED_LINKED_INVENTORY_AUDIT_ONLY",tuple(linked),tuple(events),tuple(rec),tuple(cancel),
            tuple(apps),tuple(evid),tuple(proof_rows),tuple(market_sources),tuple(root_rows),tuple(refresh),fingerprint)
    except IncompleteInventory as exc:return fail(str(exc))
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
        return fail("LINKED_INVENTORY_SOURCE_UNPROVEN")


def _stage_action(inventory,root):
    rows=[x for x in inventory.linked if x.action["action_key"]==root.identity.action_key]
    need(rows and all(x.action==rows[0].action for x in rows),"STAGE_ACTION_UNPROVEN")
    a=rows[0].action
    return StageActionAudit(a["action_key"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
            a["filled_qty_before_attempt"],a["active_attempt_id"],a["action_state"],a["trade_date"])


def _receipt_economics(inventory,root,prior,legs):
    """Complete receipt↔evidence↔canonical application inventory; no authority.

    Per-market native raw source is independently checked by callbacks. This
    validates exact local cumulative economics, no inferred raw source.
    """
    i=root.identity;symbol=root.symbol
    by_attempt={x.attempt_id:x for x in inventory.linked}
    prior_by={p.attempt_id:p for p in prior};leg_by={l.attempt_id:l for l in legs}
    app_by=_unique(inventory.applications,"settlement_key","DUPLICATE_ECONOMIC_APPLICATION")
    ev_by=_unique(inventory.evidence,"evidence_id","DUPLICATE_ECONOMIC_EVIDENCE")
    cancel_by=_unique(inventory.cancel,"attempt_id","DUPLICATE_CANCEL")
    proof_by=_unique(inventory.typed_proofs,"attempt_id","DUPLICATE_STAGE_PROOF")
    receipts_by={}
    for rr in inventory.receipts:receipts_by.setdefault(rr["attempt_id"],[]).append(rr)
    used_apps=set();used_evidence=set();event_by=_unique(inventory.events,"identity","DUPLICATE_ORIGINAL_EVENT")
    for aid,link in by_attempt.items():
        is_prior=aid in prior_by;p=prior_by.get(aid);leg=leg_by.get(aid);t=link.attempt
        ident=p.identity if is_prior else SemanticActionIdentity(i.env,i.account_id,i.market,i.trading_epoch_id,
            i.strategy_owner,i.lifecycle_id,i.action,leg.trade_date)
        side=p.side if is_prior else "SELL"
        a=link.action;res=link.cash_reservation if side=="BUY" else link.sell_reservation
        requested=p.quantity if is_prior else leg.requested_qty
        filled=p.quantity if is_prior else leg.filled_qty
        notional=p.notional if is_prior else leg.cumulative_notional
        terminal_receipt=p.terminal_receipt_digest if is_prior else leg.receipt_digest
        client=p.client_key if is_prior else leg.client_key
        need(t["client_order_key"]==client and t["requested_qty"]==requested and t["cumulative_filled_qty"]==filled
            and t["authoritative"] is True and res["terminal"] is True
            and (res["filled_qty"]==filled if side=="BUY" else res["filled"]==filled)
            and link.ack["trade_date"]==ident.trade_date,
            "TERMINAL_ATTEMPT_ECONOMICS_UNPROVEN")
        if is_prior:
            need(t["attempt_no"]==1 and t["attempt_state"]=="FILLED" and a["active_attempt_id"] is None
                and a["target_qty"]==a["cumulative_filled_qty"]==filled and a["remaining_target_qty"]==0 and a["action_state"]=="SATISFIED",
                "PRIOR_TERMINAL_ROOT_UNPROVEN")
        else:
            ack_digest=link.ack["native_receipt_digest"] if i.market=="KR" else link.ack["proof_digest"]
            need(t["attempt_no"]==leg.ordinal and t["attempt_state"]==leg.state
                and ack_digest==leg.ack_digest and _row_digest(link.journal)==leg.journal_digest
                and link.ack["broker_order_no"]==leg.broker_order_no and link.ack["exchange"]==leg.exchange
                and proof_by[aid]["proof_digest"]==leg.stage_proof_digest
                and link.sell_outcome["identity"]==leg.event_id and link.sell_outcome["digest"]==leg.event_digest
                and decode(event_by[leg.event_id]["payload"],leg.event_digest).event.observed_at==leg.event_observed_at,
                "TYPED_LEG_LINKAGE_UNPROVEN")
            if leg.cancel is not None:
                need(aid in cancel_by and generic_cancel_row_is_source_proof(row=cancel_by[aid],source=leg.cancel),
                    "TERMINAL_CANCEL_SOURCE_UNPROVEN")
            else:need(aid not in cancel_by,"UNEXPECTED_CANCEL_SOURCE")
        if filled==0:
            need(not receipts_by.get(aid),"ZERO_FILL_RECEIPT_CONFLICT")
            matches=[row for row in inventory.applications if row["client_order_key"]==client]
            need(len(matches)<=1 and not any(row["client_order_key"]==client for row in inventory.evidence),"ZERO_FILL_ECONOMICS_CONFLICT")
            if matches:
                row=matches[0];ack=link.ack
                ns=SimpleNamespace(env=ident.env,market=ident.market,account_scope=ident.account_id,
                    trading_epoch_id=ident.trading_epoch_id,strategy_owner=ident.strategy_owner,position_cycle_id=ident.lifecycle_id,
                    client_order_key=client,side=side,broker_trade_date=ident.trade_date,exchange=ack["exchange"])
                fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","side","broker_trade_date","exchange")
                need(row["settlement_key"]==canonical_settlement_key(ns) and all(row[k]==getattr(ns,k) for k in fields)
                    and row["requested_qty"]==requested and row["currency"]==("KRW" if i.market=="KR" else "USD")
                    and row["applied_qty"]==row["priced_qty"]==0 and row["applied_notional"]==0 and row["last_evidence_id"] is None,
                    "ZERO_FILL_ECONOMICS_CONFLICT")
                used_apps.add(row["settlement_key"])
            continue
        cumulative={};terminal=None
        for rr in receipts_by.get(aid,()):
            body=rr["body"];raw=dict(body["identity"]);raw["trade_date"]=date.fromisoformat(raw["trade_date"])
            need(SemanticActionIdentity(**raw)==ident and body["symbol"]==symbol and body["attempt_id"]==aid
                and original_receipt_digest(body)==rr["digest"],"ORIGINAL_RECEIPT_UNPROVEN")
            raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
            raw["execution_price"]=Decimal(raw["execution_price"])
            if i.market=="KR":
                raw["cumulative_notional"]=Decimal(raw["cumulative_notional"])
                obs=(ExactKRCumulativeBuyObservation if side=="BUY" else ExactKRCumulativeSellObservation)(**raw)
            else:obs=SettlementObservation(**raw)
            need(obs.env==ident.env and obs.market==ident.market and obs.account_scope==ident.account_id
                 and obs.trading_epoch_id==ident.trading_epoch_id and obs.strategy_owner==ident.strategy_owner
                 and obs.position_cycle_id==ident.lifecycle_id and obs.client_order_key==client and obs.side==side
                 and obs.currency==("KRW" if i.market=="KR" else "USD") and obs.broker_trade_date==ident.trade_date
                 and obs.requested_qty==requested and 0<obs.cumulative_qty<=filled
                 and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and receipt_ack_matches(link.ack,obs),
                 "ORIGINAL_RECEIPT_SCOPE_UNPROVEN")
            money=obs.cumulative_notional if i.market=="KR" else obs.execution_price*obs.cumulative_qty
            need(amount(money) and 0<money<=notional and obs.cumulative_qty not in cumulative,"CUMULATIVE_ECONOMICS_UNPROVEN")
            cumulative[obs.cumulative_qty]=money
            econ=canonical_settlement_key(obs);eid=_evidence_id(obs);ee=ev_by.get(eid)
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
            need(ee is not None and all(ee[f]==getattr(obs,f) for f in fields)
                 and ee["settlement_key"]==econ and ee["evidence_digest"]==obs.evidence_digest
                 and ee["confirmed_cumulative_qty"]==obs.cumulative_qty and ee["evidence_type"]==obs.evidence_type
                 and ee["execution_price"]==obs.execution_price and ee["execution_qty"]==obs.execution_qty
                 and receipt_order_identity(i.market,i.strategy_owner,ee["broker_order_no"])==receipt_order_identity(i.market,i.strategy_owner,obs.broker_order_no),
                 "EXACT_ECONOMIC_EVIDENCE_UNPROVEN")
            need(eid not in used_evidence,"DUPLICATE_ECONOMIC_EVIDENCE");used_evidence.add(eid)
            if rr["digest"]==terminal_receipt:
                need(obs.cumulative_qty==filled and money==notional,"TERMINAL_RECEIPT_ECONOMICS_UNPROVEN")
                terminal=(obs,eid,econ,fields)
            else:need(obs.cumulative_qty<filled,"CONFLICTING_TERMINAL_RECEIPT")
        amounts=[v for _,v in sorted(cumulative.items())]
        need(terminal is not None and all(x<y for x,y in zip(amounts,amounts[1:])),
             "TERMINAL_RECEIPT_ECONOMICS_UNPROVEN")
        obs,eid,econ,fields=terminal;app=app_by.get(econ)
        need(app is not None and all(app[f]==getattr(obs,f) for f in fields)
            and app["requested_qty"]==requested and app["applied_qty"]==app["priced_qty"]==filled
            and app["applied_notional"]==notional and app["price_status"]=="CONFIRMED"
            and app["settlement_status"]==("SETTLED" if filled==requested else "PARTIALLY_SETTLED")
            and app["last_evidence_id"]==eid and econ not in used_apps,"EXACT_APPLICATION_UNPROVEN")
        used_apps.add(econ)
    need(set(app_by)==used_apps and set(ev_by)==used_evidence,"ORPHAN_OR_UNMATCHED_ECONOMICS")


@dataclass(frozen=True)
class LockedContinuationAudit:
    status:str
    continuation:ContinuationAudit|None=None
    inventory_digest:str|None=None
    order_authorized:bool=False
    stage_completed:bool=False


def read_locked_continuation(c,*,runtime,identity,symbol,writer_term,snapshot_id,market_proof_table,market_source_tables,market_root_tables,
        read_root,read_leg,read_current,verify_market_inventory,mode):
    """Original first/synthetic common read-only fixture path unchanged."""
    return _read_locked_continuation(c,runtime=runtime,identity=identity,symbol=symbol,writer_term=writer_term,snapshot_id=snapshot_id,
        market_proof_table=market_proof_table,market_source_tables=market_source_tables,market_root_tables=market_root_tables,
        read_root=read_root,read_leg=read_leg,read_current=read_current,verify_market_inventory=verify_market_inventory,mode=mode)

def read_locked_actual_us_two_cancelled_prefix(c,*,runtime,identity,symbol,writer_term,snapshot_id,
        first_proof_table,actual_second_proof_table,market_source_tables,market_root_tables,
        read_root,read_leg,read_current,verify_market_inventory,read_actual_second_proof,verify_actual_second_proof,mode):
    """Explicit orderless actual US two-native-cancel prefix diagnostic only.

    Separate exact first & actual second typed proof tables; old common
    default cannot infer an actual continuation kind. Both market native
    legs and actual second proof/source must be independently re-read on
    the same original writer transaction; the final no-callback inventory
    keeps both raw proof rows, original first event, custody and poll.
    Never a third route, stage permission or real source authentication.
    """
    if (mode!=ACTUAL_US_TERMINAL2_MODE or type(first_proof_table) is not sa.Table or type(actual_second_proof_table) is not sa.Table
        or first_proof_table is actual_second_proof_table or not callable(read_actual_second_proof) or not callable(verify_actual_second_proof)):
        return LockedContinuationAudit("ACTUAL_US_TWO_TERMINAL_CONTEXT_UNPROVEN")
    return _read_locked_continuation(c,runtime=runtime,identity=identity,symbol=symbol,writer_term=writer_term,snapshot_id=snapshot_id,
        market_proof_table=first_proof_table,market_source_tables=market_source_tables,market_root_tables=market_root_tables,
        read_root=read_root,read_leg=read_leg,read_current=read_current,verify_market_inventory=verify_market_inventory,
        mode=MODE,_actual_us_second=(actual_second_proof_table,read_actual_second_proof,verify_actual_second_proof))

def _read_locked_continuation(c,*,runtime,identity,symbol,writer_term,snapshot_id,market_proof_table,market_source_tables,market_root_tables,
        read_root,read_leg,read_current,verify_market_inventory,mode,_actual_us_second=None):
    """Exact original fixture writer/custody locks + read-only audit only.

    read_root(c) -> (StageTargetRoot, tuple[PriorTerminalRoot], verified native
    prior proof) is the market's independent typed source read. read_leg(c,
    root, linked, prior_chain) -> StageAttemptTerminalAudit reads exact native
    raw/source/economics. read_current(c,root,inventory) -> custody revalidates
    original complete retained balance and current reflection, no new I/O.
    verify_market_inventory(c,root,prior,inventory,legs) -> True independently
    verifies all market-specific proof/source rows and no orphan source.
    """
    fail=lambda reason:LockedContinuationAudit(reason)
    try:
        g=runtime._gateway;i=identity
        actual_second_table=None
        if _actual_us_second is not None:
            actual_second_table,read_second,verify_second=_actual_us_second
        need(mode==MODE and c.engine is g.engine and c.in_transaction() and type(i) is SemanticActionIdentity
            and type(writer_term) is int and writer_term>0 and text(snapshot_id)
            and all(callable(fn) for fn in (read_root,read_leg,read_current,verify_market_inventory)),
            "LOCKED_CONTEXT_UNPROVEN")
        physical=dict(market=i.market,account=i.account_id,symbol=symbol)
        def locked_source():
            w=g._locked(c,g.writer,{k:v for k,v in physical.items() if k!="symbol"},"term")
            inv=g._locked(c,g.custody,physical,"holding")
            need(w is not None and inv is not None and w["epoch"]==i.trading_epoch_id and w["term"]==writer_term
                and inv["snapshot_id"]==snapshot_id and inv["uncertain"] is False,"CURRENT_WRITER_CUSTODY_UNPROVEN")
            b=g.binding
            bound=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(g._where(b,dict(**physical,epoch=i.trading_epoch_id))).limit(2)).all()
            need(bound==[(i.strategy_owner,i.lifecycle_id)],"CURRENT_OWNERSHIP_UNPROVEN")
            # US current account-source proof also depends on the durable poll
            # owner/token/digest/failure state. It is not part of custody row.
            # This actual prototype supports the US selected fixture only;
            # KR future source-specific poll/authority proof is not inferred.
            need(i.market=="US","CURRENT_MARKET_SOURCE_NOT_SUPPORTED")
            poll=c.execute(sa.select(g.balance_poll_state).where(
                g._where(g.balance_poll_state,dict(market=i.market,account=i.account_id)))).mappings().one_or_none()
            need(poll is not None,"CURRENT_ACCOUNT_SOURCE_POLL_UNPROVEN")
            return dict(w),dict(inv),dict(poll)
        initial_writer,initial_custody,initial_poll=locked_source()
        selected=read_root(c)
        need(type(selected) is tuple and len(selected)==3,"ROOT_SOURCE_UNPROVEN")
        root,prior,proof=selected
        need(type(root) is StageTargetRoot and root.valid() and root.identity==i and root.symbol==symbol
            and type(prior) is tuple and 1<=len(prior)<=MAX_PRIOR and all(type(p) is PriorTerminalRoot and p.valid(root) for p in prior)
            and is_sha(proof),"ROOT_SOURCE_UNPROVEN")
        buys=[p for p in prior if p.side=="BUY"]
        need(len(buys)==1 and buys[0].terminal_receipt_digest==root.original_buy_receipt
            and buys[0].original_proof_digest==root.original_buy_enrollment
            and buys[0].quantity-sum(p.quantity for p in prior if p.side=="SELL")==root.initial_holding,"PRIOR_ROOT_CONSERVATION_UNPROVEN")
        def inventory_read():
            return read_bounded_linked_inventory(c,runtime=runtime,identity=i,symbol=symbol,prior=prior,
                root_anchor=root,market_proof_table=market_proof_table,market_source_tables=market_source_tables,
                market_root_tables=market_root_tables,mode=mode,_actual_us_second_table=actual_second_table)
        inventory=inventory_read()
        need(inventory.status=="BOUNDED_LINKED_INVENTORY_AUDIT_ONLY",inventory.status)
        stage=sorted((x for x in inventory.linked if x.action["action_key"]==i.action_key),key=lambda x:x.attempt["attempt_no"])
        prefix=None;legs=[]
        for link in stage:
            leg=read_leg(c,root,deepcopy(link),prefix)
            need(type(leg) is StageAttemptTerminalAudit and leg.attempt_id==link.attempt_id
                and (leg._valid_expected_kind(root,ACTUAL_US_SECOND_KIND) if actual_second_table is not None and link.attempt["attempt_no"]==2
                     else leg.valid(root)),"NATIVE_TERMINAL_LEG_SOURCE_UNPROVEN")
            legs.append(leg);prefix=leg.terminal_chain_digest(root)
        legs=tuple(legs);action=_stage_action(inventory,root)
        second_proof=None
        if actual_second_table is not None:
            need(len(legs)==2,"ACTUAL_US_TWO_TERMINAL_ATTEMPTS_UNPROVEN")
            second_proof=read_second(c,root,legs[0],legs[1],deepcopy(inventory))
            proof_row=next((p for p in inventory.typed_proofs if p["attempt_id"]==legs[1].attempt_id),None)
            need(second_proof is not None and proof_row is not None
                and second_proof.body==proof_row["payload"] and second_proof.digest==proof_row["proof_digest"]
                and proof_row["prior_chain_digest"]==legs[0].terminal_chain_digest(root),
                "ACTUAL_US_SECOND_TERMINAL_PROOF_UNPROVEN")
        _receipt_economics(inventory,root,prior,legs)
        need(verify_market_inventory(c,root,prior,deepcopy(inventory),legs) is True,"NATIVE_SOURCE_INVENTORY_UNPROVEN")
        current=read_current(c,root,deepcopy(inventory))
        need(type(current) is ContinuationCustodyAudit and (current.snapshot_id,current.revision,current.holding,current.orderable,
            current.uncertain)==(initial_custody["snapshot_id"],initial_custody["revision"],initial_custody["holding"],
            initial_custody["orderable"],initial_custody["uncertain"]),"CURRENT_SOURCE_CUSTODY_UNPROVEN")
        def verify_root(candidate):return candidate==root and read_root(c)==selected
        def verify_attempt(candidate,leg):
            if candidate!=root:return False
            link=next((x for x in stage if x.attempt_id==leg.attempt_id),None)
            return link is not None and read_leg(c,root,deepcopy(link),leg.previous_terminal_chain_digest)==leg
        def verify_current(candidate,ll,aa,cu):
            if (candidate,ll,aa,cu)!=(root,legs,action,current):return False
            # Fresh action + all linked/source inventory after prior callbacks.
            # No cached equality against stale action variable is sufficient.
            fresh=inventory_read()
            if fresh.status!="BOUNDED_LINKED_INVENTORY_AUDIT_ONLY" or fresh.fingerprint!=inventory.fingerprint:return False
            if _stage_action(fresh,root)!=aa:return False
            fw,fc,fp=locked_source()
            if fw!=initial_writer or fc!=initial_custody or fp!=initial_poll:return False
            _receipt_economics(fresh,root,prior,ll)
            if verify_market_inventory(c,root,prior,deepcopy(fresh),ll) is not True:return False
            actual=read_current(c,root,deepcopy(fresh))
            # Last original action/linked projection compare catches any
            # unexpected in-transaction callback change; proper mutators
            # also honor common writer lock; no real post-read authority.
            last=inventory_read();lw,lc,lp=locked_source()
            # No market callback after these independent final reads; raw
            # source rows and account poll are now in the final comparison.
            return (actual==cu and last.status=="BOUNDED_LINKED_INVENTORY_AUDIT_ONLY" and last.fingerprint==inventory.fingerprint
                and _stage_action(last,root)==aa and lw==initial_writer and lc==initial_custody and lp==initial_poll)
        if actual_second_table is None:
            result=audit_continuation(root=root,legs=legs,action=action,custody=current,verify_root=verify_root,
                verify_attempt=verify_attempt,verify_current=verify_current)
        else:
            def verify_actual(candidate,first,second,proof):
                return (candidate==root and (first,second)==legs and proof==second_proof
                    and read_second(c,candidate,first,second,deepcopy(inventory))==proof
                    and verify_second(c,candidate,first,second,proof) is True)
            result=audit_us_native_second_cancelled_terminal_fixture(root=root,legs=legs,action=action,custody=current,
                second_proof=second_proof,verify_root=verify_root,verify_attempt=verify_attempt,
                verify_current=verify_current,verify_actual_second_proof=verify_actual)
        return LockedContinuationAudit(result.status,result,inventory.fingerprint)
    except IncompleteInventory as exc:return fail(str(exc))
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
        return fail("LOCKED_CONTINUATION_SOURCE_UNPROVEN")
