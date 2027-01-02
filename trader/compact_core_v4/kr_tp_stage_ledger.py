"""Bounded exact KR TP1/2/3 and optional runner stage proof from settled orders.

Bounded indexed queries over three TP (or five V3) canonical cycle action keys and exact settlement keys, not full historical
fills. No caller FILLED flag or amount/display inference. Cancelled, partial,
multiple-attempt and legacy missing markers remain unresolved except a single
exact, never-armed local TP attempt proven separately from settled economics. Intended for
the isolated runtime only; actual legacy migration requires separate proof.
"""
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from types import SimpleNamespace
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeSellObservation, canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_events import Scope,Lane
from .durable_decision_inbox import IsolatedDurableDecisionInbox
from .kr_pb1_native_proposal import kr_proof_digest
from .kr_sell_native_amount import verify_native_kr_book_proof
from .settlement_inbox import _digest

STAGES=("TP1","TP2","TP3")
RUNNER_STAGES=("PROFIT_DEFENSE_PARTIAL","RUNNER_FINAL")


def stage_identity(scope,cycle,stage):
    if stage not in STAGES+RUNNER_STAGES:raise ValueError("native TP stage")
    return SemanticActionIdentity("practice",sha256(scope.account.encode()).hexdigest(),"KR",scope.epoch,
        "PB1",cycle,f"SELL:KR_TAKE_PROFIT_{stage}:KR_US_{stage}",scope.trading_date)


@dataclass(frozen=True)
class KRStageLedger:
    status: str
    states: dict
    digest: str | None = None
    next_stage: str | None = None
    eligible_runner_stages: tuple[str,...] = ()


@dataclass(frozen=True)
class KRStageGuard:
    scope: Scope
    symbol: str
    cycle: str
    native_lifecycle: str
    portfolio_epoch: str
    contract_sha: str
    digest: str
    next_stage: str
    outcomes: object
    events: object
    include_runner: bool = False


def _sha(v):
    return isinstance(v,str) and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def _retired_tp_digest(conn,g,row,*,scope,symbol,cycle,native_lifecycle,portfolio_epoch,
                       contract_sha,stage,outcomes,events):
    """Recognize only an exact first locally abandoned never-armed TP row.

    The ledger never turns no-send into FILLED or advances a stage. Any later
    original economic evidence contradicts the exclusion and fences the stage.
    """
    a,r,t,k=g.actions,g.reservations,g.attempts,g.ack_bindings;o,e=outcomes,events
    if stage not in STAGES:return None
    try:
        day=row[a.c.trade_date]
        if type(day) is not date or day>scope.trading_date:return None
        identity=stage_identity(Scope("KR",scope.account,day,scope.epoch),cycle,stage)
        account=identity.account_id;attempt=row[r.c.attempt_id];client=row[r.c.client_key]
        q=row[r.c.requested]
        if (row[a.c.action_key]!=identity.action_key or row[a.c.env]!="practice" or row[a.c.market]!="KR"
                or row[a.c.account_id]!=account or row[a.c.trading_epoch_id]!=scope.epoch
                or row[a.c.strategy_owner]!="PB1" or row[a.c.lifecycle_id]!=cycle
                or row[a.c.action]!=identity.action or row[a.c.action_instance] is not None
                or not isinstance(attempt,str) or not attempt or not isinstance(client,str) or not client
                or type(q) is not int or q<=0 or row[a.c.target_qty]!=q
                or row[r.c.market]!="KR" or row[r.c.account]!=account or row[r.c.symbol]!=symbol
                or row[r.c.action_key]!=identity.action_key or row[r.c.terminal] is not True
                or row[r.c.filled]!=0 or row[r.c.native_economics_mode] is not None
                or row[t.c.action_key]!=identity.action_key or row[t.c.attempt_id]!=attempt
                or row[t.c.client_order_key]!=client or row[t.c.requested_qty]!=q
                or row[t.c.attempt_no]!=1 or row[t.c.attempt_state]!="ABANDONED_PRE_SUBMIT"
                or row[t.c.authoritative] is not True or row[t.c.cumulative_filled_qty] is not None
                or row[k.c.attempt_id] is not None or row[a.c.active_attempt_id]==attempt):
            return None
        proof=conn.execute(sa.select(g.local_no_send).where(g.local_no_send.c.attempt_id==attempt)).mappings().one_or_none()
        if (proof is None or any(proof[key]!=val for key,val in dict(market="KR",account=account,
                symbol=symbol,epoch=scope.epoch,lifecycle=cycle,action_key=identity.action_key,client_key=client,
                trade_date=day,writer_term=row[r.c.writer_term],requested=q,
                reason="KR_PB1_SELL_PRETRADE_DENIED",broker_submit=False,order_http_attempted=False).items())):
            return None
        native=row[o.c.native_kr_proof]
        if (not isinstance(native,dict) or native.get("kind")!="KR_PB1_NATIVE_PROTECTION_V2"
                or native.get("action_key")!=identity.action_key or native.get("cycle")!=cycle
                or native.get("native_lifecycle")!=native_lifecycle or native.get("portfolio_epoch")!=portfolio_epoch
                or native.get("symbol")!=symbol or native.get("stage")!="KR_US_"+stage
                or native.get("reason")!="KR_TAKE_PROFIT_"+stage
                or native.get("contract_sha")!=contract_sha or native.get("qty")!=q
                or not _sha(native.get("stage_ledger_digest")) or native.get("event_id")!=row[o.c.identity]
                or native.get("event_digest")!=row[o.c.digest] or kr_proof_digest(native)!=row[o.c.native_kr_proof_digest]
                or row[o.c.action_key]!=identity.action_key or row[o.c.client_key]!=client or row[o.c.qty]!=q
                or row[e.c.state]!="DONE" or row[e.c.digest]!=row[o.c.digest] or row[e.c.symbol]!=symbol
                or row[e.c.lane_key]!=IsolatedDurableDecisionInbox.key(Scope("KR",scope.account,day,scope.epoch),Lane.PB1_PROTECTION)):
            return None
        from .decision_payload import decode,event_identity
        from .decision_events import EventKind,ClockSource
        item=decode(row[e.c.payload],row[e.c.digest])
        if (event_identity(item)!=row[o.c.identity] or item.event.scope!=Scope("KR",scope.account,day,scope.epoch)
                or item.lane is not Lane.PB1_PROTECTION or item.event.symbol!=symbol
                or item.event.kind is not EventKind.QUOTE or item.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                or item.quote is None):
            return None
        from .local_no_send import pretrade_no_send_conflict
        if pretrade_no_send_conflict(conn,g,identity=identity,attempt_id=attempt,client_key=client):return None
        if conn.execute(sa.select(k.c.attempt_id).where(k.c.market=="KR",k.c.account==account,
                k.c.client_key==client).limit(1)).first():return None
        return native["stage_ledger_digest"]
    except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):
        return None


class _StageReadDenied(ValueError):
    """Exact original row failure classification; not an order authority."""
    def __init__(self,status):
        super().__init__(status);self.status=status


def _collect_stage_rows(conn,g,*,scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,outcomes,events,stages):
    """Original bounded native stage rows and economic join (read only)."""
    blocked=lambda reason:KRStageLedger(reason,{})
    keys={stage_identity(scope,cycle,stage).action_key:stage for stage in stages}
    a,r,t,k,o,e,app,ev,rec=g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,applications,evidence,g.receipts
    # First use exactly three TP or five V3 indexed semantic action keys. A pending
    # prior stage is a blocker without any historical economic read.
    source=(a.outerjoin(r,r.c.action_key==a.c.action_key)
        .outerjoin(t,t.c.attempt_id==r.c.attempt_id).outerjoin(k,k.c.attempt_id==r.c.attempt_id)
        .outerjoin(o,o.c.attempt_id==r.c.attempt_id).outerjoin(e,e.c.identity==o.c.identity))
    first=conn.execute(sa.select(a,r,t,k,o,e).select_from(source)
                       .where(a.c.action_key.in_(tuple(keys))).limit(2*len(stages)+1)).mappings().all()
    # Compute the native canonical settlement key from those exact order
    # identities, then fetch via its primary key. Do not join a growing
    # application table on an unindexed multi-field equality.
    key_by_action={};attempt_ids=[];retired={};retired_rows={};settled=[]
    for row in first:
        try:
            action_key=row[a.c.action_key];day=row[a.c.trade_date]
            if row[t.c.attempt_state]=="ABANDONED_PRE_SUBMIT":
                stage=keys[action_key]
                if stage in retired:return blocked("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS")
                digest=_retired_tp_digest(conn,g,row,scope=scope,symbol=symbol,cycle=cycle,
                    native_lifecycle=native_lifecycle,portfolio_epoch=portfolio_epoch,
                    contract_sha=contract_sha,stage=stage,outcomes=outcomes,events=events)
                if digest is None:return blocked("KR_NATIVE_STAGE_TERMINAL_UNPROVEN")
                retired[stage]=digest
                retired_rows[action_key]=row[r.c.attempt_id]
                continue
            settled.append(row)
            if action_key in key_by_action:return blocked("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS")
            if (row[r.c.terminal] is not True or row[a.c.action_state]!="SATISFIED"
                    or type(day) is not date or not isinstance(row[r.c.client_key],str)
                    or not isinstance(row[r.c.attempt_id],str)):
                return blocked("KR_NATIVE_STAGE_TERMINAL_UNPROVEN")
            # canonical_settlement_key needs identity fields only. This
            # namespace contains no fabricated execution/price evidence.
            key_by_action[action_key]=canonical_settlement_key(SimpleNamespace(env="practice",market="KR",
                account_scope=sha256(scope.account.encode()).hexdigest(),trading_epoch_id=scope.epoch,
                strategy_owner="PB1",position_cycle_id=cycle,client_order_key=row[r.c.client_key],
                side="SELL",broker_trade_date=day,exchange="KRX"))
            attempt_ids.append(row[r.c.attempt_id])
        except (ValueError,TypeError,KeyError,AttributeError):
            return blocked("KR_NATIVE_STAGE_EVIDENCE_UNPROVEN")
    # The stage query starts from reservations. A new exception must not
    # hide an orphan attempt lacking any reservation or an ordinal gap. Check
    # the complete bounded action-attempt set only for affected retired keys.
    if retired_rows:
        expected={key:[(1,attempt)] for key,attempt in retired_rows.items()}
        for row in settled:
            key=row[a.c.action_key]
            if key in expected:
                if row[t.c.attempt_no]!=2 or len(expected[key])!=1:
                    return blocked("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS")
                expected[key].append((2,row[t.c.attempt_id]))
        actual={key:[] for key in retired_rows}
        for key,ordinal,attempt in conn.execute(sa.select(t.c.action_key,t.c.attempt_no,t.c.attempt_id)
                .where(t.c.action_key.in_(tuple(retired_rows))).order_by(t.c.action_key,t.c.attempt_no)
                .limit(2*len(retired_rows)+1)):
            actual[key].append((ordinal,attempt))
        if actual!=expected:return blocked("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS")
    rows=[]
    if settled:
        economic_source=(app.outerjoin(ev,ev.c.evidence_id==app.c.last_evidence_id)
            .outerjoin(rec,sa.and_(rec.c.attempt_id.in_(attempt_ids),rec.c.state=="APPLIED",
                rec.c.body["observation"]["evidence_digest"].as_string()==ev.c.evidence_digest,
                rec.c.body["observation"]["client_order_key"].as_string()==app.c.client_order_key)))
        economic=conn.execute(sa.select(app,ev,rec).select_from(economic_source)
            .where(app.c.settlement_key.in_(tuple(key_by_action.values()))).limit(2*len(stages)+1)).mappings().all()
        by_key={}
        for row in economic:
            key=row[app.c.settlement_key]
            if key in by_key:return blocked("KR_NATIVE_STAGE_RECEIPT_AMBIGUOUS")
            by_key[key]=row
        for row in settled:
            match=by_key.get(key_by_action[row[a.c.action_key]])
            if match is None:return blocked("KR_NATIVE_STAGE_ECONOMICS_UNPROVEN")
            # RowMapping permits column-object keys, preserving names across
            # joins without string aliasing.
            combined={col:row[col] for table in (a,r,t,k,o,e) for col in table.c}
            combined.update({col:match[col] for table in (app,ev,rec) for col in table.c})
            rows.append(combined)
    return rows,retired,keys


def _exact_terminal_stage_identity(row,*,g,scope,symbol,cycle,stage,outcomes,events):
    """Original common exact terminal native action/attempt/ACK identity."""
    a,r,t,k,o,e,app,ev,rec=g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,applications,evidence,g.receipts
    requested=row[r.c.requested];day=row[a.c.trade_date];account=sha256(scope.account.encode()).hexdigest()
    if (row[a.c.env]!="practice" or row[a.c.market]!="KR" or row[a.c.account_id]!=account
            or row[a.c.trading_epoch_id]!=scope.epoch or row[a.c.strategy_owner]!="PB1"
            or row[a.c.lifecycle_id]!=cycle or row[a.c.action]!=stage_identity(scope,cycle,stage).action
            or row[a.c.action_instance] is not None or type(day) is not date or day>scope.trading_date
            or type(requested) is not int or requested<=0
            or row[a.c.target_qty]!=requested or row[a.c.cumulative_filled_qty]!=requested
            or row[a.c.action_state]!="SATISFIED" or row[a.c.active_attempt_id] is not None
            or row[r.c.market]!="KR" or row[r.c.account]!=account or row[r.c.symbol]!=symbol
            or row[r.c.terminal] is not True or row[r.c.filled]!=requested
            or row[r.c.native_economics_mode]!="KR_EXACT_CUMULATIVE_V1"
            or row[t.c.action_key]!=row[a.c.action_key] or row[t.c.requested_qty]!=requested
            or row[t.c.attempt_state]!="FILLED" or row[t.c.authoritative] is not True
            or row[t.c.cumulative_filled_qty]!=requested or row[t.c.client_order_key]!=row[r.c.client_key]
            or row[k.c.account]!=account or row[k.c.market]!="KR" or row[k.c.symbol]!=symbol
            or row[k.c.side]!="SELL" or row[k.c.trade_date]!=day or row[k.c.exchange]!="KRX"
            or row[k.c.client_key]!=row[r.c.client_key] or not _sha(row[k.c.native_receipt_digest])):
        raise _StageReadDenied("KR_NATIVE_STAGE_TERMINAL_UNPROVEN")
    return requested,day,account


def _exact_terminal_stage_legacy_proof(row,*,g,scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,stage,outcomes,events,requested,day):
    """Original V2-only native proposal. No typed or caller override."""
    a,r,t,k,o,e,app,ev,rec=g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,applications,evidence,g.receipts
    native=row[o.c.native_kr_proof]
    if (not isinstance(native,dict) or native.get("kind")!="KR_PB1_NATIVE_PROTECTION_V2"
            or native.get("action_key")!=row[a.c.action_key] or native.get("cycle")!=cycle
            or native.get("native_lifecycle")!=native_lifecycle or native.get("portfolio_epoch")!=portfolio_epoch
            or native.get("symbol")!=symbol or native.get("stage")!="KR_US_"+stage
            or native.get("contract_sha")!=contract_sha or native.get("qty")!=requested
            or not _sha(native.get("stage_ledger_digest"))
            or native.get("event_id")!=row[o.c.identity] or native.get("event_digest")!=row[o.c.digest]
            or kr_proof_digest(native)!=row[o.c.native_kr_proof_digest]
            or row[o.c.action_key]!=row[a.c.action_key] or row[o.c.client_key]!=row[r.c.client_key] or row[o.c.qty]!=requested
            or row[e.c.state]!="DONE" or row[e.c.digest]!=row[o.c.digest] or row[e.c.symbol]!=symbol
            or row[e.c.lane_key]!=IsolatedDurableDecisionInbox.key(Scope("KR",scope.account,day,scope.epoch),Lane.PB1_PROTECTION)):
        raise _StageReadDenied("KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN")
    return native


def _exact_terminal_stage_economics(row,*,g,scope,symbol,cycle,stage,outcomes,events,requested,day,account):
    """Original exact settled native receipt and cumulative economic proof."""
    a,r,t,k,o,e,app,ev,rec=g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,applications,evidence,g.receipts
    body=row[rec.c.body]
    if (not isinstance(body,dict) or row[rec.c.market]!="KR" or row[rec.c.account]!=account
            or row[rec.c.attempt_id]!=row[r.c.attempt_id] or row[rec.c.symbol]!=symbol
            or row[rec.c.state]!="APPLIED" or _digest(body)!=row[rec.c.digest]
            or body.get("symbol")!=symbol or body.get("attempt_id")!=row[r.c.attempt_id]
            or not verify_native_kr_book_proof(row[rec.c.native_kr_book_proof],body=body)):
        raise _StageReadDenied("KR_NATIVE_STAGE_ORIGINAL_RECEIPT_UNPROVEN")
    raw_id=dict(body["identity"]);raw_id["trade_date"]=date.fromisoformat(raw_id["trade_date"])
    same_id=SemanticActionIdentity(**raw_id)
    q=dict(body["observation"]);q["broker_trade_date"]=date.fromisoformat(q["broker_trade_date"])
    q["execution_price"]=Decimal(q["execution_price"]);q["cumulative_notional"]=Decimal(q["cumulative_notional"])
    obs=ExactKRCumulativeSellObservation(**q)
    if (same_id.action_key!=row[a.c.action_key] or same_id.trade_date!=day
            or obs.account_scope!=account or obs.trading_epoch_id!=scope.epoch or obs.strategy_owner!="PB1"
            or obs.position_cycle_id!=cycle or obs.side!="SELL" or obs.currency!="KRW"
            or obs.broker_trade_date!=day or obs.exchange!="KRX" or obs.broker_order_no!=row[k.c.broker_order_no]
            or obs.client_order_key!=row[r.c.client_key] or obs.requested_qty!=requested or obs.cumulative_qty!=requested
            or row[app.c.settlement_key]!=canonical_settlement_key(obs)
            or row[app.c.requested_qty]!=requested or row[app.c.applied_qty]!=requested
            or row[app.c.priced_qty]!=requested or row[app.c.applied_notional]!=obs.cumulative_notional
            or row[app.c.currency]!="KRW" or row[app.c.price_status]!="CONFIRMED" or row[app.c.settlement_status]!="SETTLED"
            or row[ev.c.evidence_id]!=_evidence_id(obs) or row[ev.c.evidence_digest]!=obs.evidence_digest
            or row[ev.c.confirmed_cumulative_qty]!=requested or row[ev.c.broker_order_no]!=obs.broker_order_no
            or row[ev.c.settlement_key]!=row[app.c.settlement_key]
            or row[ev.c.env]!="practice" or row[ev.c.market]!="KR" or row[ev.c.account_scope]!=account
            or row[ev.c.trading_epoch_id]!=scope.epoch or row[ev.c.strategy_owner]!="PB1"
            or row[ev.c.position_cycle_id]!=cycle or row[ev.c.client_order_key]!=obs.client_order_key
            or row[ev.c.broker_trade_date]!=day or row[ev.c.exchange]!="KRX"
            or row[ev.c.side]!="SELL" or row[ev.c.currency]!="KRW"
            or row[ev.c.evidence_type]!="KIS_ORDER_CUMULATIVE_ACTUAL"):
        raise _StageReadDenied("KR_NATIVE_STAGE_ECONOMICS_UNPROVEN")
    return obs


def read_stage_ledger(conn,g,*,scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,outcomes,events,include_runner=False):
    """Return only a contiguous prefix of completely settled, priced stages.

    Called once for decision and again under the existing account writer and
    physical inventory lock before reservation. A newly changed stage or
    contradictory evidence fails the compare, rather than using stale state.
    """
    blocked=lambda reason:KRStageLedger(reason,{})
    if (not isinstance(scope,Scope) or scope.market!="KR" or
            not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal()
            or symbol=="122630" or any(not isinstance(v,str) or not v for v in (cycle,native_lifecycle,portfolio_epoch))
            or not _sha(contract_sha)):
        return blocked("KR_NATIVE_STAGE_SCOPE_UNPROVEN")
    stages=STAGES+RUNNER_STAGES if include_runner else STAGES
    keys={stage_identity(scope,cycle,stage).action_key:stage for stage in stages}
    a,r,t,k,o,e,app,ev,rec=g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,applications,evidence,g.receipts
    collected=_collect_stage_rows(conn,g,scope=scope,symbol=symbol,cycle=cycle,native_lifecycle=native_lifecycle,
        portfolio_epoch=portfolio_epoch,contract_sha=contract_sha,outcomes=outcomes,events=events,stages=stages)
    if isinstance(collected,KRStageLedger):return collected
    rows,retired,keys=collected
    states={};proofs={};prior_digests={}
    for row in rows:
        try:
            stage=keys[row[a.c.action_key]]
            if stage in states:return blocked("KR_NATIVE_STAGE_ATTEMPT_AMBIGUOUS")
            requested,day,account=_exact_terminal_stage_identity(row,g=g,scope=scope,symbol=symbol,cycle=cycle,stage=stage,outcomes=o,events=e)
            native=_exact_terminal_stage_legacy_proof(row,g=g,scope=scope,symbol=symbol,cycle=cycle,native_lifecycle=native_lifecycle,
                portfolio_epoch=portfolio_epoch,contract_sha=contract_sha,stage=stage,outcomes=o,events=e,requested=requested,day=day)
            obs=_exact_terminal_stage_economics(row,g=g,scope=scope,symbol=symbol,cycle=cycle,stage=stage,
                outcomes=o,events=e,requested=requested,day=day,account=account)
            states[stage]=dict(status="FILLED",broker_fill_proven=True,target_qty=requested,filled_qty=requested)
            if stage in RUNNER_STAGES:
                states[stage].update(cumulative_filled_qty=requested,broker_odno=obs.broker_order_no)
            prior_digests[stage]=native["stage_ledger_digest"]
            proofs[stage]=[row[a.c.action_key],row[r.c.attempt_id],row[k.c.native_receipt_digest],
                row[o.c.native_kr_proof_digest],row[rec.c.digest],row[ev.c.evidence_id],requested,str(int(obs.cumulative_notional))]
        except _StageReadDenied as exc:
            return blocked(exc.status)
        except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):
            return blocked("KR_NATIVE_STAGE_EVIDENCE_UNPROVEN")
    prefix=tuple(stage for stage in STAGES if stage in states)
    if prefix!=STAGES[:len(prefix)] or (len(prefix)<len(STAGES) and any(stage in states for stage in RUNNER_STAGES)):
        return blocked("KR_NATIVE_STAGE_SEQUENCE_UNPROVEN")
    ordered=prefix+tuple(stage for stage in RUNNER_STAGES if stage in states)
    data=[scope.market,scope.account,scope.epoch,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha]
    def chain_digest(previous):
        return sha256(json.dumps(data+[previous],sort_keys=True,separators=(",",":")).encode()).hexdigest()
    prior=[]
    for stage in ordered:
        if stage in retired and retired.pop(stage)!=chain_digest(prior):
            return blocked("KR_NATIVE_STAGE_CHAIN_UNPROVEN")
        if prior_digests[stage]!=chain_digest(prior):
            return blocked("KR_NATIVE_STAGE_CHAIN_UNPROVEN")
        prior.append(proofs[stage])
    digest=chain_digest(prior)
    if retired and (len(prefix)==len(STAGES) or retired!={STAGES[len(prefix)]:digest}):
        return blocked("KR_NATIVE_STAGE_CHAIN_UNPROVEN")
    eligible=()
    if include_runner and len(prefix)==len(STAGES) and "RUNNER_FINAL" not in states:
        eligible=tuple(stage for stage in RUNNER_STAGES if stage not in states)
    return KRStageLedger("KR_NATIVE_STAGE_LEDGER_VERIFIED",states,digest,
        STAGES[len(prefix)] if len(prefix)<len(STAGES) else None,eligible)


def validate_stage_guard(conn,g,guard,*,scope,identity,symbol):
    if (not isinstance(guard,KRStageGuard) or guard.scope!=scope or guard.symbol!=symbol
            or guard.cycle!=identity.lifecycle_id or guard.next_stage not in STAGES+RUNNER_STAGES
            or stage_identity(scope,guard.cycle,guard.next_stage)!=identity):
        return False
    actual=read_stage_ledger(conn,g,scope=scope,symbol=symbol,cycle=guard.cycle,native_lifecycle=guard.native_lifecycle,
        portfolio_epoch=guard.portfolio_epoch,contract_sha=guard.contract_sha,outcomes=guard.outcomes,events=guard.events,include_runner=guard.include_runner)
    return (actual.status=="KR_NATIVE_STAGE_LEDGER_VERIFIED" and actual.digest==guard.digest
            and (actual.next_stage==guard.next_stage or guard.next_stage in actual.eligible_runner_stages))
