"""Exact isolated US V3 lifecycle stages, including prior trading epochs.

Use the original reservation/ACK/event/economic evidence, not an inferred
position flag or a bare SATISFIED claim. No new order is generated here.
Unsupported retries/legacy trims remain conservative blockers.
"""
from datetime import date,datetime
from decimal import Decimal
from hashlib import sha256
from types import SimpleNamespace
import sqlalchemy as sa
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_events import Scope,Lane
from .decision_payload import decode,event_identity
from .settlement_inbox import _digest
from .us_runner_native_proposal import (STAGES,USRunnerStageSnapshot,runner_identity,digest,_sha)

ACTIONS=tuple("SELL:"+stage for stage in STAGES)
ACTIVE={"OPEN","IN_FLIGHT","UNCERTAIN","PARTIALLY_SATISFIED"}


def is_runner_action(identity):
    return identity.market=="US" and identity.strategy_owner=="US_STANDARD" and identity.action in ACTIONS


def _match_proof(row,g,*,scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,outcomes,events):
    """Return immutable native proof only for exact linked durable attempt."""
    a,r,t,p=g.actions,g.reservations,g.attempts,g.us_runner_proofs
    o,e=outcomes,events;raw=row[p.c.payload]
    if not isinstance(raw,dict) or set(raw)!={"data","digest"}:return None
    d=raw["data"];stage=row[a.c.action].removeprefix("SELL:")
    account=sha256(scope.account.encode()).hexdigest()
    try:
        old=Scope("US",scope.account,row[a.c.trade_date],row[a.c.trading_epoch_id])
        identity=runner_identity(old,cycle,contract_sha,stage)
        qty=row[r.c.requested]
        if (row[a.c.env]!="practice" or row[a.c.market]!="US" or row[a.c.account_id]!=account
                or row[a.c.strategy_owner]!="US_STANDARD" or row[a.c.lifecycle_id]!=cycle
                or row[a.c.action_instance]!=contract_sha or row[a.c.action_key]!=identity.action_key
                or old.trading_date>scope.trading_date or type(qty) is not int or qty<=0
                or row[r.c.action_key]!=identity.action_key or row[r.c.market]!="US"
                or row[r.c.account]!=account or row[r.c.symbol]!=symbol
                or row[t.c.action_key]!=identity.action_key or row[t.c.requested_qty]!=qty
                or row[t.c.client_order_key]!=row[r.c.client_key]
                or row[p.c.account]!=account or row[p.c.cycle]!=cycle or row[p.c.stage]!=stage
                or raw["digest"]!=digest(d) or raw["digest"]!=row[p.c.proof_digest]
                or d["kind"]!="US_NATIVE_V3_RUNNER_V1" or d["scope"]!=["US",scope.account,old.trading_date.isoformat(),old.epoch]
                or d["symbol"]!=symbol or d["cycle"]!=cycle or d["native_lifecycle"]!=native_lifecycle
                or d["portfolio_epoch"]!=portfolio_epoch or d["contract_sha"]!=contract_sha
                or d["action_key"]!=identity.action_key or d["stage"]!=stage or d["qty"]!=qty
                or type(d["holding"]) is not int or type(d["orderable"]) is not int or not 0<qty<=d["orderable"]<=d["holding"]
                or stage=="RUNNER_FINAL" and qty!=d["holding"]
                or not all(_sha(d[k]) for k in ("stage_digest","source_digest","policy_digest"))
                or row[o.c.action_key]!=identity.action_key or row[o.c.client_key]!=row[r.c.client_key] or row[o.c.qty]!=qty
                or row[o.c.identity]!=d["event_id"] or row[o.c.digest]!=d["event_digest"]
                or row[e.c.state]!="DONE" or row[e.c.digest]!=d["event_digest"] or row[e.c.symbol]!=symbol):
            return None
        item=decode(row[e.c.payload],row[e.c.digest])
        deadline=datetime.fromisoformat(d["quote_deadline"])
        if (item.event.scope!=old or item.lane is not Lane.PB1_PROTECTION or item.event.symbol!=symbol
                or event_identity(item)!=d["event_id"] or item.quote is None
                or deadline.tzinfo is None or deadline.utcoffset() is None or deadline<item.event.observed_at):
            return None
        return identity,d,item
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None


def _exact_terminal(conn,g,row,identity,proof,scope):
    a,r,t,k,j=g.actions,g.reservations,g.attempts,g.ack_bindings,g.dispatch_journal
    qty=proof["qty"];day=identity.trade_date;attempt=row[r.c.attempt_id];client=row[r.c.client_key]
    if (row[a.c.action_state]!="SATISFIED" or row[a.c.active_attempt_id] is not None
            or row[a.c.target_qty]!=qty or row[a.c.cumulative_filled_qty]!=qty
            or row[t.c.attempt_state]!="FILLED" or row[t.c.authoritative] is not True
            or row[t.c.cumulative_filled_qty]!=qty or row[r.c.terminal] is not True or row[r.c.filled]!=qty
            or row[k.c.market]!="US" or row[k.c.account]!=identity.account_id or row[k.c.symbol]!=proof["symbol"]
            or row[k.c.client_key]!=client or row[k.c.trade_date]!=day or row[k.c.side]!="SELL"
            or not row[k.c.broker_order_no] or not row[k.c.exchange] or not row[k.c.proof_digest]
            or row[j.c.action_key]!=identity.action_key or row[j.c.writer_term]!=row[r.c.writer_term]
            or row[j.c.status] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")):
        return None
    key=canonical_settlement_key(SimpleNamespace(env="practice",market="US",account_scope=identity.account_id,
        trading_epoch_id=identity.trading_epoch_id,strategy_owner="US_STANDARD",position_cycle_id=identity.lifecycle_id,
        client_order_key=client,side="SELL",broker_trade_date=day,exchange=row[k.c.exchange]))
    app,ev,rec=applications,evidence,g.receipts
    source=app.join(ev,ev.c.evidence_id==app.c.last_evidence_id).join(rec,sa.and_(rec.c.attempt_id==attempt,
        rec.c.state=="APPLIED",rec.c.body["observation"]["evidence_digest"].as_string()==ev.c.evidence_digest))
    rows=conn.execute(sa.select(app,ev,rec).select_from(source).where(app.c.settlement_key==key).limit(2)).mappings().all()
    if len(rows)!=1:return None
    x=rows[0]
    try:
        body=x[rec.c.body]
        if _digest(body)!=x[rec.c.digest] or body["attempt_id"]!=attempt or body["symbol"]!=proof["symbol"]:return None
        ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
        from trader.execution_state import SemanticActionIdentity
        if SemanticActionIdentity(**ident)!=identity:return None
        o=dict(body["observation"]);o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"])
        o["execution_price"]=Decimal(o["execution_price"]);obs=SettlementObservation(**o)
        if (obs.env!="practice" or obs.market!="US" or obs.account_scope!=identity.account_id
                or obs.trading_epoch_id!=identity.trading_epoch_id or obs.strategy_owner!="US_STANDARD"
                or obs.position_cycle_id!=identity.lifecycle_id or obs.client_order_key!=client
                or obs.broker_trade_date!=day or obs.exchange!=row[k.c.exchange] or obs.broker_order_no!=row[k.c.broker_order_no]
                or obs.side!="SELL" or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
                or obs.requested_qty!=qty or obs.cumulative_qty!=qty or obs.currency!="USD"
                or x[rec.c.market]!="US" or x[rec.c.account]!=identity.account_id or x[rec.c.symbol]!=proof["symbol"]
                or x[app.c.requested_qty]!=qty or x[app.c.applied_qty]!=qty or x[app.c.priced_qty]!=qty
                or x[app.c.applied_notional]!=obs.execution_price*Decimal(qty)
                or x[app.c.price_status]!="CONFIRMED" or x[app.c.settlement_status]!="SETTLED"
                or x[ev.c.evidence_id]!=_evidence_id(obs) or x[ev.c.settlement_key]!=key
                or x[ev.c.confirmed_cumulative_qty]!=qty or x[ev.c.broker_order_no]!=obs.broker_order_no
                or x[ev.c.evidence_type]!=obs.evidence_type or x[ev.c.evidence_digest]!=obs.evidence_digest
                or x[ev.c.execution_price]!=obs.execution_price or x[ev.c.execution_qty] is not None):
            return None
        fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                "client_order_key","broker_trade_date","exchange","side","currency")
        if any(x[table.c[field]]!=getattr(obs,field) for table in (app,ev) for field in fields):return None
        return digest([x[rec.c.digest],key,x[ev.c.evidence_id],str(x[app.c.applied_notional]),qty])
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None


def read_runner_stages(conn,g,*,scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,outcomes,events,
                       exclude_action_key=None):
    if (not isinstance(scope,Scope) or scope.market!="US" or symbol=="TQQQ"
            or any(not isinstance(v,str) or not v for v in (symbol,cycle,native_lifecycle,portfolio_epoch))
            or not _sha(contract_sha)):raise ValueError("US runner stage scope unproven")
    a,r,t,p,k,j=g.actions,g.reservations,g.attempts,g.us_runner_proofs,g.ack_bindings,g.dispatch_journal
    o,e=outcomes,events;account=sha256(scope.account.encode()).hexdigest()
    source=a.outerjoin(r,r.c.action_key==a.c.action_key).outerjoin(t,t.c.attempt_id==r.c.attempt_id).outerjoin(
        p,p.c.attempt_id==r.c.attempt_id).outerjoin(k,k.c.attempt_id==r.c.attempt_id).outerjoin(
        j,j.c.attempt_id==r.c.attempt_id).outerjoin(o,o.c.attempt_id==r.c.attempt_id).outerjoin(e,e.c.identity==o.c.identity)
    query=sa.select(a,r,t,p,k,j,o,e).select_from(source).where(a.c.market=="US",a.c.account_id==account,
        a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==cycle,a.c.action.in_(ACTIONS))
    if exclude_action_key is not None:query=query.where(a.c.action_key!=exclude_action_key)
    rows=conn.execute(query.limit(5)).mappings().all()
    states={s:"NOT_TRIGGERED" for s in STAGES};records=[];seen=set()
    rank={"NOT_TRIGGERED":0,"DONE":1,"ACTIVE_ORDER":2,"BLOCKED":3}
    if len(rows)>=5:states=dict.fromkeys(STAGES,"BLOCKED")
    else:
        for row in rows:
            stage=row[a.c.action].removeprefix("SELL:")
            matched=_match_proof(row,g,scope=scope,symbol=symbol,cycle=cycle,native_lifecycle=native_lifecycle,
                portfolio_epoch=portfolio_epoch,contract_sha=contract_sha,outcomes=o,events=e)
            economic=None
            if matched is None:new="BLOCKED"
            elif row[a.c.action_state] in ACTIVE:new="ACTIVE_ORDER"
            else:
                economic=_exact_terminal(conn,g,row,matched[0],matched[1],scope)
                new="DONE" if economic else "BLOCKED"
            if stage in seen:new="BLOCKED" # distinct epochs/attempts for one stage are ambiguous.
            seen.add(stage)
            if rank[new]>rank[states[stage]]:states[stage]=new
            records.append([stage,row[a.c.action_key],row[r.c.attempt_id],new,row[p.c.proof_digest],economic])
    return USRunnerStageSnapshot(scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,
        states[STAGES[0]],states[STAGES[1]],digest([states,sorted(records,key=str)]))
