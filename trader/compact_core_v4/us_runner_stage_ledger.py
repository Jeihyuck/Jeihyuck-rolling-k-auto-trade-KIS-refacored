"""Exact isolated US V3 lifecycle stages, including prior trading epochs.

Use the original reservation/ACK/event/economic evidence, not an inferred
position flag or a bare SATISFIED claim. No new order is generated here.
Unsupported retries/legacy trims remain conservative blockers.
"""
from datetime import date,datetime
from decimal import Decimal
from hashlib import sha256
import json
from types import SimpleNamespace
import sqlalchemy as sa
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_events import Scope,Lane
from .decision_payload import decode,event_identity
from .settlement_inbox import _digest
from .original_ack_identity import original_ack_aliases
from .us_runner_native_proposal import (STAGES,USRunnerStageSnapshot,runner_identity,runner_client_key,digest,_sha)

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
                or row[t.c.client_order_key]!=row[r.c.client_key] or row[r.c.client_key]!=runner_client_key(identity)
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
    aliases=original_ack_aliases("US",row[k.c.broker_order_no])
    query=sa.select(app,ev,rec).select_from(source).where(app.c.settlement_key==key)
    if len(aliases)>1:
        peer=k.alias("runner_peer_ack")
        # Only the original account/date/exchange matters; the presence of
        # a second bound attempt is contradictory even after prior fill.
        query=query.where(~sa.exists(sa.select(1).select_from(peer).where(
            peer.c.market=="US",peer.c.account==identity.account_id,
            peer.c.trade_date==day,peer.c.exchange==row[k.c.exchange],
            peer.c.attempt_id!=attempt,peer.c.broker_order_no.in_(aliases))))
    rows=conn.execute(query.limit(len(aliases)+1)).mappings().all()
    if not rows or len(rows)>len(aliases):return None
    primary=None;normalized=None;seen=set()
    try:
        for x in rows:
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
                    or obs.broker_trade_date!=day or obs.exchange!=row[k.c.exchange] or obs.broker_order_no not in aliases
                    or obs.side!="SELL" or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                    or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
                    or obs.requested_qty!=qty or obs.cumulative_qty!=qty or obs.currency!="USD"
                    or x[rec.c.market]!="US" or x[rec.c.account]!=identity.account_id or x[rec.c.symbol]!=proof["symbol"]
                    or x[app.c.requested_qty]!=qty or x[app.c.applied_qty]!=qty or x[app.c.priced_qty]!=qty
                    or x[app.c.applied_notional]!=obs.execution_price*Decimal(qty)
                    or x[app.c.price_status]!="CONFIRMED" or x[app.c.settlement_status]!="SETTLED"
                    or x[ev.c.evidence_id]!=_evidence_id(obs) or x[ev.c.settlement_key]!=key
                    or x[ev.c.confirmed_cumulative_qty]!=qty or x[ev.c.broker_order_no] not in aliases
                    or x[ev.c.evidence_type]!=obs.evidence_type or x[ev.c.evidence_digest]!=obs.evidence_digest
                    or x[ev.c.execution_price]!=obs.execution_price or x[ev.c.execution_qty] is not None):
                return None
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                    "client_order_key","broker_trade_date","exchange","side","currency")
            if any(x[table.c[field]]!=getattr(obs,field) for table in (app,ev) for field in fields):return None
            raw=obs.broker_order_no
            if raw in seen:return None
            seen.add(raw)
            # The original economic evidence ID excludes presentation
            # padding. Every additional witness must agree byte-for-byte in
            # its receipt body except the equivalent numeric representation.
            normalized_body=body|{"observation":body["observation"]|{"broker_order_no":aliases[0]}}
            if normalized is not None and normalized_body!=normalized:return None
            normalized=normalized_body
            if raw==x[ev.c.broker_order_no]:
                if primary is not None:return None
                primary=digest([x[rec.c.digest],key,x[ev.c.evidence_id],str(x[app.c.applied_notional]),qty])
        # Preserve proof identity from the actual evidence row, not a later
        # alternate raw receipt. A missing original witness stays blocked.
        return primary
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None

def runner_stage_scope_valid(scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha):
    return (isinstance(scope,Scope) and scope.market=="US" and symbol!="TQQQ"
        and all(isinstance(v,str) and v for v in (symbol,cycle,native_lifecycle,portfolio_epoch))
        and _sha(contract_sha))


def _runner_values(scope,symbol,cycle,contract_sha,exclude_action_key=None):
    from .durable_decision_inbox import IsolatedDurableDecisionInbox
    ids=tuple(runner_identity(scope,cycle,contract_sha,stage) for stage in STAGES)
    prefix='"event":[["US",'+json.dumps(scope.account,ensure_ascii=True)+','
    prefix_pattern="%"+prefix.replace("/","//").replace("%","/%").replace("_","/_")+"%"
    return dict(runner_account=sha256(scope.account.encode()).hexdigest(),runner_raw_account=scope.account,
        runner_symbol=symbol,runner_cycle=cycle,runner_contract=contract_sha,
        runner_key0=ids[0].action_key,runner_key1=ids[1].action_key,
        runner_client0=runner_client_key(ids[0]),runner_client1=runner_client_key(ids[1]),
        runner_lane=IsolatedDurableDecisionInbox.key(scope,Lane.PB1_PROTECTION),
        runner_prefix=prefix_pattern,runner_exclude=exclude_action_key)


def runner_scoped_orphan(g,*,scope,symbol,cycle,contract_sha,outcomes,events,dialect,pg_version=()):
    """Uncached expression for validation/other exact statement composition."""
    values=_runner_values(scope,symbol,cycle,contract_sha)
    return _runner_scoped_orphan_template(g,values=values,outcomes=outcomes,events=events,dialect=dialect,
        pg_version=pg_version)


def _runner_scoped_orphan_template(g,*,values,outcomes,events,dialect,pg_version=()):
    """Same-snapshot contradiction guard, not an empty-history requirement.

    Anchor retained lineage by exact account/cycle, physical SELL symbol,
    stable Runner client key or exact event/action scope. Valid linked foreign
    history is not a contradiction. A completely unscoped opaque orphan
    cannot be assigned to this lifecycle, and requires separate account audit.
    """
    a,r,t,p,k,j=g.actions,g.reservations,g.attempts,g.us_runner_proofs,g.ack_bindings,g.dispatch_journal
    o,e=outcomes,events;rec=g.receipts;refresh=g.us_runner_quote_refresh
    buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    if buy is None:raise ValueError("Runner BUY lineage schema unproven")
    account,raw_account,symbol,cycle,contract_sha=(values[k] for k in
        ("runner_account","runner_raw_account","runner_symbol","runner_cycle","runner_contract"))
    physical=dict(market="US",account=account,symbol=symbol)
    keys=(values["runner_key0"],values["runner_key1"])
    clients=(values["runner_client0"],values["runner_client1"])
    def has(table,*where):
        return sa.exists(sa.select(sa.literal(1)).select_from(table).where(*where).correlate(None))
    def linked(outer,*,attempt=None,action=None,client=None,day=None,epoch=None,
               life=None,owner=None,env=None,runner=False,stage=None,target=True,foreign=False,
               receipt_identity=None,buy_side=False):
        aa,rr,tt=a.alias(),(buy if buy_side else r).alias(),t.alias()
        source=rr.join(aa,aa.c.action_key==rr.c.action_key).join(tt,sa.and_(
            tt.c.attempt_id==rr.c.attempt_id,tt.c.action_key==aa.c.action_key))
        filters=[aa.c.market==rr.c.market,aa.c.account_id==rr.c.account,
            tt.c.client_order_key==rr.c.client_key,tt.c.requested_qty==(rr.c.qty if buy_side else rr.c.requested),
            aa.c.env=="practice",aa.c.market=="US",aa.c.strategy_owner=="US_STANDARD"]
        if buy_side:filters.extend((aa.c.action=="ENTRY",aa.c.action_instance.is_(None),rr.c.epoch==aa.c.trading_epoch_id))
        else:filters.append(aa.c.action.startswith("SELL:",autoescape=True))
        if target:filters.append(g._where(rr,physical))
        if foreign:filters.extend((aa.c.account_id!=account,aa.c.account_id!="",rr.c.symbol!="",
            ~rr.c.action_key.in_(keys),aa.c.lifecycle_id==cycle,aa.c.action_instance==contract_sha,
            aa.c.action.in_(ACTIONS),sa.or_(*(sa.and_(aa.c.action=="SELL:"+st,rr.c.client_key==key)
                for st,key in zip(STAGES,clients)))))
        for lhs,rhs in ((rr.c.attempt_id,attempt),(rr.c.action_key,action),(rr.c.client_key,client),
                        (aa.c.trade_date,day),(aa.c.trading_epoch_id,epoch),
                        (aa.c.lifecycle_id,life),(aa.c.strategy_owner,owner),(aa.c.env,env)):
            if rhs is not None:filters.append(lhs==rhs)
        if runner:filters.extend((aa.c.strategy_owner=="US_STANDARD",aa.c.lifecycle_id==cycle,
            aa.c.action_instance==contract_sha,aa.c.action.in_(ACTIONS),
            sa.or_(*(sa.and_(aa.c.action=="SELL:"+st,rr.c.client_key==key)
                for st,key in zip(STAGES,clients)))))
        if stage is not None:filters.append(aa.c.action==sa.literal("SELL:")+stage)
        if receipt_identity is not None:
            b=receipt_identity
            filters.extend((aa.c.env==b["env"].as_string(),aa.c.market==b["market"].as_string(),
                aa.c.account_id==b["account_id"].as_string(),aa.c.trading_epoch_id==b["trading_epoch_id"].as_string(),
                aa.c.strategy_owner==b["strategy_owner"].as_string(),aa.c.lifecycle_id==b["lifecycle_id"].as_string(),
                aa.c.action==b["action"].as_string(),aa.c.action_instance.is_not_distinct_from(b["action_instance"].as_string()),
                sa.cast(aa.c.trade_date,sa.String)==b["trade_date"].as_string()))
        return sa.exists(sa.select(sa.literal(1)).select_from(source).where(*filters).correlate(*outer))
    def scoped_action(outer,key):
        aa=a.alias()
        return sa.exists(sa.select(sa.literal(1)).select_from(aa).where(
            aa.c.action_key==key,aa.c.market=="US",aa.c.account_id==account,
            aa.c.strategy_owner=="US_STANDARD",aa.c.lifecycle_id==cycle,aa.c.action.in_(ACTIONS)
            ).correlate(*outer))
    def proof_scope(table,body):
        d=body["data"];ss=d["scope"]
        native=sa.and_(ss[0].as_string()=="US",ss[1].as_string()==raw_account,d["cycle"].as_string()==cycle)
        if table is p:return sa.or_(sa.and_(p.c.account==account,p.c.cycle==cycle),native)
        return native
    pd=proof_scope(p,p.c.payload)
    proof_link=linked((p,),attempt=p.c.attempt_id,runner=True,stage=p.c.stage)
    # A physical reservation without an internally matched action/attempt
    # cannot attest that its former lifecycle was unrelated to this symbol.
    flags=[
        has(p,pd,~proof_link),
        has(r,g._where(r,physical),~linked((r,),attempt=r.c.attempt_id,action=r.c.action_key,client=r.c.client_key)),
        has(k,g._where(k,physical),~sa.or_(
            sa.and_(k.c.side=="SELL",linked((k,),attempt=k.c.attempt_id,client=k.c.client_key,day=k.c.trade_date)),
            sa.and_(k.c.side=="BUY",~k.c.client_key.in_(clients),
                linked((k,),attempt=k.c.attempt_id,client=k.c.client_key,day=k.c.trade_date,buy_side=True)))),
    ]
    ident=rec.c.body["identity"];obs=rec.c.body["observation"]
    receipt_scope=sa.and_(rec.c.body["attempt_id"].as_string()==rec.c.attempt_id,
        rec.c.body["symbol"].as_string()==rec.c.symbol,
        obs["market"].as_string()=="US",obs["account_scope"].as_string()==account,
        obs["env"].as_string()==ident["env"].as_string(),obs["trading_epoch_id"].as_string()==ident["trading_epoch_id"].as_string(),
        obs["strategy_owner"].as_string()==ident["strategy_owner"].as_string(),
        obs["position_cycle_id"].as_string()==ident["lifecycle_id"].as_string(),
        obs["broker_trade_date"].as_string()==ident["trade_date"].as_string())
    exact_sell_receipt=sa.and_(obs["side"].as_string()=="SELL",linked((rec,),attempt=rec.c.attempt_id,
        client=obs["client_order_key"].as_string(),receipt_identity=ident))
    exact_buy_receipt=sa.and_(obs["side"].as_string()=="BUY",~obs["client_order_key"].as_string().in_(clients),
        linked((rec,),attempt=rec.c.attempt_id,client=obs["client_order_key"].as_string(),receipt_identity=ident,buy_side=True))
    flags.append(has(rec,g._where(rec,physical),~sa.func.coalesce(sa.and_(receipt_scope,
        sa.or_(exact_sell_receipt,exact_buy_receipt)),False)))
    for ledger in (applications,evidence):
        scoped=sa.and_(ledger.c.market=="US",ledger.c.account_scope==account,
            sa.or_(sa.and_(ledger.c.side=="SELL",ledger.c.position_cycle_id==cycle,ledger.c.strategy_owner=="US_STANDARD"),
                   ledger.c.client_order_key.in_(clients)))
        flags.append(has(ledger,scoped,sa.or_(ledger.c.side!="SELL",
            ~linked((ledger,),client=ledger.c.client_order_key,
            day=ledger.c.broker_trade_date,epoch=ledger.c.trading_epoch_id,
            life=ledger.c.position_cycle_id,owner=ledger.c.strategy_owner,env=ledger.c.env))))
    # Runner client identity is stable across trade dates. An attempt with
    # this client key and no root is attributable even if its physical row
    # vanished. Valid foreign account roots do not belong to this lifecycle.
    attributed_attempt=sa.or_(linked((t,),attempt=t.c.attempt_id,action=t.c.action_key,
            client=t.c.client_order_key,runner=True),
        linked((t,),attempt=t.c.attempt_id,action=t.c.action_key,client=t.c.client_order_key,target=False,foreign=True))
    flags.append(has(t,sa.or_(t.c.client_order_key.in_(clients),scoped_action((t,),t.c.action_key),
        t.c.action_key.in_(keys)),~attributed_attempt))
    # An exact current action hash or a scoped physical reservation can
    # attribute otherwise unscoped dispatch metadata.
    rr=r.alias()
    mismatched_dispatch=sa.exists(sa.select(sa.literal(1)).select_from(rr).where(
        g._where(rr,physical),rr.c.attempt_id==j.c.attempt_id,rr.c.action_key!=j.c.action_key).correlate(j))
    flags.append(has(j,sa.or_(mismatched_dispatch,sa.and_(sa.or_(j.c.action_key.in_(keys),scoped_action((j,),j.c.action_key)),
        ~linked((j,),attempt=j.c.attempt_id,action=j.c.action_key,runner=True)))))
    # Existing outcome table has an exact client and an original event (or
    # their absence is uncertainty). Decode only the original scoped JSON
    # projection, never fabricate an account from a symbol.
    if dialect=="postgresql" and pg_version>=(16,):
        # PG16 safe input predicate + CASE, not planner short-circuit of
        # an invalid JSON cast on an unrelated corrupted event.
        safe=sa.case((sa.func.pg_input_is_valid(e.c.payload,sa.literal("json")),e.c.payload),else_=None)
        data=sa.cast(safe,sa.JSON)
        historical_scope=sa.and_(data["event"][0][0].as_string()=="US",data["event"][0][1].as_string()==raw_account)
    elif dialect=="sqlite":
        safe=sa.case((sa.func.json_valid(e.c.payload)==1,e.c.payload),else_=None)
        historical_scope=sa.and_(sa.func.json_extract(safe,"$.event[0][0]")=="US",
            sa.func.json_extract(safe,"$.event[0][1]")==raw_account)
    elif dialect=="postgresql":
        # Earlier PG lacks the safe input predicate. Exact canonical event
        # serialization is only a contradiction anchor; an unscoped damaged
        # noncanonical payload needs separate audit, never positive evidence.
        historical_scope=e.c.payload.like(values["runner_prefix"],escape="/")
    else:raise ValueError("Runner orphan scope dialect unproven")
    event_scope=sa.and_(e.c.symbol==symbol,sa.or_(e.c.lane_key==values["runner_lane"],historical_scope))
    exact_client=sa.or_(o.c.client_key.in_(clients),o.c.action_key.in_(keys),scoped_action((o,e),o.c.action_key))
    exact_target=linked((o,e),attempt=o.c.attempt_id,action=o.c.action_key,client=o.c.client_key,runner=True)
    exact_foreign=linked((o,e),attempt=o.c.attempt_id,action=o.c.action_key,client=o.c.client_key,target=False,foreign=True)
    event_link=linked((o,e),attempt=o.c.attempt_id,action=o.c.action_key,client=o.c.client_key)
    flags.append(has(o.outerjoin(e,e.c.identity==o.c.identity),sa.or_(
        sa.and_(event_scope,~event_link),
        sa.and_(exact_client,~exact_target,~exact_foreign))))
    # A refresh retains the original native scope; a missing original proof
    # cannot turn its current lifecycle into an untriggered stage.
    pp=p.alias()
    dd=pp.c.payload["data"];ss=dd["scope"]
    original_scope=sa.or_(sa.and_(pp.c.account==account,pp.c.cycle==cycle),
        sa.and_(ss[0].as_string()=="US",ss[1].as_string()==raw_account,dd["cycle"].as_string()==cycle))
    original_exists=sa.exists(sa.select(sa.literal(1)).select_from(pp).where(
        pp.c.attempt_id==refresh.c.attempt_id,original_scope).correlate(refresh))
    flags.append(has(refresh,proof_scope(refresh,refresh.c.proof),~original_exists))
    no_send=g.local_no_send;aa=a.alias();tt=t.alias()
    no_send_link=sa.exists(sa.select(sa.literal(1)).select_from(aa.join(tt,tt.c.action_key==aa.c.action_key)).where(
        aa.c.action_key==no_send.c.action_key,aa.c.market=="US",aa.c.account_id==account,
        aa.c.lifecycle_id==cycle,tt.c.attempt_id==no_send.c.attempt_id,tt.c.client_order_key==no_send.c.client_key,
        tt.c.requested_qty==no_send.c.requested).correlate(no_send))
    flags.append(has(no_send,g._where(no_send,physical),no_send.c.lifecycle==cycle,~no_send_link))
    return sa.or_(*flags)


def _foreign_runner_projection(g,*,values,outcomes,events,dialect):
    """Bounded foreign stable-client candidates in the same MVCC statement.

    SQL's coherent foreign a/r/t link is not enough: decode the immutable
    native scope, reconstruct the semantic action hash, and verify the actual
    native proof/outcome/event just as for a local Runner. No global foreign
    history scan or bare action-key exemption.
    """
    tables=(g.actions,g.reservations,g.attempts,g.us_runner_proofs,outcomes,events)
    aa,rr,tt,pp,oo,ee=(table.alias() for table in tables)
    original_cols=tuple(col for table in tables for col in table.c)
    cols=tuple(alias.c[col.name] for table,alias in zip(tables,(aa,rr,tt,pp,oo,ee)) for col in table.c)
    source=aa.join(rr,rr.c.action_key==aa.c.action_key).join(tt,tt.c.attempt_id==rr.c.attempt_id).outerjoin(
        pp,pp.c.attempt_id==rr.c.attempt_id).outerjoin(oo,oo.c.attempt_id==rr.c.attempt_id).outerjoin(
        ee,ee.c.identity==oo.c.identity)
    clients=(values["runner_client0"],values["runner_client1"])
    account=values["runner_account"]
    pack=sa.func.json_build_array(*cols) if dialect=="postgresql" else sa.func.json_array(*cols)
    rows=sa.select(pack.label("body")).select_from(source).where(
        sa.or_(aa.c.market!="US",aa.c.account_id!=account),
        sa.or_(tt.c.client_order_key.in_(clients),oo.c.client_key.in_(clients))).order_by(
        aa.c.action_key,tt.c.attempt_id).limit(9).correlate(None).subquery("foreign_runner_collision")
    aggregate=sa.func.json_agg(rows.c.body) if dialect=="postgresql" else sa.func.json_group_array(rows.c.body)
    return sa.select(aggregate).select_from(rows).correlate(None).scalar_subquery(),original_cols


def _foreign_runner_proven(raw,cols,g,*,scope,cycle,contract_sha,outcomes,events):
    try:
        records=json.loads(raw) if isinstance(raw,str) else raw
        if records is None:records=[]
        if not isinstance(records,list) or len(records)>8:return False
        a,r,p=g.actions,g.reservations,g.us_runner_proofs
        for record in records:
            fields=json.loads(record) if isinstance(record,str) else record
            if not isinstance(fields,list) or len(fields)!=len(cols):return False
            row=dict(zip(cols,fields))
            payload=row[p.c.payload]
            if isinstance(payload,str):row[p.c.payload]=payload=json.loads(payload)
            d=payload["data"];ss=d["scope"]
            if (not isinstance(ss,list) or len(ss)!=4 or ss[0]!="US" or ss[1]==scope.account
                    or not all(isinstance(v,str) and v for v in (ss[1],ss[2],ss[3],d["native_lifecycle"],d["portfolio_epoch"],row[r.c.symbol]))):
                return False
            foreign=Scope("US",ss[1],date.fromisoformat(ss[2]),ss[3])
            row[a.c.trade_date]=date.fromisoformat(row[a.c.trade_date])
            if _match_proof(row,g,scope=foreign,symbol=row[r.c.symbol],cycle=cycle,
                    native_lifecycle=d["native_lifecycle"],portfolio_epoch=d["portfolio_epoch"],contract_sha=contract_sha,
                    outcomes=outcomes,events=events) is None:return False
        return True
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def _build_runner_stage_statement(g,*,outcomes,events,dialect,pg_version,exclude):
    """Only immutable SQL shape: no scope, source, result or authority cached."""
    names=("runner_account","runner_raw_account","runner_symbol","runner_cycle","runner_contract",
        "runner_key0","runner_key1","runner_client0","runner_client1","runner_lane","runner_prefix","runner_exclude")
    values={name:sa.bindparam(name,type_=sa.String()) for name in names}
    a,r,t,p,k,j=g.actions,g.reservations,g.attempts,g.us_runner_proofs,g.ack_bindings,g.dispatch_journal
    o,e=outcomes,events
    source=a.outerjoin(r,r.c.action_key==a.c.action_key).outerjoin(t,t.c.attempt_id==r.c.attempt_id).outerjoin(
        p,p.c.attempt_id==r.c.attempt_id).outerjoin(k,k.c.attempt_id==r.c.attempt_id).outerjoin(
        j,j.c.attempt_id==r.c.attempt_id).outerjoin(o,o.c.attempt_id==r.c.attempt_id).outerjoin(e,e.c.identity==o.c.identity)
    filters=[a.c.market=="US",a.c.account_id==values["runner_account"],a.c.strategy_owner=="US_STANDARD",
        a.c.lifecycle_id==values["runner_cycle"],a.c.action.in_(ACTIONS)]
    if exclude:filters.append(a.c.action_key!=values["runner_exclude"])
    orphan=_runner_scoped_orphan_template(g,values=values,outcomes=o,events=e,
        dialect=dialect,pg_version=pg_version).label("runner_scoped_orphan")
    foreign,foreign_cols=_foreign_runner_projection(g,values=values,outcomes=o,events=e,dialect=dialect)
    anchor=sa.select(sa.literal(1).label("probe")).subquery("runner_stage_anchor")
    query=sa.select(a,r,t,p,k,j,o,e,orphan,foreign.label("runner_foreign_witnesses")).select_from(
        anchor.outerjoin(source,sa.and_(*filters))).limit(5)
    return query,foreign_cols


def _runner_stage_statement(g,*,outcomes,events,dialect,pg_version,exclude):
    # Per-gateway metadata only; a reconstructed runtime/gateway does not
    # inherit old table objects or an old database result. Include every
    # referenced table identity, dialect capability and projection variant.
    buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    key=(dialect,pg_version>=(16,),exclude,g.actions,g.reservations,g.attempts,g.us_runner_proofs,
        g.ack_bindings,g.dispatch_journal,g.receipts,g.us_runner_quote_refresh,g.local_no_send,
        buy,applications,evidence,outcomes,events)
    cache=g.__dict__.setdefault("_runner_stage_sql_templates",{})
    result=cache.get(key)
    if result is None:
        built=_build_runner_stage_statement(g,outcomes=outcomes,events=events,dialect=dialect,
            pg_version=pg_version,exclude=exclude)
        # Concurrent first callers may build the same shape independently.
        # No added wait around a broker/order/DB operation or cached evidence.
        result=cache.setdefault(key,built)
    return result


def read_runner_stages(conn,g,*,scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha,outcomes,events,
                       exclude_action_key=None):
    if not runner_stage_scope_valid(scope,symbol,cycle,native_lifecycle,portfolio_epoch,contract_sha):
        raise ValueError("US runner stage scope unproven")
    a,r,p=g.actions,g.reservations,g.us_runner_proofs
    o,e=outcomes,events
    version=conn.dialect.server_version_info or ()
    exclude=exclude_action_key is not None
    query,foreign_cols=_runner_stage_statement(g,outcomes=o,events=e,dialect=conn.dialect.name,
        pg_version=version,exclude=exclude)
    values=_runner_values(scope,symbol,cycle,contract_sha,exclude_action_key)
    # No previous parameter, row, proof, decision, or source clock survives.
    # Fresh bind values and actual one-statement MVCC on every invocation.
    if not exclude:values.pop("runner_exclude")
    if conn.dialect.name!="postgresql" or version>=(16,):values.pop("runner_prefix")
    projected=conn.execute(query,values).mappings().all()
    if not projected:raise ValueError("Runner stage projection missing")
    contradicted=any(row["runner_scoped_orphan"] is not False for row in projected) or not _foreign_runner_proven(
        projected[0]["runner_foreign_witnesses"],foreign_cols,g,scope=scope,cycle=cycle,contract_sha=contract_sha,
        outcomes=o,events=e)
    rows=[row for row in projected if row[a.c.action_key] is not None]
    states={s:"NOT_TRIGGERED" for s in STAGES};records=[];seen=set()
    rank={"NOT_TRIGGERED":0,"DONE":1,"ACTIVE_ORDER":2,"BLOCKED":3}
    if contradicted:
        states=dict.fromkeys(STAGES,"BLOCKED")
        records.append(["SCOPED_ORPHAN_LINEAGE"])
    elif len(rows)>=5:states=dict.fromkeys(STAGES,"BLOCKED")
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


def stage_eligible(snapshot,stage):
    return (snapshot.final=="NOT_TRIGGERED" and
        (stage=="PROFIT_DEFENSE_PARTIAL" and snapshot.partial=="NOT_TRIGGERED"
         or stage=="RUNNER_FINAL" and snapshot.partial in ("NOT_TRIGGERED","DONE")))


def runner_no_other_orders(conn,g,physical,*,exclude_attempt=None):
    sell=g.reservations
    query=sa.select(sell.c.attempt_id).where(g._where(sell,physical),sell.c.terminal.is_(False))
    if exclude_attempt is not None:query=query.where(sell.c.attempt_id!=exclude_attempt)
    buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    if buy is None:return False
    # One statement/snapshot under the caller's existing account lock.
    # Exclude only the current SELL; never ignore an active BUY.
    active_buy=sa.select(buy.c.attempt_id).where(
        g._where(buy,physical),buy.c.terminal.is_(False))
    return bool(conn.execute(sa.select(sa.and_(~query.exists(),~active_buy.exists()))).scalar_one())


def validate_runner_reservation(conn,g,proof,*,scope,identity,symbol,qty,custody,outcomes,events):
    from .us_runner_native_proposal import USRunnerProof
    if (type(proof) is not USRunnerProof or proof.identity!=identity or proof.scope!=scope or proof.symbol!=symbol
            or proof.qty!=qty or proof.stage not in STAGES or identity!=runner_identity(scope,
                identity.lifecycle_id,proof.contract_sha,proof.stage)
            or (proof.holding,proof.orderable)!=(custody["holding"],custody["orderable"])
            or proof.stage=="RUNNER_FINAL" and qty!=custody["holding"]):
        return False
    physical=dict(market="US",account=identity.account_id,symbol=symbol)
    if not runner_no_other_orders(conn,g,physical):return False
    prior=read_runner_stages(conn,g,scope=scope,symbol=symbol,cycle=identity.lifecycle_id,
        native_lifecycle=proof.native_lifecycle,portfolio_epoch=proof.portfolio_epoch,contract_sha=proof.contract_sha,
        outcomes=outcomes,events=events)
    return prior.digest==proof.stage_digest and stage_eligible(prior,proof.stage)


def linked_runner_current(conn,g,*,scope,identity,symbol,attempt_id,custody,outcomes,events,now,return_quote=False):
    """Recheck exact durable quote/lifecycle/stage under final account lock.

    Exclude only the current linked reservation from prior-stage truth. A
    second reservation, changed ledger, new epoch, unavailable quantity or
    stale price cannot become permission to dispatch.
    """
    a,r,t,p=g.actions,g.reservations,g.attempts,g.us_runner_proofs;o,e=outcomes,events
    if not is_runner_action(identity):return False
    source=a.join(r,r.c.action_key==a.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id).join(
        p,p.c.attempt_id==r.c.attempt_id).join(o,o.c.attempt_id==r.c.attempt_id).join(e,e.c.identity==o.c.identity)
    f=g.us_runner_quote_refresh
    source=source.outerjoin(f,f.c.attempt_id==r.c.attempt_id)
    rows=conn.execute(sa.select(a,r,t,p,o,e,f).select_from(source).where(a.c.action_key==identity.action_key).limit(2)).mappings().all()
    if len(rows)!=1 or rows[0][r.c.attempt_id]!=attempt_id:return False
    row=rows[0];raw=row[p.c.payload]
    try:
        proof=raw["data"]
        matched=_match_proof(row,g,scope=scope,symbol=symbol,cycle=identity.lifecycle_id,
            native_lifecycle=proof["native_lifecycle"],portfolio_epoch=proof["portfolio_epoch"],
            contract_sha=identity.action_instance,outcomes=o,events=e)
        if (matched is None or matched[0]!=identity
                or (proof["holding"],proof["orderable"])!=(custody["holding"],custody["orderable"])
                or row[r.c.filled]!=0 or row[r.c.terminal] or row[a.c.active_attempt_id]!=attempt_id
                or row[o.c.native_quote_deadline]!=proof["quote_deadline"]):
            return False
        deadline=datetime.fromisoformat(proof["quote_deadline"])
        from .native_quote_generation_fence import NativeQuoteGenerationFence
        expected=NativeQuoteGenerationFence.deadline_digest(row[o.c.identity],row[o.c.digest],identity.action_key,
            attempt_id,row[o.c.native_quote_deadline])
        if row[o.c.native_quote_deadline_digest]!=expected:return False
        from .us_runner_quote_refresh import effective_quote
        refreshed={c.name:row[c] for c in f.c} if row[f.c.attempt_id] is not None else None
        effective=effective_quote(conn,identity=identity,original=(matched[2],deadline),
            events=events,original_data=proof,row=refreshed)
        if effective is None or not effective[0].event.observed_at<=now<=effective[1]:return False
        physical=dict(market="US",account=identity.account_id,symbol=symbol)
        if not runner_no_other_orders(conn,g,physical,exclude_attempt=attempt_id):return False
        prior=read_runner_stages(conn,g,scope=scope,symbol=symbol,cycle=identity.lifecycle_id,
            native_lifecycle=proof["native_lifecycle"],portfolio_epoch=proof["portfolio_epoch"],
            contract_sha=identity.action_instance,outcomes=o,events=e,exclude_action_key=identity.action_key)
        if not (prior.digest==proof["stage_digest"] and stage_eligible(prior,proof["stage"])):return False
        return effective if return_quote else True
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
