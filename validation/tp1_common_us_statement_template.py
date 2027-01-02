"""Validation-only exact fresh native SQL statement template.

One original writer/custody proof boundary, one connection/transaction. Holds
only SQL expression shapes, never native rows, source/seed values, decisions,
or verification results. Every invocation executes all original reads fresh.
"""
from dataclasses import dataclass
import sqlalchemy as sa
from trader.compact_core_v4.original_ack_identity import original_ack_aliases
from trader.settlement.schema import applications,evidence

EN_KEYS=("market","account","owner","cycle")
TARGET_KEYS=EN_KEYS+("stage",)

def _tables(runtime,en,target):
    g=runtime._gateway;cash=runtime._cash_gate
    return (en,runtime._buy.outcomes,runtime._inbox.events,cash.reserved,g.actions,g.attempts,
        g.receipts,g.ack_bindings,g.dispatch_journal,cash.cash_refreshes,applications,evidence,target)

def _bind(col,name):
    return sa.bindparam(name,type_=col.type)

def _where_keys(tab,prefix,keys):
    return sa.and_(*(tab.c[k]==_bind(tab.c[k],prefix+k) for k in keys))

def _payload(en_key,target_key):
    if (type(en_key) is not dict or set(en_key)!=set(EN_KEYS) or type(target_key) is not dict or set(target_key)!=set(TARGET_KEYS)
        or any(v is None for v in tuple(en_key.values())+tuple(target_key.values()))):
        raise ValueError("exact fixture SQL key shape")
    return {**{"en_"+k:en_key[k] for k in EN_KEYS},**{"target_"+k:target_key[k] for k in TARGET_KEYS}}

@dataclass(frozen=True)
class USNativeStatementTemplate:
    connection:object
    root_transaction:object
    nested_transaction:object
    runtime:object
    gateway:object
    cash_gate:object
    enrollment_table:object
    target_table:object
    source_tables:tuple
    first:object
    tables:tuple
    flags:tuple
    target_seed_statement:object
    receipt_seed_statement:object
    projection_statement:object

    @classmethod
    def build(cls,c,*,runtime,enrollment_table,target_table):
        g=runtime._gateway
        if c.engine is not g.engine or not c.in_transaction() or c.get_transaction() is None:
            raise ValueError("exact original isolated writer transaction")
        base=_tables(runtime,enrollment_table,target_table)
        en,out,ev,r,a,t,rr,k,j,refresh,app,evid,target=base
        first=ev.alias("us_tp1_original_first_target_event")
        other=t.alias("us_tp1_other_buy_attempt");pending=rr.alias("us_tp1_pending_buy_receipt")
        cancel=g.cancel_proofs.alias("us_tp1_buy_cancel");peer=k.alias("us_tp1_original_ack_peer")
        action=_bind(a.c.action_key,"action_key")
        other_exists=sa.exists(sa.select(sa.literal(1)).where(other.c.action_key==action,
            other.c.attempt_id!=en.c.attempt_id)).correlate(en).label("projection_other_attempt")
        pending_exists=sa.exists(sa.select(sa.literal(1)).where(pending.c.attempt_id==en.c.attempt_id,
            pending.c.state.in_(("PENDING","CONFLICT")))).correlate(en).label("projection_pending")
        cancel_exists=sa.exists(sa.select(sa.literal(1)).where(cancel.c.attempt_id==en.c.attempt_id)
            ).correlate(en).label("projection_cancelled")
        # Exactly original positive ASCII numeric alias predicate only if
        # enabled by original seed. No numeric casts/substring comparisons.
        alias_filter=sa.and_(*(peer.c[key]==_bind(peer.c[key],"alias_"+key)
            for key in ("market","account","trade_date","exchange")),
            peer.c.broker_order_no.in_(sa.bindparam("alias_numbers",expanding=True,type_=peer.c.broker_order_no.type)))
        peer_query=sa.exists(sa.select(sa.literal(1)).where(
            peer.c.attempt_id!=en.c.attempt_id,alias_filter)).correlate(en)
        peer_exists=sa.and_(sa.bindparam("alias_enabled",type_=sa.Boolean()),peer_query).label("projection_alias_conflict")
        target_filter=_where_keys(target,"target_",TARGET_KEYS)
        en_filter=_where_keys(en,"en_",EN_KEYS)
        rd=_bind(rr.c.digest,"receipt_digest")
        source=(en.outerjoin(out,out.c.attempt_id==en.c.attempt_id)
            .outerjoin(ev,ev.c.identity==out.c.identity)
            .outerjoin(r,r.c.attempt_id==en.c.attempt_id)
            .outerjoin(a,a.c.action_key==action)
            .outerjoin(t,t.c.attempt_id==en.c.attempt_id)
            .outerjoin(rr,rr.c.digest==rd)
            .outerjoin(k,k.c.attempt_id==en.c.attempt_id)
            .outerjoin(j,j.c.attempt_id==en.c.attempt_id)
            .outerjoin(refresh,refresh.c.attempt_id==en.c.attempt_id)
            .outerjoin(app,app.c.settlement_key==_bind(app.c.settlement_key,"settlement_key"))
            .outerjoin(evid,evid.c.evidence_id==_bind(evid.c.evidence_id,"evidence_id"))
            .outerjoin(target,target_filter)
            .outerjoin(first,first.c.identity==_bind(first.c.identity,"first_event_id")))
        tables=base+(first,)
        flags=(other_exists,pending_exists,cancel_exists,peer_exists)
        stmt=sa.select(*tables,*flags).select_from(source).where(en_filter).limit(2)
        return cls(c,c.get_transaction(),c.get_nested_transaction(),runtime,g,runtime._cash_gate,enrollment_table,target_table,
            base+(g.cancel_proofs,),first,tables,flags,sa.select(target.c.body).where(target_filter),
            sa.select(rr.c.body).where(rr.c.digest==rd),stmt)

    def validate(self,c,*,runtime,enrollment_table,target_table):
        g=runtime._gateway
        current=_tables(runtime,enrollment_table,target_table)+(g.cancel_proofs,)
        if (self.connection is not c or c.engine is not g.engine or not c.in_transaction()
            or self.root_transaction is not c.get_transaction() or self.nested_transaction is not c.get_nested_transaction()
            or self.runtime is not runtime or self.gateway is not g or self.cash_gate is not runtime._cash_gate
            or self.enrollment_table is not enrollment_table or self.target_table is not target_table
            or len(current)!=len(self.source_tables) or any(x is not y for x,y in zip(current,self.source_tables))):
            raise ValueError("same original isolated template transaction/tables only")

    def raw_target(self,c,*,enrollment_key,target_key):
        p=_payload(enrollment_key,target_key)
        return c.execute(self.target_seed_statement,{k:v for k,v in p.items() if k.startswith("target_")}).scalar_one_or_none()

    def raw_receipt(self,c,receipt_digest):
        return c.execute(self.receipt_seed_statement,dict(receipt_digest=receipt_digest)).scalar_one_or_none()

    def parameters(self,*,enrollment_key,target_key,identity,receipt_digest,keys,target_event_seed):
        p=_payload(enrollment_key,target_key)
        alias=keys[2] if keys is not None else None
        numbers=original_ack_aliases(alias["market"],alias["broker_order_no"]) if alias is not None else ()
        enabled=len(numbers)>1
        # A typed bind of NULL yields no match on the original non-null
        # primary key, exactly the original ON false missing-seed branch.
        return dict(**p,action_key=identity.action_key,receipt_digest=receipt_digest,
            settlement_key=keys[0] if keys is not None else None,evidence_id=keys[1] if keys is not None else None,
            first_event_id=target_event_seed,alias_enabled=enabled,alias_numbers=tuple(numbers) if enabled else (),
            **{"alias_"+k:alias[k] if enabled else None for k in ("market","account","trade_date","exchange")})
