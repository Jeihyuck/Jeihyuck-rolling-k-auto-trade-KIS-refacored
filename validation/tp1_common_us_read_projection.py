"""Validation-only US typed-original BUY one-statement proof snapshot.

Receipt seed supplies only settlement and original ACK alias lookup keys.
All source proof data (including receipt/terminal flags/ACK peer) derives
from one subsequent statement. No mutation, live KIS auth, or permission.
"""
from datetime import date
from decimal import Decimal
import json
import sqlalchemy as sa
from trader.compact_core_v4.original_ack_identity import original_ack_aliases,original_ack_filter
from trader.settlement.core import SettlementObservation,SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from tp1_common_locked_continuation import _primitive
from tp1_common_orderless_continuation import digest


def _seed(obs):
    alias=dict(market=obs.market,account=obs.account_scope,trade_date=obs.broker_trade_date,
        exchange=obs.exchange,broker_order_no=obs.broker_order_no)
    return canonical_settlement_key(obs),_evidence_id(obs),alias


class USNativeReadProjection:
    """Exact single US BUY terminal audit source, same fixture writer connection."""
    def __init__(self,c,*,runtime,enrollment_table,enrollment_key,identity,symbol,receipt_digest,target_table,target_key,_template=None):
        g=runtime._gateway;cash=runtime._cash_gate
        if c.engine is not g.engine or not c.in_transaction() or identity.market!="US" or identity.strategy_owner!="US_STANDARD" or not receipt_digest:
            raise ValueError("isolated US terminal reader only")
        self.c=c;self.runtime=runtime;self.enrollment_table=enrollment_table
        self.enrollment_key=dict(enrollment_key);self.identity=identity;self.symbol=symbol
        self.receipt_digest=receipt_digest;self.rows={}
        self.target_table=target_table;self.target_key=dict(target_key)
        self.target_event_seed=None
        self._template=_template
        if _template is not None:
            from tp1_common_us_statement_template import USNativeStatementTemplate
            if type(_template) is not USNativeStatementTemplate:raise ValueError("exact validation statement template")
            _template.validate(c,runtime=runtime,enrollment_table=enrollment_table,target_table=target_table)
        # Target event ID is another non-authorizing lookup seed. Original
        # target body and decision event come only from the rooted snapshot.
        try:
            raw_target=(_template.raw_target(c,enrollment_key=enrollment_key,target_key=target_key) if _template is not None else
                c.execute(sa.select(target_table.c.body).where(g._where(target_table,target_key))).scalar_one_or_none())
            target_body=json.loads(raw_target)
            first_id=target_body["event_id"]
            if type(first_id) is str and len(first_id)==64:self.target_event_seed=first_id
        except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError):
            pass
        en=enrollment_table;out=runtime._buy.outcomes;ev=runtime._inbox.events
        r=cash.reserved;a=g.actions;t=g.attempts;rr=g.receipts;k=g.ack_bindings
        j=g.dispatch_journal;refresh=cash.cash_refreshes
        first=_template.first if _template is not None else ev.alias("us_tp1_original_first_target_event")
        self.target_event_table=first;self.inbox_events=ev
        try:
            raw=(_template.raw_receipt(c,receipt_digest) if _template is not None else
                c.execute(sa.select(rr.c.body).where(rr.c.digest==receipt_digest)).scalar_one_or_none())
            data=dict(raw["observation"]);data["broker_trade_date"]=date.fromisoformat(data["broker_trade_date"])
            data["execution_price"]=Decimal(data["execution_price"])
            self.keys=_seed(SettlementObservation(**data))
        except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError):
            self.keys=None
        if _template is not None:
            # No cached seeds, rows or verdict. Revalidation uses the same
            # immutable statement graph but current independently read params.
            tables=_template.tables;flags=_template.flags
            params=_template.parameters(enrollment_key=enrollment_key,target_key=target_key,identity=identity,
                receipt_digest=receipt_digest,keys=self.keys,target_event_seed=self.target_event_seed)
            rows=self._rows(c,_template.projection_statement,params=params)
        else:
            other=t.alias("us_tp1_other_buy_attempt")
            pending=rr.alias("us_tp1_pending_buy_receipt")
            cancel=g.cancel_proofs.alias("us_tp1_buy_cancel")
            peer=k.alias("us_tp1_original_ack_peer")
            other_exists=sa.exists(sa.select(sa.literal(1)).where(other.c.action_key==identity.action_key,
                other.c.attempt_id!=en.c.attempt_id)).correlate(en).label("projection_other_attempt")
            pending_exists=sa.exists(sa.select(sa.literal(1)).where(pending.c.attempt_id==en.c.attempt_id,
                pending.c.state.in_(("PENDING","CONFLICT")))).correlate(en).label("projection_pending")
            cancel_exists=sa.exists(sa.select(sa.literal(1)).where(cancel.c.attempt_id==en.c.attempt_id)
                ).correlate(en).label("projection_cancelled")
            alias=self.keys[2] if self.keys is not None else None
            if alias is not None and len(original_ack_aliases(alias["market"],alias["broker_order_no"]))>1:
                peer_exists=sa.exists(sa.select(sa.literal(1)).where(peer.c.attempt_id!=en.c.attempt_id,
                    original_ack_filter(peer,alias))).correlate(en).label("projection_alias_conflict")
            else:peer_exists=sa.false().label("projection_alias_conflict")
            source=(en.outerjoin(out,out.c.attempt_id==en.c.attempt_id)
                .outerjoin(ev,ev.c.identity==out.c.identity)
                .outerjoin(r,r.c.attempt_id==en.c.attempt_id)
                .outerjoin(a,a.c.action_key==identity.action_key)
                .outerjoin(t,t.c.attempt_id==en.c.attempt_id)
                .outerjoin(rr,rr.c.digest==receipt_digest)
                .outerjoin(k,k.c.attempt_id==en.c.attempt_id)
                .outerjoin(j,j.c.attempt_id==en.c.attempt_id)
                .outerjoin(refresh,refresh.c.attempt_id==en.c.attempt_id)
                .outerjoin(applications,applications.c.settlement_key==self.keys[0] if self.keys is not None else sa.false())
                .outerjoin(evidence,evidence.c.evidence_id==self.keys[1] if self.keys is not None else sa.false())
                .outerjoin(target_table,g._where(target_table,target_key))
                .outerjoin(first,first.c.identity==self.target_event_seed if self.target_event_seed is not None else sa.false()))
            tables=(en,out,ev,r,a,t,rr,k,j,refresh,applications,evidence,target_table,first)
            flags=(other_exists,pending_exists,cancel_exists,peer_exists)
            rows=self._rows(c,sa.select(*tables,*flags).select_from(source)
                .where(g._where(en,enrollment_key)).limit(2))
        self.cardinality_valid=len(rows)<=1
        row=rows[0] if len(rows)==1 else None
        self.other_attempt,self.pending,self.cancelled,self.alias_conflict=(True,True,True,True) if row is None else tuple(row[f] for f in flags)
        if not all(type(v) is bool for v in (self.other_attempt,self.pending,self.cancelled,self.alias_conflict)):
            raise ValueError("exact projected presence flags")
        for table in tables:
            # SQLAlchemy Alias primary_key is ColumnSet, not the original
            # Table PrimaryKeyConstraint. This one alias is exactly the
            # original first event identity key; do not coerce other keys.
            pk=(first.c.identity,) if table is first else tuple(table.primary_key.columns)
            self.rows[table]=None if row is None or any(row[col] is None for col in pk) else {
                col.name:row[col] for col in table.columns}
        self.fingerprint=digest(_primitive(dict(keys=self.keys,rows={table.name:self.rows[table] for table in tables},
            flags=(self.other_attempt,self.pending,self.cancelled,self.alias_conflict),cardinality_valid=self.cardinality_valid,target_event_seed=self.target_event_seed)))
    @staticmethod
    def _rows(c,query,params=None):return (c.execute(query) if params is None else c.execute(query,params)).mappings().all()
    def _validate_template(self):
        if self._template is not None:
            self._template.validate(self.c,runtime=self.runtime,enrollment_table=self.enrollment_table,target_table=self.target_table)
    def matches(self,c,*,runtime,enrollment_table,enrollment_key,identity,symbol,receipt_digest):
        try:self._validate_template()
        except ValueError:return False
        return (self.cardinality_valid and self.c is c and self.runtime is runtime and self.enrollment_table is enrollment_table
            and self.enrollment_key==enrollment_key and self.identity==identity and self.symbol==symbol
            and self.receipt_digest==receipt_digest and c.in_transaction())
    def one(self,table,where):
        self._validate_template()
        if not self.cardinality_valid or table not in self.rows:raise ValueError("unexpected projected lookup")
        row=self.rows[table]
        if row is None or any(row[k]!=v for k,v in where.items()):return None
        return row
    def target_row(self,c,table,key):
        if self.c is not c or self.target_table is not table or self.target_key!=key or not c.in_transaction():
            raise ValueError("exact projected target scope")
        return self.one(table,key)
    def target_event(self,c,table,key,row,events,event_id):
        exact=self.target_row(c,table,key)
        if (events is not self.inbox_events or exact is None or dict(exact)!=dict(row)
            or type(event_id) is not str or self.target_event_seed!=event_id
            or json.loads(exact["body"]).get("event_id")!=event_id):
            raise ValueError("untrusted target event seed drift")
        return self.one(self.target_event_table,{"identity":event_id})
    def original_ack(self,table,attempt,obs):
        if self.keys!=_seed(obs):raise ValueError("receipt seed drift")
        if self.alias_conflict:raise SettlementConflict("US_ORIGINAL_ACK_ALIAS_CONFLICT")
        return self.one(table,{"attempt_id":attempt})
    def economics(self,econ,evid):
        if self.keys is None or self.keys[:2]!=(econ,evid):raise ValueError("receipt seed drift")
    def revalidate(self):
        # New independent authoritative projection. No callback here: caller
        # must make this the final action of its explicit proof boundary.
        now=type(self)(self.c,runtime=self.runtime,enrollment_table=self.enrollment_table,
            enrollment_key=self.enrollment_key,identity=self.identity,symbol=self.symbol,receipt_digest=self.receipt_digest,
            target_table=self.target_table,target_key=self.target_key,_template=self._template)
        return now.fingerprint==self.fingerprint
