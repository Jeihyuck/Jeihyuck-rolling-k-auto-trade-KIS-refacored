"""Validation-only bounded KR typed reader projection, never order authority.

One invocation, original caller writer/custody lock, same isolated connection.
The legacy verifier remains the sole checker of all proof/identity/economics.
No cross-transaction cache, no modification to the real source or schema.
"""
import sqlalchemy as sa
from trader.settlement.schema import applications,evidence


class KRReadProjection:
    def __init__(self,c,*,runtime,enrollment,enrollment_key,identity,receipt_digest):
        g=runtime._gateway;cash=runtime._cash_gate
        if c.engine is not g.engine or identity.market!="KR":
            raise ValueError("isolated KR reader only")
        self.c=c;self.rows={}
        en=enrollment;out=runtime._buy.outcomes;ev=runtime._inbox.events
        r=cash.reserved;a=g.actions;t=g.attempts;rr=g.receipts;k=g.ack_bindings
        j=g.dispatch_journal;refresh=cash.cash_refreshes
        other=t.alias("tp1_other_original_attempt")
        pending=rr.alias("tp1_pending_original_receipt")
        cancel=g.cancel_proofs.alias("tp1_terminal_cancel")
        other_exists=sa.exists(sa.select(sa.literal(1)).where(other.c.action_key==identity.action_key,
                         other.c.attempt_id!=en.c.attempt_id)).correlate(en).label("projection_other_attempt")
        pending_exists=sa.exists(sa.select(sa.literal(1)).where(pending.c.attempt_id==en.c.attempt_id,
                         pending.c.state.in_(("PENDING","CONFLICT")))).correlate(en).label("projection_pending")
        cancel_exists=sa.exists(sa.select(sa.literal(1)).where(cancel.c.attempt_id==en.c.attempt_id)
                         ).correlate(en).label("projection_cancelled")
        source=(en.outerjoin(out,out.c.attempt_id==en.c.attempt_id)
            .outerjoin(ev,ev.c.identity==out.c.identity)
            .outerjoin(r,r.c.attempt_id==en.c.attempt_id)
            .outerjoin(a,a.c.action_key==identity.action_key)
            .outerjoin(t,t.c.attempt_id==en.c.attempt_id)
            .outerjoin(rr,rr.c.digest==receipt_digest if receipt_digest is not None else sa.false())
            .outerjoin(k,k.c.attempt_id==en.c.attempt_id)
            .outerjoin(j,j.c.attempt_id==en.c.attempt_id)
            .outerjoin(refresh,refresh.c.attempt_id==en.c.attempt_id))
        tables=(en,out,ev,r,a,t,rr,k,j,refresh)
        row=c.execute(sa.select(*tables,other_exists,pending_exists,cancel_exists).select_from(source)
                      .where(g._where(en,enrollment_key)).limit(2)).mappings().one_or_none()
        self.other_attempt=self.pending=self.cancelled=True
        if row is not None:
            self.other_attempt=row[other_exists]
            self.pending=row[pending_exists]
            self.cancelled=row[cancel_exists]
            if not all(type(v) is bool for v in (self.other_attempt,self.pending,self.cancelled)):
                raise ValueError("exact projected presence flags")
        for table in tables:self.rows[table]=self._table_row(row,table)

    @staticmethod
    def _table_row(row,table):
        if row is None or any(row[c] is None for c in table.primary_key.columns):return None
        return {c.name:row[c] for c in table.columns}

    def one(self,table,where):
        if table not in self.rows:raise ValueError("unexpected projected lookup")
        row=self.rows[table]
        if row is None or any(row[k]!=v for k,v in where.items()):return None
        return row

    def read_economics(self,econ,evid):
        # Both exact verifier-derived keys; never pick evidence via a corrupt
        # application pointer, and do not let a missing app hide authentication.
        source=applications.outerjoin(evidence,evidence.c.evidence_id==evid)
        row=self.c.execute(sa.select(applications,evidence).select_from(source)
              .where(applications.c.settlement_key==econ).limit(2)).mappings().one_or_none()
        self.rows[applications]=self._table_row(row,applications)
        self.rows[evidence]=self._table_row(row,evidence)
