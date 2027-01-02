"""Validation-only KR typed projection with one verified data snapshot.

Terminal first read is solely an untrusted receipt key seed. All returned
proof/lineage/economics derive from the single subsequent rooted projection;
the original verifier recomputes receipt and economic keys. No terminal
columns loaded for commitment-only audit. No order permission, same isolated
caller connection and writer/custody lock.
"""
from datetime import date
from decimal import Decimal
import sqlalchemy as sa
from trader.settlement.core import ExactKRCumulativeBuyObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence


class KRReadProjection:
    def seed_keys(self,rr,receipt_digest):
        # This seed does not certify anything and no proof fields are returned
        # from it. Missing/malformed seed remains unavailable, never authorized.
        try:
            raw=self.c.execute(sa.select(rr.c.body).where(rr.c.digest==receipt_digest)).scalar_one_or_none()
            obs=dict(raw["observation"])
            obs["broker_trade_date"]=date.fromisoformat(obs["broker_trade_date"])
            obs["execution_price"]=Decimal(obs["execution_price"])
            obs["cumulative_notional"]=Decimal(obs["cumulative_notional"])
            v=ExactKRCumulativeBuyObservation(**obs)
            return canonical_settlement_key(v),_evidence_id(v)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
            return None

    def __init__(self,c,*,runtime,enrollment,enrollment_key,identity,receipt_digest):
        g=runtime._gateway;cash=runtime._cash_gate
        if c.engine is not g.engine or identity.market!="KR":
            raise ValueError("isolated KR reader only")
        self.c=c;self.rows={}
        en=enrollment;out=runtime._buy.outcomes;ev=runtime._inbox.events
        r=cash.reserved;a=g.actions;t=g.attempts;rr=g.receipts;k=g.ack_bindings
        j=g.dispatch_journal;refresh=cash.cash_refreshes
        terminal=receipt_digest is not None
        self.keys=self.seed_keys(rr,receipt_digest) if terminal else None
        other=t.alias("tp1_other_original_attempt")
        other_exists=sa.exists(sa.select(sa.literal(1)).where(other.c.action_key==identity.action_key,
                         other.c.attempt_id!=en.c.attempt_id)).correlate(en).label("projection_other_attempt")
        source=(en.outerjoin(out,out.c.attempt_id==en.c.attempt_id)
            .outerjoin(ev,ev.c.identity==out.c.identity)
            .outerjoin(r,r.c.attempt_id==en.c.attempt_id)
            .outerjoin(a,a.c.action_key==identity.action_key)
            .outerjoin(t,t.c.attempt_id==en.c.attempt_id))
        tables=(en,out,ev,r,a,t);flags=(other_exists,)
        if terminal:
            pending=rr.alias("tp1_pending_original_receipt")
            cancel=g.cancel_proofs.alias("tp1_terminal_cancel")
            pending_exists=sa.exists(sa.select(sa.literal(1)).where(pending.c.attempt_id==en.c.attempt_id,
                             pending.c.state.in_(("PENDING","CONFLICT")))).correlate(en).label("projection_pending")
            cancel_exists=sa.exists(sa.select(sa.literal(1)).where(cancel.c.attempt_id==en.c.attempt_id)
                             ).correlate(en).label("projection_cancelled")
            source=(source.outerjoin(rr,rr.c.digest==receipt_digest)
                .outerjoin(k,k.c.attempt_id==en.c.attempt_id)
                .outerjoin(j,j.c.attempt_id==en.c.attempt_id)
                .outerjoin(refresh,refresh.c.attempt_id==en.c.attempt_id)
                .outerjoin(applications,applications.c.settlement_key==self.keys[0] if self.keys is not None else sa.false())
                .outerjoin(evidence,evidence.c.evidence_id==self.keys[1] if self.keys is not None else sa.false()))
            tables+=(rr,k,j,refresh,applications,evidence);flags+=(pending_exists,cancel_exists)
        # Everything used in the result INCLUDING receipt/economics comes from
        # this single statement. The receipt seed only names the lookup keys.
        row=c.execute(sa.select(*tables,*flags).select_from(source)
                      .where(g._where(en,enrollment_key)).limit(2)).mappings().one_or_none()
        self.other_attempt=self.pending=self.cancelled=True
        if row is not None:
            self.other_attempt=row[other_exists]
            if terminal:self.pending=row[pending_exists];self.cancelled=row[cancel_exists]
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
        # Derived again by the untouched original verifier from the verified
        # second receipt. Seed drift must fail closed rather than mixing reads.
        if self.keys!=(econ,evid):raise ValueError("receipt key seed drift")
