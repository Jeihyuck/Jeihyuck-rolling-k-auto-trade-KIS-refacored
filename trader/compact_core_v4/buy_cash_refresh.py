"""Isolated exact full-BUY cash release. Never infer terminality from balance.

Fresh cash evidence is a synthetic independent account adapter contract:
spendable after the confirmed debit and fees, before local outstanding
reservations. No KIS access; unresolved reservations remain fully charged.
"""
from dataclasses import dataclass,asdict
from decimal import Decimal
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from .buy_ack_inbox import IsolatedBuyAckInbox
from .buy_cash_gate import _micros
from .settlement_inbox import _digest


@dataclass(frozen=True)
class TerminalBuyCashProof:
    previous_snapshot_id:str
    snapshot_id:str
    revision:int
    writer_term:int
    broker_order_no:str
    exchange:str
    currency:str
    debit:Decimal
    fee:Decimal
    spendable:Decimal
    source_digest:str
    authoritative:bool
    spendable_after_debit_before_local_reserves:bool


class IsolatedBuyCashRefresh(IsolatedBuyAckInbox):
    def refresh(self,*,identity,symbol,attempt_id,proof):
        if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or not isinstance(proof,TerminalBuyCashProof) or proof.authoritative is not True
                or proof.spendable_after_debit_before_local_reserves is not True
                or proof.currency!=("KRW" if identity.market=="KR" else "USD")
                or type(proof.revision) is not int or proof.revision<0 or type(proof.writer_term) is not int
                or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,proof.previous_snapshot_id,proof.snapshot_id,proof.source_digest,proof.broker_order_no,proof.exchange))
                or proof.previous_snapshot_id==proof.snapshot_id):
            return "CASH_REFRESH_EVIDENCE_UNPROVEN"
        try: debit,fee,spendable=(_micros(x,proof.currency) for x in (proof.debit,proof.fee,proof.spendable))
        except ValueError:return "CASH_REFRESH_AMOUNT_UNPROVEN"
        digest=_digest(dict(action=identity.action_key,symbol=symbol,attempt_id=attempt_id,proof={k:str(v) if isinstance(v,Decimal) else v for k,v in asdict(proof).items()}))
        with self.engine.begin() as c:
            physical,r,custody,cash=self._lock(c,identity,symbol,attempt_id)
            key={k:v for k,v in physical.items() if k!="symbol"}
            writer=c.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,key))).mappings().one()
            if writer["term"]!=proof.writer_term:return "CASH_REFRESH_WRITER_STALE"
            journal=self.buy.cash_refreshes
            old=c.execute(sa.select(journal).where(journal.c.attempt_id==attempt_id)).mappings().one_or_none()
            if old is not None:
                return "CASH_REFRESH_ALREADY_APPLIED" if old["proof_digest"]==digest and r["terminal"] else "CASH_REFRESH_TERMINAL_CONFLICT"
            if (cash["snapshot_id"]!=proof.previous_snapshot_id or cash["revision"]!=proof.revision
                    or cash["currency"]!=proof.currency):return "CASH_REFRESH_REVISION_STALE"
            if r["terminal"] or r["filled_qty"]!=r["qty"] or debit!=r["filled_cost_micros"] or fee>r["fee_micros"]:
                return "CASH_REFRESH_FULL_FILL_OR_DEBIT_UNPROVEN"
            if c.execute(sa.select(journal.c.attempt_id).where(self.g._where(journal,key),sa.or_(journal.c.snapshot_id==proof.snapshot_id,journal.c.previous_snapshot_id==proof.snapshot_id))).first():
                return "CASH_REFRESH_SNAPSHOT_REUSED"
            if c.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,key),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
                return "CASH_REFRESH_PENDING_ACCOUNT_RECEIPT"
            if c.execute(sa.select(self.g.custody.c.symbol).where(self.g._where(self.g.custody,key),self.g.custody.c.uncertain.is_(True),sa.or_(self.g.custody.c.uncertain_reason.is_(None),self.g.custody.c.uncertain_reason.notin_(("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY")))).limit(1)).first():
                return "CASH_REFRESH_UNRESOLVED_CUSTODY"
            ack=c.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==attempt_id)).mappings().one_or_none()
            a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==identity.action_key)).mappings().one_or_none()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt_id)).mappings().one_or_none()
            if (ack is None or any(ack[k]!=v for k,v in {**physical,"side":"BUY","trade_date":identity.trade_date,"exchange":proof.exchange,"broker_order_no":proof.broker_order_no,"client_key":r["client_key"]}.items())
                    or a is None or a["action_state"]!="SATISFIED" or a["remaining_target_qty"]!=0 or a["target_qty"]!=r["qty"] or a["active_attempt_id"] is not None or a["cumulative_filled_qty"]!=r["qty"]
                    or t is None or t["action_key"]!=identity.action_key or t["attempt_state"]!="FILLED" or not t["authoritative"]
                    or t["client_order_key"]!=r["client_key"] or t["requested_qty"]!=r["qty"] or t["cumulative_filled_qty"]!=r["qty"]):
                return "CASH_REFRESH_NATIVE_TERMINAL_UNPROVEN"
            where=dict(env="practice",market=identity.market,account_scope=identity.account_id,trading_epoch_id=identity.trading_epoch_id,
                       strategy_owner=identity.strategy_owner,position_cycle_id=identity.lifecycle_id,client_order_key=r["client_key"],
                       broker_trade_date=identity.trade_date,exchange=proof.exchange,side="BUY",currency=proof.currency,requested_qty=r["qty"])
            rows=c.execute(sa.select(applications).where(self.g._where(applications,where))).mappings().all()
            if len(rows)!=1:return "CASH_REFRESH_LEDGER_UNPROVEN"
            ledger=rows[0]
            if ledger["applied_qty"]!=r["qty"] or ledger["priced_qty"]!=r["qty"] or _micros(ledger["applied_notional"],proof.currency)!=debit:
                return "CASH_REFRESH_LEDGER_UNPROVEN"
            e=c.execute(sa.select(evidence).where(evidence.c.evidence_id==ledger["last_evidence_id"])).mappings().one_or_none()
            if (e is None or e["broker_order_no"]!=proof.broker_order_no or e["settlement_key"]!=ledger["settlement_key"]
                    or e["side"]!="BUY" or e["confirmed_cumulative_qty"]!=r["qty"] or e["evidence_type"]!="KIS_ORDER_CUMULATIVE_ACTUAL"):
                return "CASH_REFRESH_LEDGER_UNPROVEN"
            c.execute(journal.insert().values(**key,attempt_id=attempt_id,snapshot_id=proof.snapshot_id,previous_snapshot_id=proof.previous_snapshot_id,proof_digest=digest))
            c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id==attempt_id).values(terminal=True))
            c.execute(self.buy.cash.update().where(self.g._where(self.buy.cash,key)).values(snapshot_id=proof.snapshot_id,spendable_micros=spendable,uncertain=False,revision=cash["revision"]+1))
        return "CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY"
