"""S09 initial BUY cumulative settlement using existing native atomic kernel.

A confirmed original synthetic broker ACK and actual cumulative fill evidence
are required. The economic quantity and cost, native claim and custody/cash
fences commit together. Cash reservation remains charged until independent
terminal cash evidence, including fees. No broker or operating DB access.
"""
from dataclasses import asdict
from datetime import date
from decimal import Decimal
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict,SettlementObservation,settle_atomic
from .buy_ack_inbox import IsolatedBuyAckInbox
from .buy_cash_gate import _micros, MAX_MICROS
from .settlement_inbox import _digest


class IsolatedBuySettlementInbox(IsolatedBuyAckInbox):
    def _check(self,c,identity,symbol,attempt_id,obs):
        physical,r,custody,cash=self._lock(c,identity,symbol,attempt_id)
        ack=c.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==attempt_id)).mappings().one_or_none()
        if (ack is None or ack["side"]!="BUY" or ack["symbol"]!=symbol or obs.env!="practice"
                or obs.market!=identity.market or obs.account_scope!=identity.account_id
                or obs.trading_epoch_id!=identity.trading_epoch_id or obs.strategy_owner!=identity.strategy_owner
                or obs.position_cycle_id!=identity.lifecycle_id or obs.client_order_key!=r["client_key"]
                or obs.broker_trade_date!=identity.trade_date or obs.exchange!=ack["exchange"]
                or obs.broker_order_no!=ack["broker_order_no"] or obs.side!="BUY" or obs.currency!=r["currency"]
                or obs.requested_qty!=r["qty"] or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
                or not 0<obs.cumulative_qty<=obs.requested_qty or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or obs.execution_price is None):raise SettlementConflict("BUY_FILL_ACK_OR_SCOPE_UNPROVEN")
        # The cumulative broker average may be fractional KRW; only the total
        # cost must be exact in currency units. Never round an unproven total.
        numerator,denominator=obs.execution_price.as_integer_ratio()
        total,remainder=divmod(numerator*obs.cumulative_qty*1_000_000,denominator)
        if remainder or total>MAX_MICROS or (r["currency"]=="KRW" and total%1_000_000):
            raise SettlementConflict("BUY_FILL_COST_UNPROVEN")
        if total<=0 or total>r["price_micros"]*obs.cumulative_qty:
            raise SettlementConflict("BUY_FILL_EXCEEDS_LIMIT")
        return physical,r,custody,cash,total

    def receive(self,*,identity,symbol,attempt_id,observation,authoritative_fill):
        if (authoritative_fill is not True or not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or type(identity.trade_date) is not date or not isinstance(observation,SettlementObservation)):
            raise SettlementConflict("BUY_FILL_PROVENANCE_UNPROVEN")
        i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
        o=asdict(observation);o["broker_trade_date"]=observation.broker_trade_date.isoformat();o["execution_price"]=str(observation.execution_price)
        body=dict(identity=i,symbol=symbol,attempt_id=attempt_id,observation=o);digest=_digest(body)
        with self.engine.begin() as c:
            physical,res,custody,cash,total=self._check(c,identity,symbol,attempt_id,observation)
            old=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one_or_none()
            if old is None:
                # A new authoritative fill contradicts an already released
                # terminal reservation. Persist the observation and fence cash
                # immediately, before another symbol can spend stale funds.
                conflict=res["terminal"] and (observation.cumulative_qty>res["filled_qty"]
                    or (observation.cumulative_qty==res["filled_qty"] and total!=res["filled_cost_micros"]))
                c.execute(self.g.receipts.insert().values(**physical,attempt_id=attempt_id,digest=digest,body=body,state="CONFLICT" if conflict else "PENDING"))
                if conflict:
                    key={k:v for k,v in physical.items() if k!="symbol"}
                    c.execute(self.buy.cash.update().where(self.g._where(self.buy.cash,key)).values(uncertain=True,revision=cash["revision"]+1))
                    c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="BUY_TERMINAL_FILL_CONFLICT",revision=custody["revision"]+1))
            elif old["body"]!=body:raise SettlementConflict("BUY_RECEIPT_DIGEST_CONFLICT")
        return digest

    def drain(self,digest):
        with self.engine.connect() as c:r=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one()
        body=r["body"]
        if _digest(body)!=digest or body["observation"]["side"]!="BUY":raise SettlementConflict("BUY_RECEIPT_IDENTITY_UNPROVEN")
        i=dict(body["identity"]);i["trade_date"]=date.fromisoformat(i["trade_date"]);ident=SemanticActionIdentity(**i)
        o=dict(body["observation"]);o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"]);o["execution_price"]=Decimal(o["execution_price"]);obs=SettlementObservation(**o)
        attempt,symbol=body["attempt_id"],body["symbol"]
        if any(r[k]!=v for k,v in dict(market=ident.market,account=ident.account_id,symbol=symbol,attempt_id=attempt).items()):
            raise SettlementConflict("BUY_RECEIPT_SCOPE_CONFLICT")
        if r["state"]!="PENDING":return r["state"]
        def apply(c,observation,decision):
            physical,res,custody,cash,total=self._check(c,ident,symbol,attempt,observation)
            try:delta=_micros(decision.notional_delta,res["currency"])
            except ValueError as exc:raise SettlementConflict("BUY_FILL_DELTA_COST_UNPROVEN") from exc
            if (res["filled_qty"]+decision.qty_delta!=observation.cumulative_qty
                    or res["filled_cost_micros"]+delta!=total or delta>decision.qty_delta*res["price_micros"]
                    or (decision.qty_delta>0 and delta<=0) or (res["terminal"] and decision.qty_delta)):
                raise SettlementConflict("BUY_FILL_DELTA_CONFLICT")
            if decision.qty_delta==0:return
            full=observation.cumulative_qty==res["qty"]
            snap=self.g.claims.record_observation(ident,attempt_id=attempt,state="FILLED" if full else "PARTIALLY_FILLED",cumulative_filled_qty=observation.cumulative_qty,authoritative=True,_conn=c)
            if snap.cumulative_filled_qty!=observation.cumulative_qty or (full and snap.active_attempt_id is not None):
                raise SettlementConflict("BUY_NATIVE_CLAIM_DELTA_CONFLICT")
            c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id==attempt).values(filled_qty=observation.cumulative_qty,filled_cost_micros=total))
            reason=(custody["uncertain_reason"] or "UNCLASSIFIED_CUSTODY_FENCE") if custody["uncertain"] else "FILL_REQUIRES_FRESH_CUSTODY"
            c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(holding=custody["holding"]+decision.qty_delta,uncertain=True,uncertain_reason=reason,revision=custody["revision"]+1))
            key={k:v for k,v in physical.items() if k!="symbol"}
            # Do not treat a cash reservation or theoretical cost as a broker
            # spendable balance. A subsequent verified refresh can release it.
            c.execute(self.buy.cash.update().where(self.g._where(self.buy.cash,key)).values(uncertain=True,revision=cash["revision"]+1))
        settle_atomic(self.engine,obs,apply)
        with self.engine.begin() as c:
            self._check(c,ident,symbol,attempt,obs)
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==digest,self.g.receipts.c.state=="PENDING").values(state="APPLIED"))
        return "APPLIED"
