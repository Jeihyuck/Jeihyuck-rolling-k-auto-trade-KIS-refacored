"""Isolated exact terminal BUY cash release. Never infer terminality from balance.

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
from .cancel_recovery import TerminalCancellationEvidence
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
    def refresh(self,*,identity,symbol,attempt_id,proof,cancellation=None,_kr_source=None,_kr_scope=None,_kr_clock=None,_kr_stage_tables=None,_us_source=None,_us_scope=None,_us_clock=None,_owned_context=None):
        if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or not isinstance(proof,TerminalBuyCashProof) or proof.authoritative is not True
                or proof.spendable_after_debit_before_local_reserves is not True
                or proof.currency!=("KRW" if identity.market=="KR" else "USD")
                or type(proof.revision) is not int or proof.revision<0 or type(proof.writer_term) is not int
                or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,proof.previous_snapshot_id,proof.snapshot_id,proof.source_digest,proof.broker_order_no,proof.exchange))
                or proof.previous_snapshot_id==proof.snapshot_id):
            return "CASH_REFRESH_EVIDENCE_UNPROVEN"
        native_us=_us_source is not None or _us_scope is not None or _us_clock is not None
        if native_us:
            from .us_buy_cash_source import source_identity_current,source_clock_current,native_us_cash_domain,native_us_cash_aliases,USBuyCashSource
            if (cancellation is not None or _kr_source is not None or not callable(_us_clock)
                    or not source_identity_current(_us_source,_us_scope,identity,proof,_us_clock())):
                return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
        owned=_owned_context is not None
        if owned:
            from .owned_terminal_buy_cash import OwnedTerminalCashCommitContext,OwnedTerminalCashSourceFenced
            if type(_owned_context) is not OwnedTerminalCashCommitContext:
                return "OWNED_TERMINAL_CASH_SOURCE_FENCED"
            owned_source=_us_source if native_us else _kr_source
            def owned_current():
                return _owned_context.current(identity=identity,symbol=symbol,attempt_id=attempt_id,
                    proof=proof,source=owned_source)
            if cancellation is not None or not owned_current():
                return "OWNED_TERMINAL_CASH_SOURCE_FENCED"
        if cancellation is not None and (not isinstance(cancellation,TerminalCancellationEvidence)
                or not cancellation.valid() or cancellation.trade_date!=identity.trade_date
                or cancellation.broker_order_no!=proof.broker_order_no or cancellation.exchange!=proof.exchange
                or cancellation.cancel_order_no==cancellation.broker_order_no):
            return "CASH_REFRESH_CANCEL_EVIDENCE_UNPROVEN"
        try: debit,fee,spendable=(_micros(x,proof.currency) for x in (proof.debit,proof.fee,proof.spendable))
        except ValueError:return "CASH_REFRESH_AMOUNT_UNPROVEN"
        body=dict(action=identity.action_key,symbol=symbol,attempt_id=attempt_id,proof={k:str(v) if isinstance(v,Decimal) else v for k,v in asdict(proof).items()})
        if native_us:body["native_us_terminal"]=native_us_cash_domain(_us_source)
        native_standard=native_us and type(_us_source) is USBuyCashSource
        if cancellation is not None:body["cancellation"]={k:v.isoformat() if k=="trade_date" else v for k,v in asdict(cancellation).items()}
        digest=_digest(body)
        with self.engine.begin() as c:
            physical,r,custody,cash=self._lock(c,identity,symbol,attempt_id)
            if owned and not owned_current():return "OWNED_TERMINAL_CASH_SOURCE_FENCED"
            key={k:v for k,v in physical.items() if k!="symbol"}
            writer=c.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,key))).mappings().one()
            if writer["term"]!=proof.writer_term:return "CASH_REFRESH_WRITER_STALE"
            if r["native_kr_order_required"]:
                if cancellation is not None or _kr_source is None or _kr_scope is None or not callable(_kr_clock):
                    return "KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
            elif _kr_source is not None:return "KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
            journal=self.buy.cash_refreshes
            old=c.execute(sa.select(journal).where(journal.c.attempt_id==attempt_id)).mappings().one_or_none()
            if old is not None:
                if native_us:
                    native_journal=self.buy.native_us_terminal_cash
                    marker=c.execute(sa.select(native_journal).where(native_journal.c.attempt_id==attempt_id)).mappings().one_or_none()
                    expected={**key,"epoch":identity.trading_epoch_id,"symbol":symbol,"action_key":identity.action_key,
                        "writer_term":proof.writer_term,"snapshot_id":proof.snapshot_id,"proof_digest":digest,
                        "source_digest":proof.source_digest}
                    if (marker is None or any(marker[x]!=v for x,v in expected.items())
                            or marker["proof_body"]!=body or _digest(marker["proof_body"])!=old["proof_digest"]
                            or not isinstance(marker["receipt_digest"],str) or len(marker["receipt_digest"])!=64
                            or any(x not in "0123456789abcdef" for x in marker["receipt_digest"])):
                        return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                    rec=self.g.receipts
                    retained=c.execute(sa.select(rec).where(rec.c.digest==marker["receipt_digest"],
                        rec.c.attempt_id==attempt_id,rec.c.market=="US",rec.c.account==identity.account_id,
                        rec.c.symbol==symbol,rec.c.state=="APPLIED")).mappings().one_or_none()
                    if retained is None or _digest(retained["body"])!=marker["receipt_digest"]:
                        return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                    from .us_buy_cash_source import verify_us_terminal_cash_source
                    ak=c.execute(sa.select(self.g.ack_bindings).where(
                        self.g.ack_bindings.c.attempt_id==attempt_id)).mappings().one_or_none()
                    original_where=dict(env="practice",market="US",account_scope=identity.account_id,
                        trading_epoch_id=identity.trading_epoch_id,strategy_owner=identity.strategy_owner,
                        position_cycle_id=identity.lifecycle_id,client_order_key=r["client_key"],
                        broker_trade_date=identity.trade_date,exchange=proof.exchange,side="BUY",
                        currency="USD",requested_qty=r["qty"])
                    replay_apps=c.execute(sa.select(applications).where(
                        self.g._where(applications,original_where))).mappings().all()
                    if ak is None or len(replay_apps)!=1:
                        return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                    replay_app=replay_apps[0]
                    replay_e=c.execute(sa.select(evidence).where(
                        evidence.c.evidence_id==replay_app["last_evidence_id"])).mappings().one_or_none()
                    from .original_ack_identity import original_ack_aliases
                    aliases=native_us_cash_aliases(_us_source,ak["broker_order_no"])
                    if (replay_e is None or not all(ak[x]==v for x,v in {**physical,
                            "side":"BUY","trade_date":identity.trade_date,"exchange":proof.exchange,
                            "client_key":r["client_key"]}.items())
                            or c.execute(sa.select(self.g.ack_bindings.c.attempt_id).where(
                                self.g._where(self.g.ack_bindings,{x:ak[x] for x in ("market","account","trade_date","exchange")}),
                                self.g.ack_bindings.c.broker_order_no.in_(aliases),
                                self.g.ack_bindings.c.attempt_id!=attempt_id)).first()
                            or not verify_us_terminal_cash_source(_us_source,scope=_us_scope,identity=identity,
                                symbol=symbol,attempt_id=attempt_id,proof=proof,now=_us_clock(),ack=ak,
                                reservation=r,ledger=replay_app,economic=replay_e,receipt=retained)):
                        return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                return "CASH_REFRESH_ALREADY_APPLIED" if old["proof_digest"]==digest and r["terminal"] else "CASH_REFRESH_TERMINAL_CONFLICT"
            if (cash["snapshot_id"]!=proof.previous_snapshot_id or cash["revision"]!=proof.revision
                    or cash["currency"]!=proof.currency):return "CASH_REFRESH_REVISION_STALE"
            filled=r["filled_qty"]
            if cancellation is not None and (cancellation.requested!=r["qty"] or cancellation.filled!=filled
                    or cancellation.client_key!=r["client_key"] or (filled==0 and (debit!=0 or fee!=0))):
                return "CASH_REFRESH_CANCEL_EVIDENCE_UNPROVEN"
            if r["terminal"] or (cancellation is None and filled!=r["qty"]) or debit!=r["filled_cost_micros"] or fee>r["fee_micros"]:
                return "CASH_REFRESH_FULL_FILL_OR_DEBIT_UNPROVEN"
            sell_journal=self.buy.sell_cash_refreshes
            if c.execute(sa.select(sell_journal.c.snapshot_id).where(self.g._where(sell_journal,key),sa.or_(
                    sell_journal.c.snapshot_id==proof.snapshot_id,sell_journal.c.previous_snapshot_id==proof.snapshot_id))).first():
                return "CASH_REFRESH_SNAPSHOT_REUSED"
            if c.execute(sa.select(journal.c.attempt_id).where(self.g._where(journal,key),sa.or_(journal.c.snapshot_id==proof.snapshot_id,journal.c.previous_snapshot_id==proof.snapshot_id))).first():
                return "CASH_REFRESH_SNAPSHOT_REUSED"
            if c.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,key),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
                return "CASH_REFRESH_PENDING_ACCOUNT_RECEIPT"
            if c.execute(sa.select(self.g.custody.c.symbol).where(self.g._where(self.g.custody,key),self.g.custody.c.uncertain.is_(True),sa.or_(self.g.custody.c.uncertain_reason.is_(None),self.g.custody.c.uncertain_reason.notin_(("FILL_REQUIRES_FRESH_CUSTODY","TERMINAL_REQUIRES_FRESH_CUSTODY")))).limit(1)).first():
                return "CASH_REFRESH_UNRESOLVED_CUSTODY"
            ack=c.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==attempt_id)).mappings().one_or_none()
            a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==identity.action_key)).mappings().one_or_none()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt_id)).mappings().one_or_none()
            from .original_ack_identity import original_ack_aliases
            ack_fields={**physical,"side":"BUY","trade_date":identity.trade_date,"exchange":proof.exchange,"client_key":r["client_key"]}
            if not native_standard:ack_fields["broker_order_no"]=proof.broker_order_no
            if (ack is None or any(ack[k]!=v for k,v in ack_fields.items())
                    or native_standard and proof.broker_order_no not in original_ack_aliases("US",ack["broker_order_no"])
                    or a is None or a["target_qty"]!=r["qty"] or a["cumulative_filled_qty"]!=filled
                    or t is None or t["action_key"]!=identity.action_key or not t["authoritative"]
                    or t["client_order_key"]!=r["client_key"] or t["requested_qty"]!=r["qty"] or t["cumulative_filled_qty"]!=filled):
                return "CASH_REFRESH_NATIVE_TERMINAL_UNPROVEN"
            if cancellation is None:
                if a["action_state"]!="SATISFIED" or a["remaining_target_qty"]!=0 or a["active_attempt_id"] is not None or t["attempt_state"]!="FILLED":
                    return "CASH_REFRESH_NATIVE_TERMINAL_UNPROVEN"
            elif (a["active_attempt_id"]!=attempt_id or a["remaining_target_qty"]!=r["qty"]-filled
                  or t["attempt_state"]!=("PARTIALLY_FILLED" if filled else "ACKED")
                  or a["action_state"]!=("PARTIALLY_SATISFIED" if filled else "IN_FLIGHT")):
                return "CASH_REFRESH_NATIVE_TERMINAL_UNPROVEN"
            where=dict(env="practice",market=identity.market,account_scope=identity.account_id,trading_epoch_id=identity.trading_epoch_id,
                       strategy_owner=identity.strategy_owner,position_cycle_id=identity.lifecycle_id,client_order_key=r["client_key"],
                       broker_trade_date=identity.trade_date,exchange=proof.exchange,side="BUY",currency=proof.currency,requested_qty=r["qty"])
            rows=c.execute(sa.select(applications).where(self.g._where(applications,where))).mappings().all()
            if filled==0:
                if rows:return "CASH_REFRESH_LEDGER_UNPROVEN"
            else:
                if len(rows)!=1:return "CASH_REFRESH_LEDGER_UNPROVEN"
                ledger=rows[0]
                if ledger["applied_qty"]!=filled or ledger["priced_qty"]!=filled or _micros(ledger["applied_notional"],proof.currency)!=debit:
                    return "CASH_REFRESH_LEDGER_UNPROVEN"
                e=c.execute(sa.select(evidence).where(evidence.c.evidence_id==ledger["last_evidence_id"])).mappings().one_or_none()
                if (e is None or (e["broker_order_no"] not in original_ack_aliases("US",ack["broker_order_no"]) if native_standard
                        else e["broker_order_no"]!=proof.broker_order_no) or e["settlement_key"]!=ledger["settlement_key"]
                        or e["side"]!="BUY" or e["confirmed_cumulative_qty"]!=filled or e["evidence_type"]!="KIS_ORDER_CUMULATIVE_ACTUAL"):
                    return "CASH_REFRESH_LEDGER_UNPROVEN"
                if identity.strategy_owner=="TQQQ_INFINITE":
                    from .tqqq_cycle_settlement import verified_tqqq_fill_state
                    if not verified_tqqq_fill_state(c,self.buy,identity=identity,res=r):return "TQQQ_CYCLE_FILL_ACCOUNTING_UNPROVEN"
                if native_us:
                    from .us_buy_cash_source import verify_us_terminal_cash_source
                    # Scope, exact durable ACK and last economic evidence identify
                    # one actual applied native receipt, not any historical fill.
                    rr=self.g.receipts
                    # Preserve original decimal spelling from the retained receipt.
                    # Exact last-evidence identity and receipt body are checked by
                    # the independent verifier; ambiguous matching rows fail closed.
                    receipt_rows=c.execute(sa.select(rr).where(rr.c.attempt_id==attempt_id,
                        rr.c.state=="APPLIED",rr.c.body["observation"]["evidence_digest"].as_string()==e["evidence_digest"])).mappings().all()
                    receipts=[x for x in receipt_rows if verify_us_terminal_cash_source(
                        _us_source,scope=_us_scope,identity=identity,symbol=symbol,attempt_id=attempt_id,
                        proof=proof,now=_us_clock(),ack=ack,reservation=r,ledger=ledger,economic=e,receipt=x)]
                    aliases=native_us_cash_aliases(_us_source,ack["broker_order_no"])
                    if len(receipts)!=1 or c.execute(sa.select(self.g.ack_bindings.c.attempt_id).where(
                            self.g._where(self.g.ack_bindings,{k:ack[k] for k in ("market","account","trade_date","exchange")}),
                            self.g.ack_bindings.c.broker_order_no.in_(aliases),
                            self.g.ack_bindings.c.attempt_id!=attempt_id)).first():
                        return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                    local={x["symbol"]:x["holding"] for x in c.execute(sa.select(self.g.custody).where(
                        self.g._where(self.g.custody,key))).mappings()}
                    remote={x.symbol:x.holding for x in _us_source.broker.holdings}
                    if any(local.get(s,0)!=remote.get(s,0) for s in set(local)|set(remote)):
                        return "US_BUY_NATIVE_CASH_CUSTODY_MISMATCH"
                if r["native_kr_order_required"]:
                    if identity.strategy_owner=="KR_INFINITE":
                        from .kr_infinite_unit_state import verified_terminal_unit
                        if not verified_terminal_unit(c,self.buy,identity,r,_kr_stage_tables):return "KR_INF_NATIVE_UNIT_ACCOUNTING_UNPROVEN"
                    from .kr_buy_cash_source import verify_kr_terminal_cash_source
                    from .decision_events import Scope
                    from hashlib import sha256
                    if (not isinstance(_kr_scope,Scope) or _kr_scope.market!="KR"
                            or sha256(_kr_scope.account.encode()).hexdigest()!=identity.account_id
                            or _kr_scope.epoch!=identity.trading_epoch_id or _kr_scope.trading_date!=identity.trade_date):
                        return "KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                    j=c.execute(sa.select(self.g.dispatch_journal).where(
                        self.g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
                    # The economic ledger's exact last evidence identifies one
                    # durable native receipt (no scan of historical books).
                    from trader.settlement.core import ExactKRCumulativeBuyObservation
                    from .buy_settlement_inbox import buy_receipt_body
                    amount=Decimal(int(proof.debit))
                    obs=ExactKRCumulativeBuyObservation("practice","KR",identity.account_id,identity.trading_epoch_id,
                        identity.strategy_owner,identity.lifecycle_id,r["client_key"],identity.trade_date,proof.exchange,
                        proof.broker_order_no,"BUY",r["qty"],filled,"KIS_ORDER_CUMULATIVE_ACTUAL",e["evidence_digest"],
                        "KRW",execution_price=amount/filled,cumulative_notional=amount)
                    body=buy_receipt_body(identity,symbol,attempt_id,obs)
                    rr=self.g.receipts
                    receipt=c.execute(sa.select(rr).where(rr.c.digest==_digest(body),rr.c.attempt_id==attempt_id,
                        rr.c.state=="APPLIED")).mappings().one_or_none()
                    if (j is None or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
                            or receipt is None or receipt["body"]!=body or not verify_kr_terminal_cash_source(_kr_source,identity=identity,
                                symbol=symbol,attempt_id=attempt_id,proof=proof,scope=_kr_scope,now=_kr_clock(),
                                ack=ack,intent=j["kr_native_intent"],ledger=ledger,receipt=receipt)):
                        return "KR_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
                    # Balance is complete and exact, but release does not
                    # silently turn a freshly filled position into sellable.
                    local={x["symbol"]:x["holding"] for x in c.execute(sa.select(self.g.custody).where(
                        self.g._where(self.g.custody,key))).mappings()}
                    remote={x.symbol:x.holding for x in _kr_source.broker.holdings}
                    if any(local.get(s,0)!=remote.get(s,0) for s in set(local)|set(remote)):
                        return "KR_BUY_NATIVE_CASH_CUSTODY_MISMATCH"
            if cancellation is not None:
                table=self.g.cancel_proofs
                canonical={**key,"trade_date":cancellation.trade_date,"exchange":cancellation.exchange,
                           "cancel_order_no":cancellation.cancel_order_no,"proof_digest":cancellation.proof_digest,
                           "filled":filled,"cancelled":cancellation.cancelled}
                peer=c.execute(sa.select(table).where(self.g._where(table,{k:v for k,v in canonical.items() if k not in {"proof_digest","filled","cancelled"}}))).mappings().one_or_none()
                if peer is not None:
                    other=c.execute(sa.select(self.g.ack_bindings).where(self.g.ack_bindings.c.attempt_id==peer["attempt_id"])).mappings().one_or_none()
                    for affected in (physical,physical if other is None else {k:other[k] for k in physical}):
                        c.execute(self.g.custody.update().where(self.g._where(self.g.custody,affected)).values(uncertain=True,uncertain_reason="CANCEL_IDENTITY_CONFLICT"))
                    c.execute(self.buy.cash.update().where(self.g._where(self.buy.cash,key)).values(uncertain=True,revision=cash["revision"]+1))
                    return "CASH_REFRESH_CANCEL_IDENTITY_CONFLICT"
                if c.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt_id)).first():
                    return "CASH_REFRESH_CANCEL_IDENTITY_CONFLICT"
                snap=self.g.claims.record_observation(identity,attempt_id=attempt_id,state="CANCELLED",cumulative_filled_qty=filled,authoritative=True,_conn=c)
                if snap.active_attempt_id is not None or snap.cumulative_filled_qty!=filled:
                    raise RuntimeError("native terminal BUY cancellation unproven")
                c.execute(table.insert().values(**canonical,attempt_id=attempt_id))
                c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="TERMINAL_REQUIRES_FRESH_CUSTODY",revision=custody["revision"]+1))
            if native_us and not source_clock_current(_us_source,_us_scope,_us_clock()):
                return "US_BUY_NATIVE_TERMINAL_CASH_REQUIRED"
            if owned and not owned_current():return "OWNED_TERMINAL_CASH_SOURCE_FENCED"
            c.execute(journal.insert().values(**key,attempt_id=attempt_id,snapshot_id=proof.snapshot_id,previous_snapshot_id=proof.previous_snapshot_id,proof_digest=digest))
            if native_us:
                c.execute(self.buy.native_us_terminal_cash.insert().values(**key,attempt_id=attempt_id,
                    epoch=identity.trading_epoch_id,symbol=symbol,action_key=identity.action_key,
                    writer_term=proof.writer_term,snapshot_id=proof.snapshot_id,proof_digest=digest,
                    source_digest=proof.source_digest,receipt_digest=receipts[0]["digest"],proof_body=body))
            c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id==attempt_id).values(terminal=True))
            c.execute(self.buy.cash.update().where(self.g._where(self.buy.cash,key)).values(snapshot_id=proof.snapshot_id,spendable_micros=spendable,uncertain=False,revision=cash["revision"]+1))
            if native_us and not source_clock_current(_us_source,_us_scope,_us_clock()):
                from .us_buy_cash_source import USBuyCashSourceExpired
                raise USBuyCashSourceExpired("source expired before commit")
            # This is the final owned-only clock and local owner snapshot.
            # It also checks original individual US book/fee ages against the
            # post-lock effective time; no external caller clock afterward.
            if owned and not owned_current():raise OwnedTerminalCashSourceFenced("owned source expired or fenced before commit")
        return "CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY" if cancellation is not None else "CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY"
