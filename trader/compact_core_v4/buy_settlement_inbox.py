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
from trader.settlement.core import SettlementConflict,SettlementObservation,ExactKRCumulativeBuyObservation,canonical_settlement_key,settle_atomic
from trader.settlement.schema import applications,evidence
from .buy_ack_inbox import IsolatedBuyAckInbox
from .buy_cash_gate import _micros, MAX_MICROS
from .settlement_inbox import _digest, _finalize_receipt


def buy_receipt_body(identity,symbol,attempt_id,observation):
    i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
    o=asdict(observation);o["broker_trade_date"]=observation.broker_trade_date.isoformat();o["execution_price"]=str(observation.execution_price)
    if isinstance(observation,ExactKRCumulativeBuyObservation):o["cumulative_notional"]=str(int(observation.cumulative_notional))
    return dict(identity=i,symbol=symbol,attempt_id=attempt_id,observation=o)


class IsolatedBuySettlementInbox(IsolatedBuyAckInbox):
    def __init__(self,cash_gate,*,tqqq_stage_tables=None,kr_stage_tables=None):
        super().__init__(cash_gate)
        self._tqqq_stage_tables=tqqq_stage_tables
        self._kr_stage_tables=kr_stage_tables
        self._closed_pb1_replay_query=None

    def _check(self,c,identity,symbol,attempt_id,obs,*,receiving=False,native_proof=None):
        physical,r,custody,cash=self._lock(c,identity,symbol,attempt_id)
        from .original_ack_identity import original_ack_for_observation, receipt_ack_matches
        ack=original_ack_for_observation(c,self.g.ack_bindings,attempt_id,obs)
        if (ack is None or ack["side"]!="BUY" or ack["symbol"]!=symbol or obs.env!="practice"
                or obs.market!=identity.market or obs.account_scope!=identity.account_id
                or obs.trading_epoch_id!=identity.trading_epoch_id or obs.strategy_owner!=identity.strategy_owner
                or obs.position_cycle_id!=identity.lifecycle_id or obs.client_order_key!=r["client_key"]
                or obs.broker_trade_date!=identity.trade_date or obs.exchange!=ack["exchange"]
                or not receipt_ack_matches(ack,obs) or obs.side!="BUY" or obs.currency!=r["currency"]
                or obs.requested_qty!=r["qty"] or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
                or not 0<obs.cumulative_qty<=obs.requested_qty or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or obs.execution_price is None):raise SettlementConflict("BUY_FILL_ACK_OR_SCOPE_UNPROVEN")
        if r["native_kr_order_required"]:
            from .kr_buy_native_amount import verify_linked_native_buy_book
            j=c.execute(sa.select(self.g.dispatch_journal).where(
                self.g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (j is None or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
                    or j["status"] not in {"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
                    or not verify_linked_native_buy_book(native_proof,identity=identity,symbol=symbol,obs=obs,
                        ack=ack,intent=j["kr_native_intent"])):
                raise SettlementConflict("KR_BUY_LINKED_ORIGINAL_BOOK_REQUIRED")
        elif native_proof is not None:
            raise SettlementConflict("KR_BUY_LINKED_ORIGINAL_BOOK_REQUIRED")
        # The cumulative broker average may be fractional KRW; only the total
        # cost must be exact in currency units. Never round an unproven total.
        exact=isinstance(obs,ExactKRCumulativeBuyObservation)
        mode=r["native_economics_mode"]
        if mode=="KR_EXACT_CUMULATIVE_V1" and not exact:
            raise SettlementConflict("BUY_MIXED_KR_NATIVE_ECONOMICS")
        if exact:
            if mode!="KR_EXACT_CUMULATIVE_V1":
                if not receiving or mode is not None or r["filled_qty"] or r["filled_cost_micros"] or r["terminal"]:
                    raise SettlementConflict("BUY_EXACT_NATIVE_MODE_UNPROVEN")
                prior=c.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.attempt_id==attempt_id).limit(1)).scalar_one_or_none()
                ledger=c.execute(sa.select(applications.c.settlement_key).where(applications.c.settlement_key==canonical_settlement_key(obs))).scalar_one_or_none()
                if prior is not None or ledger is not None:
                    raise SettlementConflict("BUY_MIXED_KR_NATIVE_ECONOMICS")
                c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id==attempt_id).values(native_economics_mode="KR_EXACT_CUMULATIVE_V1"))
            try:total=_micros(obs.cumulative_notional,r["currency"])
            except ValueError as exc:raise SettlementConflict("BUY_FILL_COST_UNPROVEN") from exc
        else:
            numerator,denominator=obs.execution_price.as_integer_ratio()
            total,remainder=divmod(numerator*obs.cumulative_qty*1_000_000,denominator)
            if remainder or total>MAX_MICROS or (r["currency"]=="KRW" and total%1_000_000):
                raise SettlementConflict("BUY_FILL_COST_UNPROVEN")
        if total<=0 or total>r["price_micros"]*obs.cumulative_qty:
            raise SettlementConflict("BUY_FILL_EXCEEDS_LIMIT")
        return physical,r,custody,cash,total

    _CLOSED_PB1_SCOPE=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
        "client_order_key","broker_trade_date","exchange","side","currency")

    def _build_exact_closed_pb1_replay_query(self):
        """Immutable SQL expression only; no retained result, source or scope."""
        g=self.g;r,k,w,c,rr,j,a,t=(self.buy.reserved,g.ack_bindings,g.writer,g.custody,g.receipts,
            g.dispatch_journal,g.actions,g.attempts)
        cash=self.buy.cash;refresh=self.buy.cash_refreshes
        def bind(name,column):return sa.bindparam(name,type_=column.type)
        account=dict(market="KR",account=bind("account_id",rr.c.account))
        physical=dict(account,symbol=bind("symbol",rr.c.symbol))
        digest=bind("digest",rr.c.digest);attempt_id=bind("attempt_id",r.c.attempt_id)
        epoch=bind("epoch",r.c.epoch);action=bind("action_key",r.c.action_key)
        client=bind("client",r.c.client_key);qty=bind("qty",r.c.qty)
        total=bind("total",r.c.filled_cost_micros);day=bind("trade_date",k.c.trade_date)
        exchange=bind("exchange",k.c.exchange);broker=bind("broker_no",k.c.broker_order_no)
        econ=bind("settlement_key",applications.c.settlement_key);eid=bind("evidence_id",evidence.c.evidence_id)
        notional=bind("notional",applications.c.applied_notional);evidence_digest=bind("evidence_digest",evidence.c.evidence_digest)
        scope=self._CLOSED_PB1_SCOPE
        src=(rr.join(r,r.c.attempt_id==rr.c.attempt_id).join(k,k.c.attempt_id==r.c.attempt_id)
            .join(j,j.c.attempt_id==r.c.attempt_id).join(a,a.c.action_key==r.c.action_key)
            .join(t,t.c.attempt_id==r.c.attempt_id).join(refresh,refresh.c.attempt_id==r.c.attempt_id)
            .join(w,sa.and_(w.c.market==r.c.market,w.c.account==r.c.account))
            .join(cash,sa.and_(cash.c.market==r.c.market,cash.c.account==r.c.account))
            .join(c,sa.and_(c.c.market==r.c.market,c.c.account==r.c.account,c.c.symbol==r.c.symbol))
            .join(applications,applications.c.settlement_key==econ)
            .join(evidence,evidence.c.evidence_id==applications.c.last_evidence_id))
        peers=rr.alias("unresolved_replays")
        where=[rr.c.digest==digest,rr.c.state=="APPLIED",rr.c.attempt_id==attempt_id,g._where(rr,physical),
            g._where(r,physical),r.c.epoch==epoch,r.c.action_key==action,
            r.c.client_key==client,r.c.qty==qty,r.c.filled_qty==qty,
            r.c.filled_cost_micros==total,
            r.c.price_micros*qty>=r.c.filled_cost_micros,r.c.terminal.is_(True),
            r.c.native_economics_mode=="KR_EXACT_CUMULATIVE_V1",r.c.native_kr_order_required.is_(True),
            g._where(k,physical),k.c.side=="BUY",k.c.client_key==client,
            k.c.trade_date==day,k.c.exchange==exchange,k.c.broker_order_no==broker,
            k.c.native_receipt_digest.is_not(None),k.c.proof_digest!="",
            j.c.action_key==action,j.c.writer_term==r.c.writer_term,
            j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")),
            g._where(w,account),w.c.epoch==epoch,g._where(cash,account),
            cash.c.epoch==epoch,g._where(refresh,account),refresh.c.proof_digest!="",
            a.c.action_state=="SATISFIED",a.c.active_attempt_id.is_(None),
            a.c.target_qty==qty,a.c.cumulative_filled_qty==qty,a.c.remaining_target_qty==0,
            t.c.action_key==action,t.c.client_order_key==client,
            t.c.requested_qty==qty,t.c.cumulative_filled_qty==qty,
            t.c.attempt_state=="FILLED",t.c.authoritative.is_(True),
            ~sa.exists(sa.select(g.cancel_proofs.c.attempt_id).where(g.cancel_proofs.c.attempt_id==attempt_id)),
            ~sa.exists(sa.select(peers.c.digest).where(peers.c.attempt_id==attempt_id,peers.c.state.in_(("PENDING","CONFLICT")))),
            applications.c.requested_qty==qty,applications.c.applied_qty==qty,
            applications.c.priced_qty==qty,applications.c.applied_notional==notional,
            applications.c.price_status=="CONFIRMED",applications.c.settlement_status=="SETTLED",
            evidence.c.evidence_id==eid,evidence.c.settlement_key==econ,evidence.c.broker_order_no==broker,
            evidence.c.confirmed_cumulative_qty==qty,evidence.c.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL",
            evidence.c.evidence_digest==evidence_digest,
            *(applications.c[f]==bind('app_'+f,applications.c[f]) for f in scope),*(evidence.c[f]==bind('ev_'+f,evidence.c[f]) for f in scope)]
        return sa.select(rr.c.body,rr.c.native_kr_book_proof,j.c.kr_native_intent,
            k.c.native_receipt_digest,k.c.native_received_at,k.c.broker_order_no).select_from(src).where(*where)

    def _exact_closed_pb1_replay(self,identity,symbol,attempt_id,obs,body,digest,incoming_proof):
        """Read-only fast path for a fully priced/released native PB1 BUY.

        Check durable exact original evidence on every replay, not a process
        cache or the current holdings. Never enter this path for a partial,
        pending, cancellation, unknown, alternate owner, or changed receipt.
        """
        from trader.settlement.core import _evidence_id
        from .kr_buy_native_amount import verify_linked_native_buy_book
        if (not isinstance(obs,ExactKRCumulativeBuyObservation) or identity.env!="practice"
                or identity.market!="KR" or identity.strategy_owner!="PB1"
                or not identity.action.upper().startswith("BUY_ENTRY:") or symbol=="122630"
                or obs.cumulative_qty!=obs.requested_qty or incoming_proof is None
                or obs.env!=identity.env or obs.market!=identity.market or obs.account_scope!=identity.account_id
                or obs.trading_epoch_id!=identity.trading_epoch_id or obs.strategy_owner!=identity.strategy_owner
                or obs.position_cycle_id!=identity.lifecycle_id or obs.broker_trade_date!=identity.trade_date
                or obs.side!="BUY" or obs.exchange!="KRX" or obs.currency!="KRW"):
            return False
        try: total=_micros(obs.cumulative_notional,"KRW")
        except ValueError:return False  # original validation owns invalid amount handling
        params=dict(account_id=identity.account_id,symbol=symbol,digest=digest,attempt_id=attempt_id,
            epoch=identity.trading_epoch_id,action_key=identity.action_key,client=obs.client_order_key,
            qty=obs.requested_qty,total=total,trade_date=identity.trade_date,exchange=obs.exchange,
            broker_no=obs.broker_order_no,settlement_key=canonical_settlement_key(obs),evidence_id=_evidence_id(obs),
            notional=obs.cumulative_notional,evidence_digest=obs.evidence_digest)
        params.update({"app_"+f:getattr(obs,f) for f in self._CLOSED_PB1_SCOPE})
        params.update({"ev_"+f:getattr(obs,f) for f in self._CLOSED_PB1_SCOPE})
        # Lazily retain only the immutable expression for this inbox. Each
        # call uses new typed values and a fresh DB statement/snapshot.
        stmt=self._closed_pb1_replay_query
        if stmt is None:
            stmt=self._build_exact_closed_pb1_replay_query()
            self._closed_pb1_replay_query=stmt
        with self.engine.connect() as conn:
            row=conn.execute(stmt,params).mappings().one_or_none()
        if row is None:return False
        if row["body"]!=body:raise SettlementConflict("BUY_RECEIPT_DIGEST_CONFLICT")
        args=dict(identity=identity,symbol=symbol,obs=obs,ack=row,intent=row["kr_native_intent"])
        if not (verify_linked_native_buy_book(incoming_proof,**args)
                and verify_linked_native_buy_book(row["native_kr_book_proof"],**args)):
            raise SettlementConflict("KR_BUY_LINKED_ORIGINAL_BOOK_REQUIRED")
        return True

    def receive(self,*,identity,symbol,attempt_id,observation,authoritative_fill,_native_kr_book_proof=None):
        if (authoritative_fill is not True or not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or type(identity.trade_date) is not date or not isinstance(observation,SettlementObservation)):
            raise SettlementConflict("BUY_FILL_PROVENANCE_UNPROVEN")
        body=buy_receipt_body(identity,symbol,attempt_id,observation);digest=_digest(body)
        if self._exact_closed_pb1_replay(identity,symbol,attempt_id,observation,body,digest,_native_kr_book_proof):
            return digest
        with self.engine.begin() as c:
            physical,res,custody,cash,total=self._check(c,identity,symbol,attempt_id,observation,receiving=True,native_proof=_native_kr_book_proof)
            old=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one_or_none()
            if old is None:
                # A new authoritative fill contradicts an already released
                # terminal reservation. Persist the observation and fence cash
                # immediately, before another symbol can spend stale funds.
                conflict=res["terminal"] and (observation.cumulative_qty>res["filled_qty"]
                    or (observation.cumulative_qty==res["filled_qty"] and total!=res["filled_cost_micros"]))
                c.execute(self.g.receipts.insert().values(**physical,attempt_id=attempt_id,digest=digest,body=body,state="CONFLICT" if conflict else "PENDING",native_kr_book_proof=_native_kr_book_proof))
                if conflict:
                    key={k:v for k,v in physical.items() if k!="symbol"}
                    c.execute(self.buy.cash.update().where(self.g._where(self.buy.cash,key)).values(uncertain=True,revision=cash["revision"]+1))
                    c.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="BUY_TERMINAL_FILL_CONFLICT",revision=custody["revision"]+1))
            elif old["body"]!=body:raise SettlementConflict("BUY_RECEIPT_DIGEST_CONFLICT")
            elif _native_kr_book_proof is not None:
                # Identity is the single native row; a later complete book
                # query containing that row keeps its original durable witness.
                self._check(c,identity,symbol,attempt_id,observation,receiving=True,native_proof=old["native_kr_book_proof"])
        return digest

    def drain(self,digest,*,lock_timeout_ms=None):
        from .recovery_budget import receipt_lock_config
        prepare=receipt_lock_config(lock_timeout_ms)
        with self.engine.connect() as c:r=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one()
        body=r["body"]
        if _digest(body)!=digest or body["observation"]["side"]!="BUY":raise SettlementConflict("BUY_RECEIPT_IDENTITY_UNPROVEN")
        i=dict(body["identity"]);i["trade_date"]=date.fromisoformat(i["trade_date"]);ident=SemanticActionIdentity(**i)
        o=dict(body["observation"]);o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"]);o["execution_price"]=Decimal(o["execution_price"])
        if "cumulative_notional" in o:
            o["cumulative_notional"]=Decimal(o["cumulative_notional"]);obs=ExactKRCumulativeBuyObservation(**o)
        else:obs=SettlementObservation(**o)
        attempt,symbol=body["attempt_id"],body["symbol"]
        if any(r[k]!=v for k,v in dict(market=ident.market,account=ident.account_id,symbol=symbol,attempt_id=attempt).items()):
            raise SettlementConflict("BUY_RECEIPT_SCOPE_CONFLICT")
        if r["state"]!="PENDING":
            if r["state"]=="APPLIED" and self._exact_closed_pb1_replay(ident,symbol,attempt,obs,body,digest,r["native_kr_book_proof"]):
                return "APPLIED"
            if r["native_kr_book_proof"] is not None:
                with self.engine.begin() as c:
                    if prepare is not None:prepare(c)
                    self._check(c,ident,symbol,attempt,obs,native_proof=r["native_kr_book_proof"])
            return r["state"]
        def apply(c,observation,decision):
            physical,res,custody,cash,total=self._check(c,ident,symbol,attempt,observation,native_proof=r["native_kr_book_proof"])
            try:delta=_micros(decision.notional_delta,res["currency"])
            except ValueError as exc:raise SettlementConflict("BUY_FILL_DELTA_COST_UNPROVEN") from exc
            if (res["filled_qty"]+decision.qty_delta!=observation.cumulative_qty
                    or res["filled_cost_micros"]+delta!=total or delta>decision.qty_delta*res["price_micros"]
                    or (decision.qty_delta>0 and delta<=0) or (res["terminal"] and decision.qty_delta)):
                raise SettlementConflict("BUY_FILL_DELTA_CONFLICT")
            if decision.qty_delta==0:return
            if ident.strategy_owner=="KR_INFINITE":
                from .kr_infinite_unit_state import advance_kr_infinite_unit
                advance_kr_infinite_unit(c,self.buy,identity=ident,res=res,obs=observation,total=total,
                    delta_qty=decision.qty_delta,delta_cost=delta,kr_stage_tables=self._kr_stage_tables)
            if ident.strategy_owner=="TQQQ_INFINITE":
                from .tqqq_cycle_settlement import advance_tqqq_cycle
                advance_tqqq_cycle(c,self.buy,identity=ident,res=res,custody=custody,obs=observation,total=total,
                    delta_qty=decision.qty_delta,delta_cost=delta,tqqq_stage_tables=self._tqqq_stage_tables)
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
        from .original_ack_identity import standard_us_numeric_receipt
        def validate_replay(c,observation):
            self._check(c,ident,symbol,attempt,observation,native_proof=r["native_kr_book_proof"])
        def finalize(c,observation,replayed):
            self._check(c,ident,symbol,attempt,observation,native_proof=r["native_kr_book_proof"])
            _finalize_receipt(c,self.g.receipts,r,replayed=replayed)
        settle_atomic(self.engine,obs,apply,validate_replay=validate_replay if standard_us_numeric_receipt(
            obs.market,obs.strategy_owner,obs.broker_order_no) else None,finalize_receipt=finalize,prepare_transaction=prepare)
        return "APPLIED"
