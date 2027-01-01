"""KR original SELL ACK/receipt lane linked to the isolated PB1 runtime.

Independent of trading window; an original partial/final fill may be handled
after Close or restart. No guessed ACK, no unlinked raw reservation, no
economic credit from a display price. Authentication remains outside fixtures.
"""
from datetime import date,datetime
from hashlib import sha256
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
from .decision_events import Lane
from .settlement_inbox import IsolatedSettlementInbox,_digest
from .kr_sell_native_amount import NativeKRSellBook,receive_native_kr_sell,_order_no,verify_native_kr_book_proof
from .kr_ack_evidence import KRSubmitIntent,_qty,freeze_buy_intent,_digest as kr_buy_digest
from .buy_settlement_inbox import IsolatedBuySettlementInbox
from .kr_buy_native_amount import native_kr_buy_observation, linked_native_buy_book_proof
from .kr_pb1_native_proposal import kr_proof_digest

KST=ZoneInfo("Asia/Seoul")


class IsolatedKRReceiptRuntime:
    def __init__(self,*,scope,gateway,cash_gate,decision_inbox,sell_outcomes,buy_outcomes=None):
        self.scope,self.g,self.engine=scope,gateway,gateway.engine
        self.account=sha256(scope.account.encode()).hexdigest()
        self.sell=IsolatedSettlementInbox(gateway,cash_gate=cash_gate)
        self.outcomes=sell_outcomes
        self.buy=IsolatedBuySettlementInbox(cash_gate,kr_stage_tables=(sell_outcomes,decision_inbox.events))
        self.buy_outcomes=buy_outcomes
        self.entry_key=decision_inbox.key(scope,Lane.ENTRY)
        self.events=decision_inbox.events
        self.lane_key=decision_inbox.key(scope,Lane.PB1_PROTECTION)
        self.infinite_key=decision_inbox.key(scope,Lane.INFINITE_PROTECTION)
        self._sell_receipt_projection=self._build_sell_receipt_projection()
        self._buy_receipt_projection=self._build_buy_receipt_projection() if buy_outcomes is not None else None

    def discover_pending(self, *, cursor=None, attempt_limit=4, receipt_limit=32,
                         current_only=False):
        """Discover durable receipt candidates after restart without send authority."""
        from .receipt_recovery import discover_pending_receipts
        return discover_pending_receipts(self.g, self.scope, cursor=cursor,
            attempt_limit=attempt_limit, receipt_limit=receipt_limit, current_only=current_only)

    def _sell_scope(self,*,identity,symbol,attempt_id,client_key):
        infinite=(isinstance(identity,SemanticActionIdentity) and identity.strategy_owner=="KR_INFINITE"
                    and symbol=="122630" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"))
        if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
                or identity.market!="KR" or identity.account_id!=self.account
                or identity.trading_epoch_id!=self.scope.epoch or identity.trade_date!=self.scope.trading_date
                or not (infinite or identity.strategy_owner=="PB1" and symbol!="122630") or identity.action_instance is not None
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal()
                or any(not isinstance(v,str) or not v for v in (attempt_id,client_key))):
            raise SettlementConflict("KR_RECEIPT_SCOPE_UNPROVEN")
        return infinite

    def _linked(self,*,identity,symbol,attempt_id,client_key,include_native_ack=False,broker_order_no=None):
        infinite=self._sell_scope(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        o,r,j,e=self.outcomes,self.g.reservations,self.g.dispatch_journal,self.events
        columns=[o.c.identity,o.c.digest,o.c.qty,o.c.native_kr_proof,o.c.native_kr_proof_digest,
                 j.c.kr_native_intent,j.c.token_digest]
        source=(o.join(r,o.c.attempt_id==r.c.attempt_id).join(j,j.c.attempt_id==r.c.attempt_id)
                  .join(e,e.c.identity==o.c.identity))
        if include_native_ack:
            # The ACK is unique per attempt. Project it in the same read as
            # the durable send linkage, preserving the no-ACK error boundary
            # with an outer join. The inbox still revalidates under its lock.
            a=self.g.ack_bindings
            source=source.outerjoin(a,sa.and_(a.c.attempt_id==r.c.attempt_id,
                a.c.account==self.account,a.c.market=="KR",a.c.trade_date==identity.trade_date,
                a.c.symbol==symbol,a.c.side=="SELL",a.c.client_key==client_key,
                a.c.broker_order_no==broker_order_no))
            columns.extend((a.c.native_receipt_digest,a.c.native_received_at))
        stmt=sa.select(*columns).select_from(source).where(
            o.c.attempt_id==attempt_id,o.c.action_key==identity.action_key,o.c.client_key==client_key,
            r.c.action_key==identity.action_key,r.c.client_key==client_key,r.c.market=="KR",r.c.account==self.account,
            r.c.symbol==symbol,o.c.qty==r.c.requested,j.c.action_key==identity.action_key,j.c.writer_term==r.c.writer_term,
            j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")),
            e.c.state=="DONE",e.c.digest==o.c.digest,e.c.lane_key==(self.infinite_key if infinite else self.lane_key),e.c.symbol==symbol)
        with self.engine.connect() as c:row=c.execute(stmt).mappings().one_or_none()
        return self._validate_sell_link(row,identity=identity,symbol=symbol,attempt_id=attempt_id,
            client_key=client_key,infinite=infinite)

    @staticmethod
    def _validate_sell_link(row,*,identity,symbol,attempt_id,client_key,infinite):
        if row is None:raise SettlementConflict("KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN")
        try:
            proof=row["native_kr_proof"];intent=row["kr_native_intent"]
            if (not isinstance(proof,dict) or proof.get("kind") not in (("KR_INFINITE_NATIVE_PROTECTION_V1",) if infinite else ("KR_PB1_NATIVE_INITIAL_V1","KR_PB1_NATIVE_PROTECTION_V2"))
                    or proof.get("action_key")!=identity.action_key or proof.get("symbol")!=symbol
                    or proof.get("cycle")!=identity.lifecycle_id or proof.get("event_id")!=row["identity"]
                    or proof.get("event_digest")!=row["digest"] or proof.get("qty")!=row["qty"]
                    or kr_proof_digest(proof)!=row["native_kr_proof_digest"] or not isinstance(intent,dict)):
                raise ValueError("proposal proof missing")
            submitted=datetime.fromisoformat(intent["submitted_at"])
            expected=KRSubmitIntent(proof["portfolio_epoch"],proof["order_type"],submitted).freeze(
                identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,requested_qty=row["qty"])
            if expected!=intent:raise ValueError("original intent mismatch")
            return row
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("KR_RECEIPT_NATIVE_INTENT_UNPROVEN") from exc

    def _buy_scope(self,*,identity,symbol,attempt_id,client_key):
        infinite=(isinstance(identity,SemanticActionIdentity) and identity.strategy_owner=="KR_INFINITE"
                  and symbol=="122630" and identity.action.startswith("BUY:KR_INFINITE:UNIT:"))
        if (self.buy_outcomes is None or not isinstance(identity,SemanticActionIdentity)
                or identity.env!="practice" or identity.market!="KR" or identity.account_id!=self.account
                or identity.trading_epoch_id!=self.scope.epoch or identity.trade_date!=self.scope.trading_date
                or not (infinite or identity.strategy_owner=="PB1" and symbol!="122630")):
            raise SettlementConflict("KR_BUY_RECEIPT_SCOPE_UNPROVEN")
        return infinite

    def _linked_buy(self,*,identity,symbol,attempt_id,client_key):
        infinite=self._buy_scope(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        o,r,j,e=self.buy_outcomes,self.buy.buy.reserved,self.g.dispatch_journal,self.events
        stmt=sa.select(o,j.c.kr_native_intent,j.c.token_digest,r.c.native_infinite_buy_proof).select_from(
            o.join(r,o.c.attempt_id==r.c.attempt_id).join(j,j.c.attempt_id==r.c.attempt_id)
             .join(e,e.c.identity==o.c.identity)).where(
            o.c.attempt_id==attempt_id,o.c.action_key==identity.action_key,o.c.client_key==client_key,
            r.c.action_key==identity.action_key,r.c.client_key==client_key,r.c.market=="KR",r.c.account==self.account,
            r.c.symbol==symbol,r.c.native_kr_order_required.is_(True),o.c.qty==r.c.qty,o.c.price_micros==r.c.price_micros,
            j.c.action_key==identity.action_key,j.c.writer_term==r.c.writer_term,
            j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")),e.c.state=="DONE",
            e.c.digest==o.c.digest,e.c.lane_key==(self.infinite_key if infinite else self.entry_key),e.c.symbol==symbol)
        with self.engine.connect() as c:row=c.execute(stmt).mappings().one_or_none()
        return self._validate_buy_link(row,identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,infinite=infinite)

    @staticmethod
    def _validate_buy_link(row,*,identity,symbol,attempt_id,client_key,infinite):
        try:
            if infinite:
                from .kr_infinite_add import freeze_infinite_buy_intent
                payload=row["native_infinite_buy_proof"];intent=row["kr_native_intent"];data=payload["data"]
                if (payload["digest"]!=row["native_evidence"] or data["event_id"]!=row["identity"]
                        or data["event_digest"]!=row["digest"] or data["price_micros"]!=row["price_micros"]
                        or freeze_infinite_buy_intent(payload,identity=identity,symbol=symbol,attempt_id=attempt_id,
                            client_key=client_key,requested_qty=row["qty"],submitted_at=datetime.fromisoformat(intent["submitted_at"]))!=intent):
                    raise ValueError("linked original KODEX BUY intent mismatch")
                return row
            if row["native_infinite_buy_proof"] is not None:raise ValueError("wrong native BUY owner")
            proof=row["native_kr_buy_proof"];intent=row["kr_native_intent"]
            if (kr_buy_digest(proof)!=row["native_kr_buy_digest"] or proof["evidence"]!=row["native_evidence"]
                    or proof["event_id"]!=row["identity"] or proof["event_digest"]!=row["digest"]
                    or proof["price_micros"]!=row["price_micros"]
                    or freeze_buy_intent(proof,identity=identity,symbol=symbol,attempt_id=attempt_id,
                        client_key=client_key,requested_qty=row["qty"],
                        submitted_at=datetime.fromisoformat(intent["submitted_at"]))!=intent):
                raise ValueError("linked original BUY intent mismatch")
            return row
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("KR_BUY_RECEIPT_NATIVE_INTENT_UNPROVEN") from exc

    def bind_buy_ack(self,*,identity,symbol,attempt_id,client_key,receipt):
        self._linked_buy(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        return self.buy.bind_kr_original_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,
                                             client_key=client_key,receipt=receipt)

    def receive_buy(self,*,identity,symbol,attempt_id,client_key,broker_order_no,book):
        row=self._linked_buy(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        obs=native_kr_buy_observation(identity=identity,symbol=symbol,attempt_id=attempt_id,
            client_key=client_key,broker_order_no=broker_order_no,requested_qty=row["qty"],book=book)
        proof=linked_native_buy_book_proof(identity=identity,symbol=symbol,obs=obs,book=book)
        return self.buy.receive(identity=identity,symbol=symbol,attempt_id=attempt_id,observation=obs,
            authoritative_fill=True,_native_kr_book_proof=proof)

    def _build_buy_receipt_projection(self):
        """One fresh ordinary BUY wrapper snapshot. The lower inbox is unchanged."""
        f,o,r,j,e=self.g.receipts,self.buy_outcomes,self.buy.buy.reserved,self.g.dispatch_journal,self.events
        src=(f.outerjoin(o,sa.and_(o.c.attempt_id==f.c.attempt_id,f.c.symbol!="122630"))
            .outerjoin(r,sa.and_(r.c.attempt_id==o.c.attempt_id,r.c.action_key==o.c.action_key,
                r.c.client_key==o.c.client_key,r.c.market==f.c.market,r.c.account==f.c.account,
                r.c.symbol==f.c.symbol,r.c.native_kr_order_required.is_(True),
                o.c.qty==r.c.qty,o.c.price_micros==r.c.price_micros))
            .outerjoin(j,sa.and_(j.c.attempt_id==r.c.attempt_id,j.c.action_key==r.c.action_key,
                j.c.writer_term==r.c.writer_term,j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"))))
            .outerjoin(e,sa.and_(e.c.identity==o.c.identity,e.c.state=="DONE",e.c.digest==o.c.digest,
                e.c.symbol==f.c.symbol,e.c.lane_key==self.entry_key)))
        return sa.select(f,o.c.identity,o.c.digest,o.c.qty,o.c.price_micros,o.c.native_evidence,
            o.c.native_kr_buy_proof,o.c.native_kr_buy_digest,o.c.action_key,o.c.client_key,r.c.attempt_id,r.c.native_infinite_buy_proof,
            j.c.attempt_id,j.c.kr_native_intent,j.c.token_digest,e.c.identity).select_from(src).where(
                f.c.digest==sa.bindparam("receipt_digest"),f.c.market=="KR",f.c.account==self.account)

    def _read_buy_receipt_projection(self,digest):
        f=self.g.receipts
        if self._buy_receipt_projection is None:
            with self.engine.connect() as c:
                row=c.execute(sa.select(f).where(f.c.digest==digest,f.c.market=="KR",
                    f.c.account==self.account)).mappings().one_or_none()
            return row,None
        o,r,j,e=self.buy_outcomes,self.buy.buy.reserved,self.g.dispatch_journal,self.events
        with self.engine.connect() as c:
            row=c.execute(self._buy_receipt_projection,{"receipt_digest":digest}).mappings().one_or_none()
        if row is None:return None,None
        receipt={col.name:row[col] for col in f.c}
        if any(row[col] is None for col in (o.c.identity,r.c.attempt_id,j.c.attempt_id,e.c.identity)):
            return receipt,None
        link={col.name:row[col] for col in (o.c.identity,o.c.digest,o.c.qty,o.c.price_micros,o.c.native_evidence,
            o.c.native_kr_buy_proof,o.c.native_kr_buy_digest,o.c.action_key,o.c.client_key,r.c.native_infinite_buy_proof,
            j.c.kr_native_intent,j.c.token_digest)}
        return receipt,link

    def drain_buy(self,digest,*,lock_timeout_ms=None):
        row,link=self._read_buy_receipt_projection(digest)
        try:
            body=row["body"];d=dict(body["identity"]);d["trade_date"]=date.fromisoformat(d["trade_date"])
            identity=SemanticActionIdentity(**d);obs=body["observation"]
            if (_digest(body)!=digest or row["symbol"]!=body["symbol"] or row["attempt_id"]!=body["attempt_id"]
                    or obs["side"]!="BUY" or obs["currency"]!="KRW" or "cumulative_notional" not in obs
                    or not isinstance(row["native_kr_book_proof"],dict)):
                raise ValueError("native exact BUY receipt required")
        except (KeyError,TypeError,ValueError,AttributeError) as exc:
            raise SettlementConflict("KR_BUY_RECEIPT_DIGEST_SCOPE_UNPROVEN") from exc
        if identity.strategy_owner!="PB1" or self._buy_receipt_projection is None:
            # Dedicated/inapplicable paths retain their original separate link lookup.
            self._linked_buy(identity=identity,symbol=row["symbol"],attempt_id=row["attempt_id"],client_key=obs["client_order_key"])
        else:
            infinite=self._buy_scope(identity=identity,symbol=row["symbol"],attempt_id=row["attempt_id"],client_key=obs["client_order_key"])
            if (link is None or link["action_key"]!=identity.action_key or link["client_key"]!=obs["client_order_key"]):
                raise SettlementConflict("KR_BUY_RECEIPT_NATIVE_INTENT_UNPROVEN")
            self._validate_buy_link(link,identity=identity,symbol=row["symbol"],attempt_id=row["attempt_id"],
                client_key=obs["client_order_key"],infinite=infinite)
        # The lower inbox always rereads the receipt and revalidates its own
        # original locks/native amount/economics; never pass a projected row.
        return self.buy.drain(digest,lock_timeout_ms=lock_timeout_ms)

    def bind_sell_ack(self,*,identity,symbol,attempt_id,client_key,receipt):
        self._linked(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        return self.sell.bind_kr_original_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,
                                              client_key=client_key,receipt=receipt)

    def recover_sell_ack(self,*,identity,symbol,attempt_id,client_key,bundle):
        self._linked(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
        return self.sell.recover_kr_historical_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,
                                                  client_key=client_key,bundle=bundle)

    def receive_sell(self,*,identity,symbol,attempt_id,client_key,broker_order_no,book):
        row=self._linked(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
                         include_native_ack=True,broker_order_no=broker_order_no)
        try:
            if (not isinstance(row["native_receipt_digest"],str)
                    or len(row["native_receipt_digest"])!=64 or not isinstance(book,NativeKRSellBook)):
                raise ValueError("unproven original ACK")
            received=datetime.fromisoformat(row["native_received_at"])
            intent=row["kr_native_intent"];submitted=datetime.fromisoformat(intent["submitted_at"])
            rows=[r for r in book.rows if _order_no(r.get("odno"))==broker_order_no]
            if len(rows)!=1:raise ValueError("original order unique")
            raw=rows[0];day=identity.trade_date.strftime("%Y%m%d")
            native_time=datetime.strptime(day+raw["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=KST)
            qty=_qty(raw["ord_qty"]);filled=_qty(raw["tot_ccld_qty"])
            remain=_qty(raw["rmn_qty"]);cancelled=_qty(raw["cncl_cfrm_qty"]);rejected=_qty(raw["rjct_qty"])
            if (raw.get("ord_dvsn_cd")!={"MARKET":"01","LIMIT":"00"}[intent["order_type"]]
                    or not submitted.replace(microsecond=0)<=native_time<=received
                    or qty!=row["qty"] or not 0<filled<=qty
                    or filled+remain+cancelled+rejected!=qty):
                raise ValueError("original native order/economic conservation mismatch")
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("KR_RECEIPT_ORIGINAL_BOOK_IDENTITY_UNPROVEN") from exc
        # Positive cumulative fill alone changes economics. A cancelled
        # remainder may be priced here but release still needs separate proof.
        return receive_native_kr_sell(self.sell,identity=identity,symbol=symbol,attempt_id=attempt_id,
                      client_key=client_key,broker_order_no=broker_order_no,requested_qty=row["qty"],book=book)

    def _build_sell_receipt_projection(self):
        """Fresh exact receipt and linked proof in a single DB statement.

        Outer joins retain the precise missing-receipt vs missing-link error
        boundary. Each mapped column is taken from its own original table.
        No proof is reused across reads or allowed to authorize settlement.
        """
        f,o,r,j,e=self.g.receipts,self.outcomes,self.g.reservations,self.g.dispatch_journal,self.events
        src=(f.outerjoin(o,o.c.attempt_id==f.c.attempt_id)
            .outerjoin(r,sa.and_(r.c.attempt_id==o.c.attempt_id,r.c.action_key==o.c.action_key,
                r.c.client_key==o.c.client_key,r.c.market==f.c.market,r.c.account==f.c.account,
                r.c.symbol==f.c.symbol,o.c.qty==r.c.requested))
            .outerjoin(j,sa.and_(j.c.attempt_id==r.c.attempt_id,j.c.action_key==r.c.action_key,
                j.c.writer_term==r.c.writer_term,j.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"))))
            .outerjoin(e,sa.and_(e.c.identity==o.c.identity,e.c.state=="DONE",e.c.digest==o.c.digest,
                e.c.symbol==f.c.symbol)))
        return sa.select(f,o.c.identity,o.c.digest,o.c.qty,o.c.native_kr_proof,o.c.native_kr_proof_digest,
            o.c.action_key,o.c.client_key,r.c.attempt_id,j.c.attempt_id,j.c.kr_native_intent,j.c.token_digest,
            e.c.identity,e.c.lane_key).select_from(src).where(
                f.c.digest==sa.bindparam("receipt_digest"),f.c.market=="KR",f.c.account==self.account)

    def _read_sell_receipt_projection(self,digest):
        f,o,r,j,e=self.g.receipts,self.outcomes,self.g.reservations,self.g.dispatch_journal,self.events
        with self.engine.connect() as c:
            row=c.execute(self._sell_receipt_projection,{"receipt_digest":digest}).mappings().one_or_none()
        if row is None:return None,None
        receipt={col.name:row[col] for col in f.c}
        if any(row[col] is None for col in (o.c.identity,r.c.attempt_id,j.c.attempt_id,e.c.identity)):
            return receipt,None
        link={col.name:row[col] for col in (o.c.identity,o.c.digest,o.c.qty,o.c.native_kr_proof,
            o.c.native_kr_proof_digest,o.c.action_key,o.c.client_key,j.c.kr_native_intent,j.c.token_digest,e.c.lane_key)}
        return receipt,link

    def drain_sell(self,digest,*,lock_timeout_ms=None):
        row,link=self._read_sell_receipt_projection(digest)
        if row is None:raise SettlementConflict("KR_RECEIPT_DIGEST_SCOPE_UNPROVEN")
        try:
            body=row["body"];d=dict(body["identity"]);d["trade_date"]=date.fromisoformat(d["trade_date"])
            identity=SemanticActionIdentity(**d);obs=body["observation"]
            if (_digest(body)!=digest or row["symbol"]!=body["symbol"] or row["attempt_id"]!=body["attempt_id"]
                    or obs["side"]!="SELL" or obs["currency"]!="KRW" or "cumulative_notional" not in obs
                    or not verify_native_kr_book_proof(row["native_kr_book_proof"],body=body)):
                raise ValueError("native exact receipt unproven")
        except (KeyError,TypeError,ValueError,AttributeError) as exc:
            raise SettlementConflict("KR_RECEIPT_DIGEST_SCOPE_UNPROVEN") from exc
        infinite=self._sell_scope(identity=identity,symbol=row["symbol"],attempt_id=row["attempt_id"],client_key=obs["client_order_key"])
        if (link is None or link["action_key"]!=identity.action_key or link["client_key"]!=obs["client_order_key"]
                or link["lane_key"]!=(self.infinite_key if infinite else self.lane_key)):
            raise SettlementConflict("KR_RECEIPT_LINKED_POSSIBLE_SEND_UNPROVEN")
        self._validate_sell_link(link,identity=identity,symbol=row["symbol"],attempt_id=row["attempt_id"],
            client_key=obs["client_order_key"],infinite=infinite)
        # APPLIED is immutable in this inbox. For ordinary KR PB1 SELL the
        # lower drain already returns it after the same exact body decoder,
        # without economic mutation. Reuse this one fresh projected row,
        # never a prior observation or cached balance. All pending, conflict
        # and dedicated KODEX receipts retain the locked original drain.
        if not infinite and row["state"]=="APPLIED":
            from .recovery_budget import receipt_lock_config
            from .settlement_inbox import _decode_sell_receipt
            receipt_lock_config(lock_timeout_ms)
            _decode_sell_receipt(row,digest)
            return "APPLIED"
        return self.sell.drain(digest,lock_timeout_ms=lock_timeout_ms)
