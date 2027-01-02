"""S09: isolated durable exact fill receipt + native atomic consumption.

Original ACK/receipt identities are synthetic caller-provided evidence in tests;
no real KIS adapter, release for cancellation, production projection or send path.
"""
from dataclasses import asdict
from datetime import date
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict, SettlementObservation, ExactKRCumulativeSellObservation, settle_atomic

from .reservation_gateway import IsolatedReservationGateway
from .kr_ack_evidence import verify_retained_ack,verify_original_ack


def _digest(body):
    return sha256(json.dumps(body,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def _finalize_receipt(conn, table, receipt, *, replayed):
    """Lock and acknowledge only the exact retained witness, in the delta txn."""
    current=conn.execute(sa.select(table).where(
        table.c.digest==receipt["digest"]).with_for_update()).mappings().one_or_none()
    if (current is None or any(current[k]!=receipt[k] for k in (
            "market","account","symbol","attempt_id","body","native_kr_book_proof"))
            or current["state"] not in ("PENDING","APPLIED")
            or current["state"]=="APPLIED" and not replayed):
        raise SettlementConflict("RECEIPT_FINALIZATION_CONFLICT")
    if current["state"]=="PENDING":
        changed=conn.execute(table.update().where(table.c.digest==receipt["digest"],
            table.c.state=="PENDING").values(state="APPLIED"))
        if changed.rowcount!=1:
            raise SettlementConflict("RECEIPT_FINALIZATION_CONFLICT")


def _decode_sell_receipt(receipt,digest):
    """Decode and verify the exact durable receipt scope; no apply authority."""
    body=receipt["body"]
    if body["observation"]["side"]!="SELL":raise SettlementConflict("ISOLATED_SELL_RECEIPT_SIDE_CONFLICT")
    if _digest(body)!=digest:raise SettlementConflict("ISOLATED_RECEIPT_DIGEST_INVALID")
    i=dict(body["identity"]);i["trade_date"]=date.fromisoformat(i["trade_date"]);identity=SemanticActionIdentity(**i)
    o=dict(body["observation"]);o["broker_trade_date"]=date.fromisoformat(o["broker_trade_date"]);o["execution_price"]=Decimal(o["execution_price"])
    if "cumulative_notional" in o:
        o["cumulative_notional"]=Decimal(o["cumulative_notional"]);obs=ExactKRCumulativeSellObservation(**o)
    else:obs=SettlementObservation(**o)
    attempt=body["attempt_id"];physical=dict(market=identity.market,account=identity.account_id,symbol=body["symbol"])
    if any(receipt[k]!=v for k,v in physical.items()) or receipt["attempt_id"]!=attempt:
        raise SettlementConflict("ISOLATED_RECEIPT_SCOPE_CONFLICT")
    return body,identity,obs,attempt,physical


class IsolatedSettlementInbox:
    def __init__(self, gateway: IsolatedReservationGateway, *, cash_gate=None,tqqq_stage_tables=None):
        if not isinstance(gateway, IsolatedReservationGateway):
            raise ValueError("isolated gateway required")
        if cash_gate is not None:
            from .buy_cash_gate import IsolatedBuyCashGate
            if not isinstance(cash_gate,IsolatedBuyCashGate) or cash_gate.g is not gateway:
                raise ValueError("same isolated cash gate required")
        self.g=gateway
        self.engine=gateway.engine
        self._cash_gate=cash_gate
        self._tqqq_stage_tables=tqqq_stage_tables

    def _physical(self, identity, symbol):
        return dict(market=identity.market,account=identity.account_id,symbol=symbol)

    def _locked_scope(self, conn, physical, epoch):
        writer=self.g._locked(conn,self.g.writer,{k:v for k,v in physical.items() if k!="symbol"},"term")
        custody=self.g._locked(conn,self.g.custody,physical,"holding")
        if writer is None or custody is None or writer["epoch"]!=epoch:
            raise SettlementConflict("ISOLATED_WRITER_OR_CUSTODY_SCOPE_UNPROVEN")
        return custody

    def _reservation(self, conn, identity, physical, attempt):
        r=conn.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==attempt).with_for_update()).mappings().one_or_none()
        if r is None or r["action_key"]!=identity.action_key or any(r[k]!=v for k,v in physical.items()):
            raise SettlementConflict("ISOLATED_RESERVATION_UNPROVEN")
        return r

    def bind_ack(self, *, identity: SemanticActionIdentity, symbol: str, attempt_id: str,
                 client_key: str, broker_order_no: str, exchange: str, proof_digest: str,
                 authoritative_ack: bool) -> str:
        return self._bind_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
                              broker_order_no=broker_order_no,exchange=exchange,proof_digest=proof_digest,
                              authoritative_ack=authoritative_ack,verified_native=None)

    def bind_kr_original_ack(self,*,identity,symbol,attempt_id,client_key,receipt):
        """Bind native original ACK immediately, with no synthetic fill."""
        try:
            verified=verify_original_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,
                                         client_key=client_key,receipt=receipt)
        except (KeyError,TypeError,ValueError,AttributeError,InvalidOperation,OverflowError) as exc:
            raise SettlementConflict("KR_RETAINED_ORIGINAL_ACK_UNPROVEN") from exc
        return self._bind_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
            broker_order_no=verified.broker_order_no,exchange="KRX",proof_digest=verified.proof_digest,
            authoritative_ack=True,verified_native=verified)

    def recover_kr_historical_ack(self, *, identity: SemanticActionIdentity, symbol: str,
                                  attempt_id: str, client_key: str, bundle) -> str:
        """Bind only explicitly retained original receipt + complete native book.

        This isolated ACK transition does not apply the verified fill, release
        custody, or infer an order identifier from balance or symbol.
        """
        try:
            verified=verify_retained_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,
                                        client_key=client_key,bundle=bundle)
        except (KeyError,TypeError,ValueError,AttributeError,InvalidOperation,OverflowError) as exc:
            raise SettlementConflict("KR_RETAINED_ORIGINAL_ACK_UNPROVEN") from exc
        return self._bind_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
                              broker_order_no=verified.broker_order_no,exchange="KRX",proof_digest=verified.proof_digest,
                              authoritative_ack=True,verified_native=verified)

    def _bind_ack(self, *, identity, symbol, attempt_id, client_key, broker_order_no,
                  exchange, proof_digest, authoritative_ack, verified_native):
        # This is an offline explicit ACK witness, never derived from balance.
        if authoritative_ack is not True or identity.env!="practice" or not isinstance(identity.trade_date,date) or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,client_key,broker_order_no,exchange,proof_digest)):
            raise SettlementConflict("ISOLATED_ACK_PROVENANCE_UNPROVEN")
        physical=self._physical(identity,symbol)
        key=dict(market=identity.market,account=identity.account_id,trade_date=identity.trade_date,exchange=exchange,broker_order_no=broker_order_no)
        with self.engine.begin() as conn:
            self._locked_scope(conn,physical,identity.trading_epoch_id)
            r=self._reservation(conn,identity,physical,attempt_id)
            if r["client_key"]!=client_key:
                raise SettlementConflict("ISOLATED_ACK_CLIENT_KEY_CONFLICT")
            if r["terminal"]:
                local=conn.execute(sa.select(self.g.local_no_send.c.attempt_id).where(self.g.local_no_send.c.attempt_id==attempt_id)).scalar_one_or_none()
                if local is not None:
                    # Contradiction is an incident, not permission to resurrect
                    # a retired attempt or link a new broker order number.
                    conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(
                        uncertain=True,uncertain_reason="LOCAL_NO_SEND_ACK_CONFLICT"))
                    return "LOCAL_NO_SEND_ACK_CONFLICT_FENCED"
            # Native opt-in intents may never bypass exact retained receipt verification.
            j=None
            if identity.market=="KR":
                j=conn.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
                if j is not None and j["kr_native_intent"] is not None and verified_native is None:
                    raise SettlementConflict("KR_RETAINED_ORIGINAL_ACK_REQUIRED")
            if verified_native is not None:
                if (j is None or j["kr_native_intent"]!=verified_native.intent or j["token_digest"]!=verified_native.dispatch_token_digest
                        or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
                        or j["status"] not in {"POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED"}
                        or r["requested"]!=verified_native.intent["requested_qty"]):
                    raise SettlementConflict("KR_RETAINED_POSSIBLE_SEND_UNPROVEN")
            table=self.g.ack_bindings
            # The attempt PK and native order UNIQUE key each match at most
            # one row. Resolve both identities in one DB round-trip under the
            # existing account/custody locks. Preserve attempt-first conflict
            # precedence even if the two keys match different rows.
            from .original_ack_identity import original_ack_filter,original_ack_matches
            matches=conn.execute(sa.select(table).where(sa.or_(
                table.c.attempt_id==attempt_id,original_ack_filter(table,key)))).mappings().all()
            prev=next((row for row in matches if row["attempt_id"]==attempt_id),None)
            peers=[row for row in matches if row["attempt_id"]!=attempt_id and original_ack_matches(row,key)]
            # A retained legacy alias collision must not be hidden by a
            # same-attempt replay. The writer lock serializes both sides.
            if peers and prev is not None and original_ack_matches(prev,key):
                for affected in [physical]+[{k:peer[k] for k in physical} for peer in peers]:
                    conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,affected)).values(
                        uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
                return "ACK_ORDER_ALREADY_BOUND_FENCED"
            if prev is not None:
                same_receipt=(verified_native is not None
                    and prev["native_receipt_digest"]==verified_native.receipt_digest
                    and prev["native_received_at"]==verified_native.received_at)
                # The original ACK may later be corroborated by a terminal
                # full book (different evidence hash). Only the exact same
                # raw receipt and durable identity may replay as one ACK.
                if all(prev[k]==v for k,v in key.items()) and prev["client_key"]==client_key and (prev["proof_digest"]==proof_digest or same_receipt) and prev["symbol"]==symbol and prev["side"]=="SELL":
                    return "ACK_ALREADY_BOUND"
                conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
                return "ACK_IDENTITY_CONFLICT_FENCED"
            if verified_native is not None:
                writer=conn.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,{k:v for k,v in physical.items() if k!="symbol"}))).mappings().one_or_none()
                a=conn.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==identity.action_key).with_for_update()).mappings().one_or_none()
                t=conn.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
                if (writer is None or writer["term"]!=r["writer_term"] or r["terminal"] or r["filled"]!=0
                        or a is None or t is None or a["active_attempt_id"]!=attempt_id or a["trade_date"]!=identity.trade_date
                        or t["action_key"]!=identity.action_key or t["attempt_state"]!="UNRESOLVED"
                        or t["requested_qty"]!=r["requested"] or t["client_order_key"]!=client_key):
                    raise SettlementConflict("KR_RETAINED_UNRESOLVED_ATTEMPT_UNPROVEN")
            if peers:
                for affected in [physical]+[{k:peer[k] for k in physical} for peer in peers]:
                    conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,affected)).values(
                        uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
                return "ACK_ORDER_ALREADY_BOUND_FENCED"
            self.g.claims.record_observation(identity,attempt_id=attempt_id,state="ACKED",cumulative_filled_qty=0,authoritative=True,_conn=conn)
            conn.execute(table.insert().values(**key,attempt_id=attempt_id,symbol=symbol,side="SELL",client_key=client_key,proof_digest=proof_digest,
                native_receipt_digest=verified_native.receipt_digest if verified_native is not None else None,
                native_received_at=verified_native.received_at if verified_native is not None else None))
        return "ACK_BOUND_NO_DISPATCH"

    def _check_observation(self, conn, identity, physical, attempt_id, obs, *, receiving=False, native_proof=None, body=None):
        r=self._reservation(conn,identity,physical,attempt_id)
        from .original_ack_identity import original_ack_for_observation, receipt_ack_matches
        ack=original_ack_for_observation(conn,self.g.ack_bindings,attempt_id,obs)
        if (ack is None or ack["side"]!="SELL" or ack["symbol"]!=physical["symbol"] or obs.env!="practice" or obs.market!=identity.market or obs.account_scope!=identity.account_id
                or obs.trading_epoch_id!=identity.trading_epoch_id or obs.strategy_owner!=identity.strategy_owner
                or obs.position_cycle_id!=identity.lifecycle_id or obs.client_order_key!=r["client_key"]
                or obs.broker_trade_date!=identity.trade_date or obs.exchange!=ack["exchange"]
                or not receipt_ack_matches(ack,obs) or obs.requested_qty!=r["requested"]
                or obs.side!="SELL" or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL" or type(obs.requested_qty) is not int
                or type(obs.cumulative_qty) is not int or not 0<obs.cumulative_qty<=obs.requested_qty
                or obs.execution_price is None):
            raise SettlementConflict("ISOLATED_FILL_ACK_OR_SCOPE_UNPROVEN")
        if identity.market=="KR" and identity.strategy_owner=="KR_INFINITE" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"):
            from .kr_sell_native_amount import verify_kodex_original_sell
            j=conn.execute(sa.select(self.g.dispatch_journal).where(
                self.g.dispatch_journal.c.attempt_id==attempt_id).with_for_update()).mappings().one_or_none()
            if (j is None or j["action_key"]!=identity.action_key or j["writer_term"]!=r["writer_term"]
                    or j["status"] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                    or not verify_kodex_original_sell(native_proof,body=body,ack=ack,intent=j["kr_native_intent"],obs=obs)):
                raise SettlementConflict("KR_INF_LINKED_ORIGINAL_BOOK_REQUIRED")
        exact=isinstance(obs,ExactKRCumulativeSellObservation)
        mode=r["native_economics_mode"]
        if mode=="KR_EXACT_CUMULATIVE_V1" and not exact:
            raise SettlementConflict("ISOLATED_MIXED_KR_NATIVE_ECONOMICS")
        if exact and mode!="KR_EXACT_CUMULATIVE_V1":
            if not receiving or mode is not None:
                raise SettlementConflict("ISOLATED_EXACT_NATIVE_MODE_UNPROVEN")
            prior=conn.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.attempt_id==attempt_id).limit(1)).scalar_one_or_none()
            if prior is not None:
                raise SettlementConflict("ISOLATED_MIXED_KR_NATIVE_ECONOMICS")
            conn.execute(self.g.reservations.update().where(self.g.reservations.c.attempt_id==attempt_id).values(native_economics_mode="KR_EXACT_CUMULATIVE_V1"))
        return r

    def _exact_terminal_kr_pb1_replay(self,identity,physical,attempt_id,obs,body,digest):
        """Read-only exact already-applied original receipt, never a new fill.

        Narrow PB1 practice original cumulatives only. The immutable receipt,
        matching current applied reservation watermark, ACK, writer epoch and
        economic ledger agree in one indexed statement. An older partial with
        a higher current watermark cannot take this path. No custody changes.
        """
        if (identity.market!="KR" or identity.strategy_owner!="PB1" or identity.env!="practice"
            or not isinstance(obs,ExactKRCumulativeSellObservation)
            or not 0<obs.cumulative_qty<=obs.requested_qty):
            return False
        return self._exact_terminal_standard_replay(identity,physical,attempt_id,obs,body,digest,kr=True)

    def _exact_terminal_us_standard_replay(self,identity,physical,attempt_id,obs,body,digest):
        """Same terminal receipt optimization for US_STANDARD, not TQQQ.

        Never round, infer a new price, apply cash or bypass TQQQ lineage.
        Only an already APPLIED identical full native cumulative is eligible.
        """
        if (identity.market!="US" or identity.strategy_owner!="US_STANDARD" or identity.env!="practice"
            or type(obs) is not SettlementObservation or obs.cumulative_qty!=obs.requested_qty
            or type(obs.cumulative_qty) is not int or type(obs.requested_qty) is not int
            or obs.execution_price is None or obs.currency!="USD" or obs.side!="SELL"
            or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL" or obs.execution_qty is not None):
            return False
        return self._exact_terminal_standard_replay(identity,physical,attempt_id,obs,body,digest,kr=False)

    def _exact_terminal_standard_replay(self,identity,physical,attempt_id,obs,body,digest,*,kr):
        from trader.settlement.core import canonical_settlement_key,_evidence_id
        from trader.settlement.schema import applications,evidence
        from .kr_sell_native_amount import verify_native_kr_book_proof
        if (obs.env!=identity.env or obs.market!=identity.market or obs.account_scope!=identity.account_id
                or obs.trading_epoch_id!=identity.trading_epoch_id or obs.strategy_owner!=identity.strategy_owner
                or obs.position_cycle_id!=identity.lifecycle_id or obs.broker_trade_date!=identity.trade_date
                or obs.side!="SELL" or obs.evidence_type!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or type(obs.requested_qty) is not int or type(obs.cumulative_qty) is not int
                or not 0<obs.cumulative_qty<=obs.requested_qty or obs.execution_price is None
                or (not kr and obs.cumulative_qty!=obs.requested_qty)):
            return False
        full=obs.cumulative_qty==obs.requested_qty
        g=self.g;rr,r,k,w,c=g.receipts,g.reservations,g.ack_bindings,g.writer,g.custody
        notional=obs.cumulative_notional if kr else obs.execution_price*Decimal(obs.cumulative_qty)
        mode="KR_EXACT_CUMULATIVE_V1" if kr else None
        key={x:y for x,y in physical.items() if x!="symbol"}
        econ_key=canonical_settlement_key(obs);eid=_evidence_id(obs)
        src=rr.join(r,r.c.attempt_id==rr.c.attempt_id).join(k,k.c.attempt_id==r.c.attempt_id).join(
            w,sa.and_(w.c.market==r.c.market,w.c.account==r.c.account)).join(c,sa.and_(c.c.market==r.c.market,
                c.c.account==r.c.account,c.c.symbol==r.c.symbol)).join(applications,applications.c.settlement_key==econ_key).join(
            evidence,evidence.c.evidence_id==applications.c.last_evidence_id)
        scope_fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
            "client_order_key","broker_trade_date","exchange","side","currency")
        where=[rr.c.digest==digest,rr.c.state=="APPLIED",rr.c.attempt_id==attempt_id,g._where(rr,physical),
            g._where(r,physical),r.c.action_key==identity.action_key,r.c.client_key==obs.client_order_key,
            r.c.requested==obs.requested_qty,r.c.filled==obs.cumulative_qty,r.c.terminal.is_(full),
            r.c.native_economics_mode==mode,g._where(k,physical),k.c.side=="SELL",
            k.c.exchange==obs.exchange,k.c.broker_order_no==obs.broker_order_no,k.c.client_key==obs.client_order_key,
            k.c.trade_date==identity.trade_date,g._where(w,key),w.c.epoch==identity.trading_epoch_id,
            applications.c.requested_qty==obs.requested_qty,applications.c.applied_qty==obs.cumulative_qty,
            applications.c.priced_qty==obs.cumulative_qty,applications.c.applied_notional==notional,
            applications.c.price_status=="CONFIRMED",applications.c.settlement_status==("SETTLED" if full else "PARTIALLY_SETTLED"),
            evidence.c.evidence_id==eid,evidence.c.settlement_key==econ_key,
            evidence.c.broker_order_no==obs.broker_order_no,evidence.c.confirmed_cumulative_qty==obs.cumulative_qty,
            evidence.c.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL",
            *(applications.c[f]==getattr(obs,f) for f in scope_fields),*(evidence.c[f]==getattr(obs,f) for f in scope_fields)]
        if not kr:
            from .original_ack_identity import original_ack_aliases
            aliases=original_ack_aliases(obs.market,obs.broker_order_no)
            if len(aliases)>1:
                peer=k.alias("peer_ack")
                where.append(~sa.exists(sa.select(1).select_from(peer).where(
                    peer.c.attempt_id!=attempt_id,peer.c.market==obs.market,peer.c.account==obs.account_scope,
                    peer.c.trade_date==obs.broker_trade_date,peer.c.exchange==obs.exchange,
                    peer.c.broker_order_no.in_(aliases))))
            where.extend([evidence.c.evidence_digest==obs.evidence_digest,
                evidence.c.execution_price==obs.execution_price,evidence.c.execution_qty.is_(None)])
        with self.engine.connect() as conn:
            row=conn.execute(sa.select(rr.c.body,rr.c.native_kr_book_proof).select_from(src).where(*where)).mappings().one_or_none()
        if row is None:return False
        if row["body"]!=body:
            raise SettlementConflict("ISOLATED_RECEIPT_DIGEST_CONFLICT")
        if kr and not verify_native_kr_book_proof(row["native_kr_book_proof"],body=body):
            raise SettlementConflict("ISOLATED_KR_BOOK_PROOF_CONFLICT")
        if not kr and row["native_kr_book_proof"] is not None:return False
        return True

    def receive(self, *, identity: SemanticActionIdentity, symbol: str, attempt_id: str,
                observation: SettlementObservation, authoritative_fill: bool, _native_kr_book_proof=None, _skip_us_exact_replay=False) -> str:
        if authoritative_fill is not True or not isinstance(observation,SettlementObservation):
            raise SettlementConflict("ISOLATED_NATIVE_FILL_UNPROVEN")
        physical=self._physical(identity,symbol)
        i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
        o=asdict(observation);o["broker_trade_date"]=observation.broker_trade_date.isoformat();o["execution_price"]=str(observation.execution_price)
        if isinstance(observation,ExactKRCumulativeSellObservation):o["cumulative_notional"]=str(int(observation.cumulative_notional))
        body=dict(identity=i,symbol=symbol,attempt_id=attempt_id,observation=o)
        digest=_digest(body)
        if _native_kr_book_proof is not None:
            from .kr_sell_native_amount import verify_native_kr_book_proof
            if not isinstance(observation,ExactKRCumulativeSellObservation) or not verify_native_kr_book_proof(_native_kr_book_proof,body=body):
                raise SettlementConflict("ISOLATED_KR_BOOK_PROOF_UNPROVEN")
            if self._exact_terminal_kr_pb1_replay(identity,physical,attempt_id,observation,body,digest):return digest
        elif not _skip_us_exact_replay and self._exact_terminal_us_standard_replay(identity,physical,attempt_id,observation,body,digest):return digest
        with self.engine.begin() as conn:
            self._locked_scope(conn,physical,identity.trading_epoch_id)
            self._check_observation(conn,identity,physical,attempt_id,observation,receiving=True,native_proof=_native_kr_book_proof,body=body)
            row=conn.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one_or_none()
            if row is None:
                conn.execute(self.g.receipts.insert().values(**physical,attempt_id=attempt_id,digest=digest,body=body,state="PENDING",
                    native_kr_book_proof=_native_kr_book_proof))
            elif row["body"]!=body:
                raise SettlementConflict("ISOLATED_RECEIPT_DIGEST_CONFLICT")
            elif _native_kr_book_proof is not None:
                from .kr_sell_native_amount import verify_native_kr_book_proof
                # Same exact source row from a later complete book is a
                # replay. Do not overwrite provenance or bless a raw receipt.
                if not verify_native_kr_book_proof(row["native_kr_book_proof"],body=body):
                    raise SettlementConflict("ISOLATED_KR_BOOK_PROOF_CONFLICT")
                if identity.strategy_owner=="KR_INFINITE" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"):
                    self._check_observation(conn,identity,physical,attempt_id,observation,receiving=True,
                                            native_proof=row["native_kr_book_proof"],body=body)
        return digest

    def drain(self, digest: str, *, lock_timeout_ms=None) -> str:
        from .recovery_budget import receipt_lock_config
        prepare=receipt_lock_config(lock_timeout_ms)
        with self.engine.connect() as conn:
            receipt=conn.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one()
        body,identity,obs,attempt,physical=_decode_sell_receipt(receipt,digest)
        if receipt["state"]!="PENDING":
            if identity.strategy_owner=="KR_INFINITE" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"):
                with self.engine.begin() as conn:
                    if prepare is not None:prepare(conn)
                    self._locked_scope(conn,physical,identity.trading_epoch_id)
                    self._check_observation(conn,identity,physical,attempt,obs,native_proof=receipt["native_kr_book_proof"],body=body)
            return receipt["state"]
        # Explicit validation-only first ordinal2 partial economics must be
        # freshly inserted by the ORIGINAL settle_atomic invocation. A
        # retained app-only zero watermark cannot masquerade as a new row
        # after INSERT ON CONFLICT DO NOTHING. No new SQL/lock sequence.
        from trader.settlement.core import canonical_settlement_key,_evidence_id
        from trader.settlement.schema import applications as app_table,evidence as ev_table
        auth=getattr(self.g,"_us_standard_tp1_fixture",None)
        cold=getattr(self,"_cold_selected_history_receipt",None)
        if cold is not None:
            from us_tp1_cold_history_receipt_0102 import ColdSelectedUSReceiptValidator
            if type(cold) is not ColdSelectedUSReceiptValidator or cold.bound_inbox is not self or cold.g is not self.g or auth is not None:
                raise SettlementConflict("US_STANDARD_TP1_THIRD_RECEIPT_PREFIX_UNPROVEN")
        observe_inserts=(identity.market=="US" and identity.strategy_owner=="US_STANDARD"
            and identity.action=="SELL:TAKE_PROFIT_TP1" and (getattr(getattr(auth,"second",None),"partial_mode",False) is True
                or getattr(auth,"third",None) is not None or cold is not None))
        witness_conn=[];insert_writes=[]
        def tracked_prepare(conn):
            witness_conn.append(conn)
            if prepare is not None:prepare(conn)
        def observe_insert(conn,cursor,statement,parameters,context,executemany):
            if witness_conn!=[conn]:return
            compiled=getattr(context,"compiled",None);stmt=getattr(compiled,"statement",None);table=getattr(stmt,"table",None)
            if getattr(stmt,"is_insert",False) is not True or (table is not app_table and table is not ev_table):return
            cp=getattr(context,"compiled_parameters",None)
            same=bool(not executemany and isinstance(cp,list) and len(cp)==1
                and cp[0].get("settlement_key")==canonical_settlement_key(obs)
                and (table is app_table or cp[0].get("evidence_id")==_evidence_id(obs)))
            insert_writes.append((table.name,cursor.rowcount,same))
        def exact_first_inserts(conn):
            return observe_inserts and witness_conn==[conn] and insert_writes==[(app_table.name,1,True),(ev_table.name,1,True)]
        def typed_second_required(conn):
            # Exact selected validation-only canonical TP1 ordinal. A
            # missing second marker must not fall through to native replay.
            if (identity.market!="US" or identity.strategy_owner!="US_STANDARD"
                    or identity.action!="SELL:TAKE_PROFIT_TP1" or identity.action_instance is not None
                    or getattr(self.g,"us_standard_tp1_second_proofs",None) is None):
                return False
            t=conn.execute(sa.select(self.g.attempts.c.attempt_no,self.g.attempts.c.action_key,self.g.attempts.c.client_order_key).where(
                self.g.attempts.c.attempt_id==attempt)).one_or_none()
            marker=conn.execute(sa.select(self.g.us_standard_tp1_second_proofs.c.attempt_id).where(
                self.g.us_standard_tp1_second_proofs.c.attempt_id==attempt)).scalar_one_or_none()
            if t is None or t.action_key!=identity.action_key or type(t.attempt_no) is not int:
                raise SettlementConflict("US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN")
            first=conn.execute(sa.select(self.g.us_standard_tp1_proofs.c.attempt_id).where(
                self.g.us_standard_tp1_proofs.c.market=="US",self.g.us_standard_tp1_proofs.c.account==identity.account_id,
                self.g.us_standard_tp1_proofs.c.cycle==identity.lifecycle_id,self.g.us_standard_tp1_proofs.c.stage=="TP1")).scalar_one_or_none()
            third_table=getattr(self.g,"us_standard_tp1_third_proofs",None)
            third=None if third_table is None else conn.execute(sa.select(third_table.c.attempt_id).where(
                third_table.c.attempt_id==attempt)).scalar_one_or_none()
            if t.attempt_no==1 and marker is None and third is None and first in (None,attempt) and ":R2:" not in str(t.client_order_key) and ":R3:" not in str(t.client_order_key):return False
            if t.attempt_no==3:
                if third!=attempt or marker is not None or first is None or first==attempt:
                    raise SettlementConflict("US_STANDARD_TP1_THIRD_RECEIPT_PREFIX_UNPROVEN")
                # Stored third verifies the exact independently retained
                # second and first actual terminal witness, not this query.
                return 3
            if t.attempt_no!=2 or marker!=attempt or third is not None or first is None or first==attempt:
                raise SettlementConflict("US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN")
            return 2
        def apply(conn, observation, decision):
            custody=self._locked_scope(conn,physical,identity.trading_epoch_id)
            r=self._check_observation(conn,identity,physical,attempt,observation,native_proof=receipt["native_kr_book_proof"],body=body)
            if r["filled"]+decision.qty_delta!=observation.cumulative_qty or custody["holding"]<decision.qty_delta or (r["terminal"] and decision.qty_delta):
                raise SettlementConflict("ISOLATED_FILL_DELTA_CONFLICT")
            full=observation.cumulative_qty==r["requested"]
            needs_second=typed_second_required(conn)
            from .original_ack_identity import standard_us_numeric_receipt
            if (standard_us_numeric_receipt(observation.market,observation.strategy_owner,observation.broker_order_no)
                    and decision.qty_delta==0 and decision.notional_delta==0 and r["terminal"]==full):
                # Native ordinal2 prototype admits no new PENDING replay
                # as completion. Exact historic APPLIED drain remains audit.
                if needs_second:raise SettlementConflict("US_STANDARD_TP1_THIRD_RECEIPT_REPLAY_UNPROVEN" if needs_second==3 else "US_STANDARD_TP1_SECOND_RECEIPT_REPLAY_UNPROVEN")
                # A new ordinary raw witness of identical economics is audit-only.
                return
            base_qty=0
            # Validation-only exact ordinary second full receipt. Base
            # is read from verified retained first terminal receipt/cancel.
            if needs_second:
                from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
                from .us_standard_tp1_second_fixture import USStandardTP1SecondFixture
                from .us_standard_tp1_third_fixture import USStandardTP1ThirdFixture
                authority=getattr(self.g,"_us_standard_tp1_fixture",None)
                reason="US_STANDARD_TP1_THIRD_RECEIPT_PREFIX_UNPROVEN" if needs_second==3 else "US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"
                if cold is not None:
                    # Explicit receipt-only isolated historical validation; no
                    # reservation/preIO/gateway route is attached. Exact selected
                    # third only, same original INSERT1/1+writer transaction.
                    if needs_second!=3 or authority is not None:raise SettlementConflict(reason)
                    selected=cold
                else:
                    selected=getattr(authority,"third" if needs_second==3 else "second",None)
                    if (type(authority) is not USStandardTP1FixtureRoute
                            or type(selected) is not (USStandardTP1ThirdFixture if needs_second==3 else USStandardTP1SecondFixture)):
                        raise SettlementConflict(reason)
                base_qty=selected.receipt_base(conn,identity,attempt,receipt,observation,first_insert_witness=exact_first_inserts(conn))
                if type(base_qty) is not int or base_qty<=0 or needs_second==3 and base_qty!=2:
                    raise SettlementConflict(reason)
            if identity.market=="US" and identity.strategy_owner=="TQQQ_INFINITE":
                from .tqqq_exit_ledger import verified_partial_attempt_base
                from .decision_events import Scope
                action=conn.execute(sa.select(self.g.actions.c.filled_qty_before_attempt).where(
                    self.g.actions.c.action_key==identity.action_key)).scalar_one_or_none()
                if action:
                    # The previous attempt's confirmed quantity is not a
                    # duplicate fill in the continuation's native receipt.
                    if self._tqqq_stage_tables is None:raise SettlementConflict("TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN")
                    pr=conn.execute(sa.select(self.g.tqqq_exit_proofs.c.payload).where(self.g.tqqq_exit_proofs.c.attempt_id==attempt)).scalar_one_or_none()
                    try:
                        market,account,day,epoch=pr["data"]["scope"]
                        if (market!="US" or date.fromisoformat(day)!=identity.trade_date or epoch!=identity.trading_epoch_id
                            or sha256(account.encode()).hexdigest()!=identity.account_id):raise ValueError("scope mismatch")
                        scope=Scope(market,account,identity.trade_date,epoch)
                    except (KeyError,TypeError,AttributeError,ValueError) as exc:raise SettlementConflict("TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN") from exc
                    base_qty=verified_partial_attempt_base(conn,self.g,identity=identity,attempt_id=attempt,scope=scope,
                        outcomes=self._tqqq_stage_tables[0],events=self._tqqq_stage_tables[1])
                    if base_qty is None or base_qty!=action:raise SettlementConflict("TQQQ_PARTIAL_EXIT_LINEAGE_UNPROVEN")
            snap=self.g.claims.record_observation(identity,attempt_id=attempt,state="FILLED" if full else "PARTIALLY_FILLED",cumulative_filled_qty=observation.cumulative_qty,authoritative=True,_conn=conn)
            if snap.cumulative_filled_qty!=base_qty+observation.cumulative_qty or (full and snap.active_attempt_id is not None):
                raise SettlementConflict("ISOLATED_NATIVE_CLAIM_DELTA_CONFLICT")
            conn.execute(self.g.reservations.update().where(self.g.reservations.c.attempt_id==attempt).values(filled=observation.cumulative_qty,terminal=full))
            if self._cash_gate is not None and decision.qty_delta>0:
                # A SELL can alter broker spendable funds. Invalidate the
                # shared cash revision atomically with the economic delta;
                # do not credit a theoretical amount or clear BUY reserves.
                key={k:v for k,v in physical.items() if k!="symbol"}
                cash=self.g._locked(conn,self._cash_gate.cash,key,"spendable_micros")
                if cash is None or cash["epoch"]!=identity.trading_epoch_id or cash["currency"]!=observation.currency:
                    raise SettlementConflict("SELL_CASH_SCOPE_UNPROVEN")
                conn.execute(self._cash_gate.cash.update().where(self.g._where(self._cash_gate.cash,key)).values(
                    uncertain=True,revision=cash["revision"]+1))
            remaining=custody["holding"]-decision.qty_delta
            reason = (custody["uncertain_reason"] or "UNCLASSIFIED_CUSTODY_FENCE") if custody["uncertain"] else "FILL_REQUIRES_FRESH_CUSTODY"
            conn.execute(self.g.custody.update().where(self.g._where(self.g.custody,physical)).values(holding=remaining,orderable=min(custody["orderable"],remaining),uncertain=True,
                       uncertain_reason=reason,revision=custody["revision"]+1))
        # Receipt acknowledgement now commits with native evidence, custody,
        # cash and watermark. Legacy PENDING after a former split commit can
        # still replay through the same immutable evidence key.
        from .original_ack_identity import standard_us_numeric_receipt
        def validate_replay(conn,observation):
            self._locked_scope(conn,physical,identity.trading_epoch_id)
            self._check_observation(conn,identity,physical,attempt,observation,native_proof=receipt["native_kr_book_proof"],body=body)
            ordinal=typed_second_required(conn)
            if ordinal:raise SettlementConflict("US_STANDARD_TP1_THIRD_RECEIPT_REPLAY_UNPROVEN" if ordinal==3 else "US_STANDARD_TP1_SECOND_RECEIPT_REPLAY_UNPROVEN")
        def finalize(conn,observation,replayed):
            self._locked_scope(conn,physical,identity.trading_epoch_id)
            if replayed:
                ordinal=typed_second_required(conn)
                if ordinal:raise SettlementConflict("US_STANDARD_TP1_THIRD_RECEIPT_REPLAY_UNPROVEN" if ordinal==3 else "US_STANDARD_TP1_SECOND_RECEIPT_REPLAY_UNPROVEN")
            _finalize_receipt(conn,self.g.receipts,receipt,replayed=replayed)
        if observe_inserts:sa.event.listen(self.engine,"after_cursor_execute",observe_insert)
        try:
            settle_atomic(self.engine,obs,apply,validate_replay=validate_replay if standard_us_numeric_receipt(
                obs.market,obs.strategy_owner,obs.broker_order_no) else None,finalize_receipt=finalize,
                prepare_transaction=tracked_prepare if observe_inserts else prepare)
        finally:
            if observe_inserts:sa.event.remove(self.engine,"after_cursor_execute",observe_insert)
        return "APPLIED"
