"""S08 isolated final send fence with durable possible-send state.

No real transport adapter or order method exists. The fake request records only
an in-memory observation. An issued attempt is never re-armed after interruption,
including the ambiguous gap before any transport was actually invoked.
An exact consumed permit can mark a balance-denied attempt before transport;
the marker is evidence only, not authority to release or re-arm a claim.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from threading import Lock
from uuid import uuid4

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .reservation_gateway import IsolatedReservationGateway
from .kr_ack_evidence import KRSubmitIntent
from .kr_session_gate import IsolatedKRSessionGate,select_isolated_session_gate, session_fence_status


@dataclass(frozen=True)
class _Permit:
    token: str
    scope: Scope
    identity: SemanticActionIdentity
    symbol: str
    attempt_id: str
    writer_term: int
    snapshot_id: str
    kr_quote_deadline: datetime | None = None
    kr_expected_custody: tuple[int,int] | None = None
    kr_infinite_stage: tuple | None = None


class FakeTransport:
    """No network, no generic callable, deterministic simulated evidence only."""
    def __init__(self,mode="ok",*,entered=None,release=None):
        if mode not in {"ok","lost_ack","before_send","after_send"}:raise ValueError("unknown fake mode")
        self.mode=mode
        self.requests=[]
        self.entered=entered
        self.release=release
    def _send(self,attempt_id):
        if self.mode=="before_send":raise RuntimeError("simulated stop before fake request")
        self.requests.append(attempt_id)
        if self.entered is not None:self.entered.set()
        if self.release is not None and not self.release.wait(5):raise RuntimeError("fake transport test gate timeout")
        if self.mode=="after_send":raise RuntimeError("simulated stop after fake request")
        return "FAKE_ACK_LOST" if self.mode=="lost_ack" else "FAKE_ACK_OBSERVED"


class IsolatedPreIOFence:
    def __init__(self,gateway: IsolatedReservationGateway, *, us_session_gate=None, kr_session_gate=None,native_quote_fence=None,native_outcomes=None,native_events=None):
        if not isinstance(gateway,IsolatedReservationGateway):raise ValueError("isolated gateway required")
        self.g=gateway
        self._session=select_isolated_session_gate(us_session_gate,kr_session_gate)
        if native_quote_fence is not None and (type(native_quote_fence) is not NativeQuoteGenerationFence or
                self._session is None or not isinstance(native_outcomes,sa.Table) or not isinstance(native_events,sa.Table)):
            raise ValueError("exact native linked decision fence required")
        self._native=native_quote_fence;self._native_outcomes=native_outcomes;self._native_events=native_events
        self._issued={}
        self._lock=Lock()
        # Per-gateway immutable SQL syntax only. Every call still executes
        # fresh reads under the original writer/custody/reservation locks.
        self._ordinary_reservation_queries,self._ordinary_attempt_query=self._build_ordinary_checks()

    def _build_ordinary_checks(self):
        g=self.g;r,receipt=g.reservations,g.receipts
        physical={k:sa.bindparam("preio_"+k,type_=r.c[k].type) for k in ("market","account","symbol")}
        attempt=sa.bindparam("preio_attempt",type_=r.c.attempt_id.type)
        pending=sa.exists(sa.select(receipt.c.digest).where(g._where(receipt,physical),
            receipt.c.state.in_(("PENDING","CONFLICT"))))
        base=sa.select(r).where(r.c.attempt_id==attempt,~pending)
        other=r.alias("other_native_sell")
        kr=base.where(~sa.exists(sa.select(other.c.attempt_id).where(
            g._where(other,physical),other.c.attempt_id!=attempt,other.c.terminal.is_(False))))
        actions,attempts=g.actions,g.attempts
        action=sa.bindparam("preio_action",type_=actions.c.action_key.type)
        active=sa.select(attempts).select_from(actions.join(attempts,
            actions.c.action_key==attempts.c.action_key)).where(
            actions.c.action_key==action,actions.c.active_attempt_id==attempt,
            attempts.c.attempt_id==attempt).with_for_update(of=(actions,attempts))
        return (base.with_for_update(),kr.with_for_update()),active

    def _check(self,conn,scope,identity,symbol,attempt,term,snapshot,kr_expected_custody=None,kr_infinite_stage=None):
        physical=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest(),symbol=symbol)
        if identity.env!="practice" or identity.market!=scope.market or identity.account_id!=physical["account"] or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date:
            return None
        writer=self.g._locked(conn,self.g.writer,{k:v for k,v in physical.items() if k!="symbol"},"term")
        if writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=term:return None
        custody=self.g._locked(conn,self.g.custody,physical,"holding")
        if custody is None or custody["uncertain"] or custody["snapshot_id"]!=snapshot:return None
        if kr_expected_custody is not None:
            if (custody["holding"],custody["orderable"]) != kr_expected_custody:return None
        if identity.strategy_owner=="KR_INFINITE" and symbol=="122630" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"):
            buy=self.g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
            if buy is None or conn.execute(sa.select(buy.c.attempt_id).where(
                self.g._where(buy,physical),buy.c.terminal.is_(False)).limit(1)).first():return None
        # The writer and custody locks serialize receipt ingestion and
        # reservation changes for this scope. Keep the reservation lock while
        # proving absence of pending/conflicting receipts in the same query.
        ordinary=(scope.market=="KR" and identity.strategy_owner=="PB1" and symbol!="122630"
                  or scope.market=="US" and identity.strategy_owner=="US_STANDARD" and symbol!="TQQQ")
        if ordinary:
            params={"preio_"+k:v for k,v in physical.items()}
            params["preio_attempt"]=attempt
            query=self._ordinary_reservation_queries[kr_expected_custody is not None]
            r=conn.execute(query,params).mappings().one_or_none()
        else:
            pending=sa.exists(sa.select(self.g.receipts.c.digest).where(
                self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))))
            r_query=sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==attempt,~pending)
            if kr_expected_custody is not None:
                other=self.g.reservations.alias("other_native_sell")
                r_query=r_query.where(~sa.exists(sa.select(other.c.attempt_id).where(
                    self.g._where(other,physical),other.c.attempt_id!=attempt,other.c.terminal.is_(False))))
            r=conn.execute(r_query.with_for_update()).mappings().one_or_none()
        if (r is None or r["action_key"]!=identity.action_key or r["terminal"] or r["filled"]!=0 or r["writer_term"]!=term
                or any(r[k]!=v for k,v in physical.items())):return None
        # Both native claim rows remain locked. The join proves the exact
        # active attempt in one round trip, after the reservation lock. A
        # missing or conflicting claim is still denied rather than repaired.
        if ordinary:
            t=conn.execute(self._ordinary_attempt_query,dict(preio_action=identity.action_key,
                preio_attempt=attempt)).mappings().one_or_none()
        else:
            actions,attempts=self.g.actions,self.g.attempts
            t=conn.execute(sa.select(attempts).select_from(actions.join(attempts,
                actions.c.action_key==attempts.c.action_key)).where(
                actions.c.action_key==identity.action_key,actions.c.active_attempt_id==attempt,
                attempts.c.attempt_id==attempt).with_for_update(of=(actions,attempts))).mappings().one_or_none()
        if t is None:return None
        if identity.strategy_owner=="KR_INFINITE" and identity.action=="SELL:KR_INFINITE:FINAL_EXIT":
            if kr_infinite_stage is None:return None
            from .kr_infinite_exit_ledger import read_kr_infinite_first_exit
            prior=read_kr_infinite_first_exit(conn,self.g,scope=scope,cycle=identity.lifecycle_id,
                outcomes=kr_infinite_stage[2],events=kr_infinite_stage[3])
            if (prior.status!="KR_INF_INITIAL_EXIT_VERIFIED" or prior.digest!=kr_infinite_stage[0]
                    or prior.portfolio_epoch!=kr_infinite_stage[1] or prior.residual!=custody["holding"]
                    or r["requested"]!=custody["holding"]):
                return None
        from .us_runner_stage_ledger import is_runner_action,linked_runner_current
        runner_link=None
        if is_runner_action(identity):
            if self._native is None or self._session is None:return None
            runner_link=linked_runner_current(conn,self.g,scope=scope,identity=identity,symbol=symbol,
                attempt_id=attempt,custody=custody,outcomes=self._native_outcomes,
                events=self._native_events,now=self._session.clock(),return_quote=True)
            if not runner_link:return None
        if identity.strategy_owner=="TQQQ_INFINITE" and identity.action_instance is not None:
            from .tqqq_exit_ledger import linked_stage_current
            if self._native is None or not linked_stage_current(conn,self.g,scope=scope,identity=identity,symbol=symbol,
                    attempt_id=attempt,custody=custody,outcomes=self._native_outcomes,events=self._native_events):return None
        # Freshness is checked under these same locks immediately before arming
        # or dispatch, after the exact attempt/journal has been identified.
        return t,custody,runner_link

    def arm(self,*,scope:Scope,identity:SemanticActionIdentity,symbol:str,attempt_id:str,
            writer_term:int,custody_snapshot_id:str,verified_fresh_quote:bool,kr_intent:KRSubmitIntent|None=None,
            kr_quote_deadline:datetime|None=None,kr_expected_custody:tuple[int,int]|None=None,kr_infinite_stage=None) -> _Permit|None:
        """Persist possible-send before exposing a one-use process-local permit."""
        if (verified_fresh_quote is not True or not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or type(writer_term) is not int or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,custody_snapshot_id))):return None
        if self._session is not None and not self._session.allows(scope,entry=False):return None
        if (identity.strategy_owner=="KR_INFINITE" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT")
                and (symbol!="122630" or kr_quote_deadline is None or kr_expected_custody is None or kr_intent is None)):
            return None
        if kr_quote_deadline is not None or kr_expected_custody is not None:
            if (not isinstance(self._session,IsolatedKRSessionGate) or scope.market!="KR"
                    or not ((identity.strategy_owner=="PB1" and symbol!="122630")
                        or (identity.strategy_owner=="KR_INFINITE" and symbol=="122630"
                            and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT")))
                    or not isinstance(kr_intent,KRSubmitIntent)
                    or not isinstance(kr_quote_deadline,datetime) or kr_quote_deadline.tzinfo is None
                    or kr_quote_deadline.utcoffset() is None or self._session.clock()>kr_quote_deadline
                    or not isinstance(kr_expected_custody,tuple) or len(kr_expected_custody)!=2
                    or any(type(v) is not int or v<0 for v in kr_expected_custody)
                    or kr_expected_custody[1]>kr_expected_custody[0]):return None
        if identity.strategy_owner=="KR_INFINITE" and identity.action=="SELL:KR_INFINITE:FINAL_EXIT":
            if (not isinstance(kr_infinite_stage,tuple) or len(kr_infinite_stage)!=4
                    or not isinstance(kr_intent,KRSubmitIntent) or kr_infinite_stage[1]!=kr_intent.portfolio_epoch_id):return None
        elif kr_infinite_stage is not None:return None
        permit=_Permit(uuid4().hex,scope,identity,symbol,attempt_id,writer_term,custody_snapshot_id,kr_quote_deadline,kr_expected_custody,kr_infinite_stage)
        with self.g.engine.begin() as conn:
            checked=self._check(conn,scope,identity,symbol,attempt_id,writer_term,custody_snapshot_id,kr_expected_custody,kr_infinite_stage)
            if checked is None:return None
            t,custody,runner_link=checked
            if t["attempt_state"]!="CREATED":return None
            if self._session is not None and not self._session.allows(scope,entry=False):return None
            if kr_quote_deadline is not None and self._session.clock()>kr_quote_deadline:return None
            prior=conn.execute(sa.select(self.g.dispatch_journal.c.attempt_id).where(self.g.dispatch_journal.c.attempt_id==attempt_id)).scalar_one_or_none()
            if prior is not None:return None
            native_intent=None
            if kr_intent is not None:
                if not isinstance(kr_intent,KRSubmitIntent):return None
                try:native_intent=kr_intent.freeze(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=t["client_order_key"],requested_qty=t["requested_qty"])
                except (ValueError,TypeError,AttributeError):return None
            if self._native is not None:
                linked=runner_link if runner_link is not None else self._native.linked_item(conn,self._native_outcomes,self._native_events,identity=identity,attempt_id=attempt_id,symbol=symbol)
                if not self._native.linked_current(linked,self._session.clock()):return None
            from .balance_custody_evidence import account_balance_current
            if not account_balance_current(custody,scope,identity,writer_term,self._session.clock if self._session is not None else None,conn=conn,gateway=self.g):
                return None
            # Durable UNKNOWN before any transport, so crash never releases a
            # potentially sent order as a fresh native CREATED claim.
            self.g.claims.record_observation(identity,attempt_id=attempt_id,state="UNRESOLVED",cumulative_filled_qty=None,authoritative=False,_conn=conn)
            conn.execute(self.g.dispatch_journal.insert().values(attempt_id=attempt_id,token_digest=sha256(permit.token.encode()).hexdigest(),action_key=identity.action_key,writer_term=writer_term,snapshot_id=custody_snapshot_id,status="POSSIBLE_SEND",kr_native_intent=native_intent))
        with self._lock:self._issued[permit.token]=permit
        return permit

    def _record_balance_no_transport(self,conn,permit,t,custody):
        """Only called inside dispatch with the consumed exact permit and locked
        matching POSSIBLE_SEND journal, before entering any transport.
        Keep reservation and unresolved claim conservative for separate recovery.
        """
        g=self.g
        ordinary=(permit.scope.market=="KR" and permit.identity.strategy_owner=="PB1" and permit.symbol!="122630"
            or permit.scope.market=="US" and permit.identity.strategy_owner=="US_STANDARD" and permit.symbol!="TQQQ")
        if (not ordinary or not custody["snapshot_id"].startswith("account-balance-")
                or t["authoritative"] is not False or t["cumulative_filled_qty"] is not None):
            return "FINAL_PREIO_FENCED"
        for table in (g.ack_bindings,g.receipts,g.cancel_proofs):
            if conn.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==permit.attempt_id).limit(1)).scalar_one_or_none() is not None:
                return "FINAL_PREIO_FENCED"
        result=conn.execute(g.dispatch_journal.update().where(
            g.dispatch_journal.c.attempt_id==permit.attempt_id,
            g.dispatch_journal.c.status=="POSSIBLE_SEND",
            g.dispatch_journal.c.token_digest==sha256(permit.token.encode()).hexdigest()
        ).values(status="PROVEN_NO_TRANSPORT_BALANCE"))
        if result.rowcount!=1:
            raise RuntimeError("isolated no-transport evidence journal changed")
        return "FINAL_BALANCE_NO_TRANSPORT_RECORDED"

    def dispatch_fake(self,permit: _Permit,transport: FakeTransport,*,verified_fresh_quote:bool) -> str:
        if not isinstance(permit,_Permit) or type(transport) is not FakeTransport:return "PERMIT_INVALID"
        with self._lock:
            if self._issued.get(permit.token) is not permit:return "PERMIT_INVALID_OR_SPENT"
            del self._issued[permit.token] # consumed before any check or fake request
        if verified_fresh_quote is not True:return "FINAL_QUOTE_UNPROVEN"
        with self.g.engine.begin() as conn:
            checked=self._check(conn,permit.scope,permit.identity,permit.symbol,permit.attempt_id,permit.writer_term,permit.snapshot_id,permit.kr_expected_custody,permit.kr_infinite_stage)
            if checked is None:return "FINAL_PREIO_FENCED"
            t,custody,runner_link=checked
            if t["attempt_state"]!="UNRESOLVED":return "FINAL_PREIO_FENCED"
            j=conn.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==permit.attempt_id).with_for_update()).mappings().one_or_none()
            if (j is None or j["status"]!="POSSIBLE_SEND" or j["token_digest"]!=sha256(permit.token.encode()).hexdigest() or j["writer_term"]!=permit.writer_term or j["snapshot_id"]!=permit.snapshot_id or j["action_key"]!=permit.identity.action_key):return "FINAL_PREIO_FENCED"
            from .balance_custody_evidence import account_balance_current
            clock=self._session.clock if self._session is not None else None
            if not account_balance_current(custody,permit.scope,permit.identity,permit.writer_term,clock,conn=conn,gateway=self.g):
                return self._record_balance_no_transport(conn,permit,t,custody)
            # The account writer lock is held across the fake request. If this
            # transaction rolls back after transport, POSSIBLE_SEND remains.
            if self._session is not None and not self._session.allows(permit.scope,entry=False):return session_fence_status(self._session,"FINAL")
            if permit.kr_quote_deadline is not None and self._session.clock()>permit.kr_quote_deadline:return "FINAL_KR_QUOTE_FENCED"
            if self._native is not None:
                linked=runner_link if runner_link is not None else self._native.linked_item(conn,self._native_outcomes,self._native_events,identity=permit.identity,attempt_id=permit.attempt_id,symbol=permit.symbol)
                if not self._native.linked_current(linked,self._session.clock()):return "FINAL_NATIVE_QUOTE_FENCED"
            if not account_balance_current(custody,permit.scope,permit.identity,permit.writer_term,clock,conn=conn,gateway=self.g):
                return self._record_balance_no_transport(conn,permit,t,custody)
            result=transport._send(permit.attempt_id)
            conn.execute(self.g.dispatch_journal.update().where(self.g.dispatch_journal.c.attempt_id==permit.attempt_id).values(status=result))
        return result
