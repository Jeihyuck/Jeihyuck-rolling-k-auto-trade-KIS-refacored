"""S08 initial BUY fake-only pre-I/O fence. Durable ambiguity before transport.

Cash and custody are rechecked under the same account writer lock both before
arming and before the one-shot fake request; absence of an ACK never re-arms.
Fresh quote/eligibility/cash proof is supplied only by isolated fixtures.
"""
from dataclasses import dataclass,replace,asdict
from datetime import datetime
from hashlib import sha256
from threading import Lock
from uuid import uuid4
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope,Lane
from .decision_payload import _dump,_scope,encode,event_identity
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .buy_cash_gate import IsolatedBuyCashGate
from .preio_fence import FakeTransport
from .buy_risk_preio import BuyRiskPreIOProof,check_risk_before_fake_send
from .kr_ack_evidence import freeze_buy_intent, _digest as kr_digest
from .kr_session_gate import select_isolated_session_gate, session_fence_status


@dataclass(frozen=True)
class _BuyPermit:
    token: str
    scope: Scope
    identity: SemanticActionIdentity
    symbol: str
    attempt_id: str
    writer_term: int
    custody_snapshot_id: str
    cash_snapshot_id: str
    risk_proof: BuyRiskPreIOProof|None=None
    armed_at: datetime|None=None
    kr_native_intent: dict|None=None
    tqqq_proof_digest: str|None=None
    us_buy_quote_digest: str|None=None
    us_buy_arm_quote_digest: str|None=None

    def token_digest(self):
        if self.us_buy_quote_digest is not None:
            risk=self.risk_proof.digest() if self.risk_proof is not None else ""
            return sha256((self.token+":"+risk+":"+self.us_buy_quote_digest+":"+str(self.us_buy_arm_quote_digest)).encode()).hexdigest()
        if self.tqqq_proof_digest is not None:return sha256((self.token+":"+self.tqqq_proof_digest).encode()).hexdigest()
        if self.risk_proof is None:return sha256(self.token.encode()).hexdigest()
        return sha256((self.token+":"+self.risk_proof.digest()).encode()).hexdigest()


class IsolatedBuyPreIOFence:
    def __init__(self, cash_gate, *, us_session_gate=None, kr_session_gate=None, kr_buy_handoff=None,native_quote_fence=None,us_buy_handoff=None,tqqq_sell_handoff=None,kr_sell_handoff=None):
        if not isinstance(cash_gate, IsolatedBuyCashGate):
            raise ValueError("isolated cash gate required")
        self._session=select_isolated_session_gate(us_session_gate,kr_session_gate)
        self.buy, self.g = cash_gate, cash_gate.g
        self._kr_buy=kr_buy_handoff
        self._native_buy=kr_buy_handoff or us_buy_handoff
        self._tqqq_sell=tqqq_sell_handoff
        self._kr_sell=kr_sell_handoff
        if native_quote_fence is not None and (type(native_quote_fence) is not NativeQuoteGenerationFence or self._session is None or self._native_buy is None):
            raise ValueError("exact isolated native BUY linked fence required")
        self._native_quote_fence=native_quote_fence
        self._issued, self._lock = {}, Lock()

    def _native(self,c,p,r,now,custody):
        if self._kr_buy is None:return p.kr_native_intent is None and not r["native_kr_order_required"]
        if not r["native_kr_order_required"]:return False
        if p.kr_native_intent is None:return False
        o,e=self._kr_buy.outcomes,self._kr_buy.inbox.events
        row=c.execute(sa.select(o).select_from(o.join(e,e.c.identity==o.c.identity)).where(
            o.c.attempt_id==p.attempt_id,o.c.action_key==p.identity.action_key,
            e.c.state=="DONE",e.c.digest==o.c.digest,e.c.symbol==p.symbol).with_for_update(of=o)).mappings().one_or_none()
        try:
            if p.identity.strategy_owner=="KR_INFINITE":
                from .kr_infinite_add import freeze_infinite_buy_intent
                payload=r["native_infinite_buy_proof"];data=payload["data"]
                if (payload["digest"]!=row["native_evidence"] or data["event_id"]!=row["identity"]
                        or data["event_digest"]!=row["digest"] or data["price_micros"]!=r["price_micros"]
                        or data["qty"]!=r["qty"] or data["fee_micros"]!=r["fee_micros"]
                        or data["cash_snapshot_id"]!=p.cash_snapshot_id or data["custody_snapshot_id"]!=p.custody_snapshot_id
                        or row["client_key"]!=r["client_key"]
                        or (custody["holding"],custody["orderable"])!=(data["holding"],data["orderable"])
                        or now>datetime.fromisoformat(data["quote_deadline"]) or now>datetime.fromisoformat(data["cash_deadline"])):
                    return False
                if data.get("completed_cycle") is not None:
                    from .kr_infinite_cycle_close import linked_kr_successor_current
                    if self._kr_sell is None or not linked_kr_successor_current(c,self.buy,scope=p.scope,identity=p.identity,
                        attempt_id=p.attempt_id,data=data,outcomes=self._kr_sell.outcomes,events=e):return False
                other=self.buy.reserved.alias("earlier_infinite_unit")
                a=self.g.actions
                if c.execute(sa.select(other.c.attempt_id).select_from(other.join(a,a.c.action_key==other.c.action_key)).where(
                        self.g._where(other,dict(market="KR",account=p.identity.account_id,symbol=p.symbol)),
                        other.c.attempt_id!=p.attempt_id,other.c.infinite_trade_date.is_not(None),
                        a.c.lifecycle_id==p.identity.lifecycle_id,a.c.strategy_owner=="KR_INFINITE").limit(1)).first():
                    from .kr_infinite_unit_state import verify_next_kr_unit
                    if not verify_next_kr_unit(c,self.buy,scope=p.scope,proof_payload=payload,kr_stage_tables=(self._kr_sell.outcomes,e) if self._kr_sell is not None else None):return False
                return p.kr_native_intent==freeze_infinite_buy_intent(payload,identity=p.identity,symbol=p.symbol,
                    attempt_id=p.attempt_id,client_key=r["client_key"],requested_qty=r["qty"],
                    submitted_at=datetime.fromisoformat(p.kr_native_intent["submitted_at"]))
            if r["native_infinite_buy_proof"] is not None:return False
            proof=row["native_kr_buy_proof"]
            # Recheck the exact durable linked decision under the account writer.
            if (kr_digest(proof)!=row["native_kr_buy_digest"] or proof["evidence"]!=row["native_evidence"]
                    or proof["event_id"]!=row["identity"] or proof["event_digest"]!=row["digest"]
                    or proof["cash_snapshot_id"]!=p.cash_snapshot_id or proof["custody_snapshot_id"]!=p.custody_snapshot_id
                    or row["currency"]!="KRW" or row["qty"]!=r["qty"] or row["price_micros"]!=r["price_micros"]
                    or proof["price_micros"]!=r["price_micros"] or row["client_key"]!=r["client_key"]
                    or row["fee_micros"]!=r["fee_micros"] or now>datetime.fromisoformat(proof["quote_deadline"])):
                return False
            return p.kr_native_intent==freeze_buy_intent(proof,identity=p.identity,symbol=p.symbol,
                attempt_id=p.attempt_id,client_key=r["client_key"],requested_qty=r["qty"],
                submitted_at=datetime.fromisoformat(p.kr_native_intent["submitted_at"]))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def _tqqq(self,c,p,r,custody):
        if (p.identity.strategy_owner!="TQQQ_INFINITE" or p.scope.market!="US" or p.symbol!="TQQQ"
                or self._native_quote_fence is None or self._native_buy is None or self._kr_buy is not None or p.risk_proof is not None):return None
        try:
            proof=r["native_tqqq_buy_proof"];data=proof["data"];actual=sha256(_dump(data).encode()).hexdigest()
            i=asdict(p.identity);i["trade_date"]=p.identity.trade_date.isoformat()
            if (proof["kind"]!="TQQQ_NATIVE_BUY_V1" or proof["digest"]!=actual
                or p.tqqq_proof_digest is not None and p.tqqq_proof_digest!=actual
                or data["scope"]!=_scope(p.scope) or data["identity"]!=i or data["symbol"]!=p.symbol
                or data["qty"]!=r["qty"] or data["price_micros"]!=r["price_micros"] or data["fee_micros"]!=r["fee_micros"]
                or data["cash_snapshot_id"]!=p.cash_snapshot_id or data["custody_snapshot_id"]!=p.custody_snapshot_id
                or (data["holding"],data["orderable"])!=(custody["holding"],custody["orderable"])
                or r["client_key"]!=f"TQQQ_INF_V3:{p.identity.lifecycle_id}:{p.scope.trading_date.isoformat()}:BUY"
                or data["daily_committed_micros"]+r["qty"]*r["price_micros"]>data["daily_cap_micros"]
                or data["cycle_committed_micros"]+r["qty"]*r["price_micros"]>data["cycle_cap_micros"]
                or r["reserved_micros"]>data["available_micros"]):return None
            from .tqqq_native_buy import defensive_micro_budget_valid
            if not defensive_micro_budget_valid(data):return None
            now=self._session.clock()
            if now>datetime.fromisoformat(data["quote_deadline"]) or now>datetime.fromisoformat(data["cash_deadline"]):return None
            outcome=self._native_buy.outcomes;event=self._native_buy.inbox.events
            linked=self._native_quote_fence.linked_item(c,outcome,event,identity=p.identity,attempt_id=p.attempt_id,symbol=p.symbol)
            if not self._native_quote_fence.linked_current(linked,now):return None
            if (event_identity(linked[0])!=data["event_id"] or encode(linked[0])[1]!=data["event_digest"]
                or linked[1] is None or linked[1].isoformat()!=data["quote_deadline"]):return None
            evidence=c.execute(sa.select(outcome.c.native_evidence).where(outcome.c.attempt_id==p.attempt_id)).scalar_one_or_none()
            if evidence!=actual:return None
            if data.get("completed_cycle") is not None:
                from .tqqq_cycle_close import linked_successor_current
                if self._tqqq_sell is None or not linked_successor_current(c,self.buy,scope=p.scope,identity=p.identity,
                    attempt_id=p.attempt_id,data=data,outcomes=self._tqqq_sell.outcomes,events=event):return None
            if data["prior_state_digest"] is not None:
                from .tqqq_cycle_settlement import ready_tqqq_predecessor
                if ready_tqqq_predecessor(c,self.buy,proof_data=data,stage_tables=(self._tqqq_sell.outcomes,event) if self._tqqq_sell is not None else None)!=data["prior_state_digest"]:return None
            # No ordinary PB1 slot claim may be attached to the dedicated sleeve.
            if c.execute(sa.select(self.buy.slot_claims.c.attempt_id).where(self.buy.slot_claims.c.attempt_id==p.attempt_id)).first():return None
            return actual,data["cash_deadline"]
        except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError):return None

    def _check(self, c, p, risk_now=None):
        scope, ident = p.scope, p.identity
        key = dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        physical = dict(key,symbol=p.symbol)
        if (ident.env != "practice" or ident.market != scope.market or ident.account_id != key["account"]
                or ident.trading_epoch_id != scope.epoch or ident.trade_date != scope.trading_date):
            return None
        writer = self.g._locked(c,self.g.writer,key,"term")
        if writer is None or writer["epoch"] != scope.epoch or writer["term"] != p.writer_term:
            return None
        cash = self.g._locked(c,self.buy.cash,key,"spendable_micros")
        if (cash is None or cash["uncertain"] or cash["epoch"] != scope.epoch
                or cash["snapshot_id"] != p.cash_snapshot_id): return None
        if c.execute(sa.select(self.g.custody.c.symbol).where(self.g._where(self.g.custody,key),self.g.custody.c.uncertain_reason=="CANCEL_IDENTITY_CONFLICT").limit(1)).first():return None
        custody = self.g._locked(c,self.g.custody,physical,"holding")
        if (custody is None or custody["uncertain"] or (custody["holding"] != 0 and ident.strategy_owner not in ("KR_INFINITE","TQQQ_INFINITE"))
                or custody["snapshot_id"] != p.custody_snapshot_id): return None
        if c.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is not None:return None
        if c.execute(sa.select(self.g.reservations.c.attempt_id).where(self.g._where(self.g.reservations,physical),self.g.reservations.c.terminal.is_(False)).limit(1)).first() is not None:return None
        r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id==p.attempt_id).with_for_update()).mappings().one_or_none()
        if (r is None or r["terminal"] or r["action_key"]!=ident.action_key or r["epoch"]!=scope.epoch
                or r["writer_term"]!=p.writer_term or r["currency"]!=cash["currency"]
                or any(r[k]!=v for k,v in physical.items())):return None
        tq=None
        if ident.strategy_owner=="TQQQ_INFINITE":
            tq=self._tqqq(c,p,r,custody)
            if tq is None:return None
        elif r["native_tqqq_buy_proof"] is not None:return None
        if r["reserved_micros"] != r["qty"]*r["price_micros"]+r["fee_micros"]:return None
        if not self._native(c,p,r,self._session.clock() if self._kr_buy is not None else None,custody):return None
        if tq is None and not check_risk_before_fake_send(c,self.buy,key,r,scope,p.risk_proof,risk_now,cash["revision"]):return None
        binding=c.execute(sa.select(self.g.binding.c.symbol).where(self.g._where(self.g.binding,{**key,"epoch":scope.epoch,"owner":ident.strategy_owner,"lifecycle":ident.lifecycle_id}))).scalar_one_or_none()
        if binding!=p.symbol:return None
        reserved=c.execute(sa.select(sa.func.coalesce(sa.func.sum(self.buy.reserved.c.reserved_micros),0)).where(self.g._where(self.buy.reserved,key),self.buy.reserved.c.terminal.is_(False))).scalar_one()
        if reserved>cash["spendable_micros"]:return None
        a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==ident.action_key).with_for_update()).mappings().one_or_none()
        t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==p.attempt_id).with_for_update()).mappings().one_or_none()
        if (a is None or t is None or a["active_attempt_id"]!=p.attempt_id or t["action_key"]!=ident.action_key
                or a["target_qty"]!=r["qty"] or t["requested_qty"]!=r["qty"] or t["client_order_key"]!=r["client_key"]
                or t["cumulative_filled_qty"] not in (None,0)):return None
        if tq is not None:return dict(t)|{"tqqq_proof_digest":tq[0],"tqqq_cash_deadline":tq[1]}
        gate=getattr(self,"_prepared_protection",None)
        if gate is not None and ident.strategy_owner=="US_STANDARD":
            coverage=gate.current(c,p.risk_proof.holdings if isinstance(p.risk_proof,BuyRiskPreIOProof) else None,p.writer_term)
            if coverage is None:return None
            t=dict(t)|{"prepared_coverage":coverage}
        quote_guard=getattr(self,"_prepared_buy_quote",None)
        if quote_guard is not None and ident.strategy_owner=="US_STANDARD":
            proof=quote_guard.linked(c,p,r)
            if proof is None:return None
            t=dict(t)|{"prepared_buy_quote":proof}
        return t

    def _prepared_protection_current(self,c,p,t):
        gate=getattr(self,"_prepared_protection",None)
        if gate is None or p.identity.strategy_owner!="US_STANDARD":return True
        proof=t.get("prepared_coverage")
        return proof is not None and proof.live(gate.runtime,c)

    def _prepared_buy_quote_current(self,p,t):
        guard=getattr(self,"_prepared_buy_quote",None)
        if guard is None or p.identity.strategy_owner!="US_STANDARD":return True
        proof=t.get("prepared_buy_quote")
        return proof is not None and guard.live(proof,p.risk_proof,p.armed_at)

    def _prepared_buy_quote_still_current(self,p,t,check):
        guard=getattr(self,"_prepared_buy_quote",None)
        if guard is None or p.identity.strategy_owner!="US_STANDARD":return True
        proof=t.get("prepared_buy_quote")
        return proof is not None and guard.still_current(check,proof,p.risk_proof,p.armed_at,coverage=t.get("prepared_coverage"))

    def _native_generation_current(self,c,p,t):
        if self._native_quote_fence is None or p.identity.strategy_owner not in ("KR_INFINITE","TQQQ_INFINITE"):return True
        if p.identity.strategy_owner=="TQQQ_INFINITE" and (p.tqqq_proof_digest!=t.get("tqqq_proof_digest") or self._session.clock()>datetime.fromisoformat(t["tqqq_cash_deadline"])):return False
        linked=self._native_quote_fence.linked_item(c,self._native_buy.outcomes,self._native_buy.inbox.events,identity=p.identity,attempt_id=p.attempt_id,symbol=p.symbol)
        return self._native_quote_fence.linked_current(linked,self._session.clock())

    def _allows_buy_session(self,scope,identity):
        from .us_session_gate import IsolatedUSSessionGate
        if self._session is None:return True
        if isinstance(self._session,IsolatedUSSessionGate):
            return self._session.allows_buy(scope,infinite=identity.strategy_owner=="TQQQ_INFINITE")
        return self._session.allows(scope,entry=identity.strategy_owner!="TQQQ_INFINITE")

    def arm(self, *, scope, identity, symbol, attempt_id, writer_term, custody_snapshot_id,
            cash_snapshot_id, verified_fresh_quote, verified_entry_authorized, verified_fresh_cash, risk_proof=None, risk_now=None, kr_native_intent=None):
        if (verified_fresh_quote is not True or verified_entry_authorized is not True or verified_fresh_cash is not True
                or not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or type(writer_term) is not int or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,custody_snapshot_id,cash_snapshot_id))):return None
        if not self._allows_buy_session(scope,identity):return None
        p=_BuyPermit(uuid4().hex,scope,identity,symbol,attempt_id,writer_term,custody_snapshot_id,cash_snapshot_id,risk_proof,risk_now,kr_native_intent)
        with self.g.engine.begin() as c:
            t=self._check(c,p,risk_now)
            if t is None or t["attempt_state"]!="CREATED":return None
            if not self._allows_buy_session(scope,identity):return None
            j=self.g.dispatch_journal
            if c.execute(sa.select(j.c.attempt_id).where(j.c.attempt_id==attempt_id)).first() is not None:return None
            if identity.strategy_owner=="TQQQ_INFINITE":p=replace(p,tqqq_proof_digest=t.get("tqqq_proof_digest"))
            if not self._native_generation_current(c,p,t):return None
            check=self._prepared_buy_quote_current(p,t)
            if not check:return None
            if not self._prepared_protection_current(c,p,t):return None
            if t.get("prepared_coverage") is not None and not self._allows_buy_session(scope,identity):return None
            check=self._prepared_buy_quote_still_current(p,t,check)
            if not check:return None
            if t.get("prepared_buy_quote") is not None:
                coverage=t.get("prepared_coverage")
                if coverage is not None and not coverage.deadlines_current(check.checked_at):return None
                if not self._session.window.allows(scope,Lane.ENTRY,check.checked_at):return None
            audit={}
            if t.get("prepared_buy_quote") is not None:
                p=replace(p,us_buy_quote_digest=t["prepared_buy_quote"].digest,us_buy_arm_quote_digest=check.digest)
                audit=dict(us_buy_arm_evidence=check.payload,us_buy_arm_digest=check.digest)
            self.g.claims.record_observation(identity,attempt_id=attempt_id,state="UNRESOLVED",cumulative_filled_qty=None,authoritative=False,_conn=c)
            c.execute(j.insert().values(attempt_id=attempt_id,token_digest=p.token_digest(),action_key=identity.action_key,writer_term=writer_term,snapshot_id=custody_snapshot_id,status="POSSIBLE_SEND",kr_native_intent=p.kr_native_intent,**audit))
        with self._lock:self._issued[p.token]=p
        return p

    def dispatch_fake(self,p,transport,*,verified_fresh_quote,verified_entry_authorized,verified_fresh_cash,risk_proof=None,risk_now=None):
        if not isinstance(p,_BuyPermit) or type(transport) is not FakeTransport:return "PERMIT_INVALID"
        with self._lock:
            if self._issued.get(p.token) is not p:return "PERMIT_INVALID_OR_SPENT"
            del self._issued[p.token]
        if verified_fresh_quote is not True or verified_entry_authorized is not True or verified_fresh_cash is not True:
            return "FINAL_BUY_PROOF_UNPROVEN"
        if p.risk_proof is not None:
            if (risk_proof!=p.risk_proof or not isinstance(risk_now,datetime) or risk_now.tzinfo is None
                    or risk_now.utcoffset() is None or risk_now<p.armed_at):
                return "FINAL_BUY_RISK_PROOF_UNPROVEN"
        elif risk_proof is not None:return "FINAL_BUY_RISK_PROOF_UNPROVEN"
        with self.g.engine.begin() as c:
            t=self._check(c,p,risk_now)
            if t is None or t["attempt_state"]!="UNRESOLVED":return "FINAL_PREIO_FENCED"
            j=self.g.dispatch_journal
            row=c.execute(sa.select(j).where(j.c.attempt_id==p.attempt_id).with_for_update()).mappings().one_or_none()
            if (row is None or row["status"]!="POSSIBLE_SEND" or row["token_digest"]!=p.token_digest()
                    or row["action_key"]!=p.identity.action_key or row["writer_term"]!=p.writer_term
                    or row["snapshot_id"]!=p.custody_snapshot_id or row["kr_native_intent"]!=p.kr_native_intent):return "FINAL_PREIO_FENCED"
            quote_guard=getattr(self,"_prepared_buy_quote",None)
            if p.us_buy_quote_digest is not None and (quote_guard is None or not quote_guard.valid_arm_check(p,row)):
                return "FINAL_PREIO_FENCED"
            if not self._allows_buy_session(p.scope,p.identity):return session_fence_status(self._session,"FINAL")
            if not self._native_generation_current(c,p,t):return "FINAL_NATIVE_QUOTE_FENCED"
            check=self._prepared_buy_quote_current(p,t)
            if not check:return "FINAL_NATIVE_QUOTE_FENCED"
            if not self._prepared_protection_current(c,p,t):return "FINAL_PREIO_FENCED"
            if t.get("prepared_coverage") is not None and not self._allows_buy_session(p.scope,p.identity):return session_fence_status(self._session,"FINAL")
            check=self._prepared_buy_quote_still_current(p,t,check)
            if not check:return "FINAL_NATIVE_QUOTE_FENCED"
            if t.get("prepared_buy_quote") is not None:
                coverage=t.get("prepared_coverage")
                if coverage is not None and not coverage.deadlines_current(check.checked_at):return "FINAL_PREIO_FENCED"
                if not self._session.window.allows(p.scope,Lane.ENTRY,check.checked_at):return session_fence_status(self._session,"FINAL")
            result=transport._send(p.attempt_id)
            audit={} if p.us_buy_quote_digest is None else dict(us_buy_final_evidence=check.payload,us_buy_final_digest=check.digest)
            c.execute(j.update().where(j.c.attempt_id==p.attempt_id).values(status=result,**audit))
        return result
