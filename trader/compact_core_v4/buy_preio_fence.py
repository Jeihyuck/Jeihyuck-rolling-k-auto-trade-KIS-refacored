"""S08 initial BUY fake-only pre-I/O fence. Durable ambiguity before transport.

Cash and custody are rechecked under the same account writer lock both before
arming and before the one-shot fake request; absence of an ACK never re-arms.
Fresh quote/eligibility/cash proof is supplied only by isolated fixtures.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from threading import Lock
from uuid import uuid4
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope
from .buy_cash_gate import IsolatedBuyCashGate
from .preio_fence import FakeTransport
from .buy_risk_preio import BuyRiskPreIOProof,check_risk_before_fake_send
from .us_session_gate import IsolatedUSSessionGate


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

    def token_digest(self):
        if self.risk_proof is None:return sha256(self.token.encode()).hexdigest()
        return sha256((self.token+":"+self.risk_proof.digest()).encode()).hexdigest()


class IsolatedBuyPreIOFence:
    def __init__(self, cash_gate, *, us_session_gate=None):
        if not isinstance(cash_gate, IsolatedBuyCashGate):
            raise ValueError("isolated cash gate required")
        if us_session_gate is not None and not isinstance(us_session_gate, IsolatedUSSessionGate):raise ValueError("isolated US session required")
        self._session=us_session_gate
        self.buy, self.g = cash_gate, cash_gate.g
        self._issued, self._lock = {}, Lock()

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
        if (custody is None or custody["uncertain"] or custody["holding"] != 0
                or custody["snapshot_id"] != p.custody_snapshot_id): return None
        if c.execute(sa.select(self.g.receipts.c.digest).where(self.g._where(self.g.receipts,physical),self.g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is not None:return None
        if c.execute(sa.select(self.g.reservations.c.attempt_id).where(self.g._where(self.g.reservations,physical),self.g.reservations.c.terminal.is_(False)).limit(1)).first() is not None:return None
        r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id==p.attempt_id).with_for_update()).mappings().one_or_none()
        if (r is None or r["terminal"] or r["action_key"]!=ident.action_key or r["epoch"]!=scope.epoch
                or r["writer_term"]!=p.writer_term or r["currency"]!=cash["currency"]
                or any(r[k]!=v for k,v in physical.items())):return None
        if r["reserved_micros"] != r["qty"]*r["price_micros"]+r["fee_micros"]:return None
        if not check_risk_before_fake_send(c,self.buy,key,r,scope,p.risk_proof,risk_now,cash["revision"]):return None
        binding=c.execute(sa.select(self.g.binding.c.symbol).where(self.g._where(self.g.binding,{**key,"epoch":scope.epoch,"owner":ident.strategy_owner,"lifecycle":ident.lifecycle_id}))).scalar_one_or_none()
        if binding!=p.symbol:return None
        reserved=c.execute(sa.select(sa.func.coalesce(sa.func.sum(self.buy.reserved.c.reserved_micros),0)).where(self.g._where(self.buy.reserved,key),self.buy.reserved.c.terminal.is_(False))).scalar_one()
        if reserved>cash["spendable_micros"]:return None
        a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==ident.action_key).with_for_update()).mappings().one_or_none()
        t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==p.attempt_id).with_for_update()).mappings().one_or_none()
        if (a is None or t is None or a["active_attempt_id"]!=p.attempt_id or t["action_key"]!=ident.action_key
                or a["target_qty"]!=r["qty"] or t["requested_qty"]!=r["qty"] or t["client_order_key"]!=r["client_key"]
                or t["cumulative_filled_qty"] not in (None,0)):return None
        return t

    def arm(self, *, scope, identity, symbol, attempt_id, writer_term, custody_snapshot_id,
            cash_snapshot_id, verified_fresh_quote, verified_entry_authorized, verified_fresh_cash, risk_proof=None, risk_now=None):
        if (verified_fresh_quote is not True or verified_entry_authorized is not True or verified_fresh_cash is not True
                or not isinstance(scope,Scope) or not isinstance(identity,SemanticActionIdentity)
                or type(writer_term) is not int or any(not isinstance(v,str) or not v for v in (symbol,attempt_id,custody_snapshot_id,cash_snapshot_id))):return None
        if self._session is not None and not self._session.allows(scope,entry=True):return None
        p=_BuyPermit(uuid4().hex,scope,identity,symbol,attempt_id,writer_term,custody_snapshot_id,cash_snapshot_id,risk_proof,risk_now)
        with self.g.engine.begin() as c:
            t=self._check(c,p,risk_now)
            if t is None or t["attempt_state"]!="CREATED":return None
            if self._session is not None and not self._session.allows(scope,entry=True):return None
            j=self.g.dispatch_journal
            if c.execute(sa.select(j.c.attempt_id).where(j.c.attempt_id==attempt_id)).first() is not None:return None
            self.g.claims.record_observation(identity,attempt_id=attempt_id,state="UNRESOLVED",cumulative_filled_qty=None,authoritative=False,_conn=c)
            c.execute(j.insert().values(attempt_id=attempt_id,token_digest=p.token_digest(),action_key=identity.action_key,writer_term=writer_term,snapshot_id=custody_snapshot_id,status="POSSIBLE_SEND"))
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
                    or row["snapshot_id"]!=p.custody_snapshot_id):return "FINAL_PREIO_FENCED"
            if self._session is not None and not self._session.allows(p.scope,entry=True):return "FINAL_US_SESSION_FENCED"
            result=transport._send(p.attempt_id)
            c.execute(j.update().where(j.c.attempt_id==p.attempt_id).values(status=result))
        return result
