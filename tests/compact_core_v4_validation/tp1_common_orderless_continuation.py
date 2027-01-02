"""Validation-only orderless TP1 stage continuation invariant.

No DB access, reservation, claim, order, cancellation, recovery, lifecycle
mutation or authorization. Native market verifiers must independently re-read
original immutable roots, each attempt/ACK/fill/cancel source and current
custody under the same original writer/custody scope. Synthetic callbacks in
tests certify only fixture data; no authenticated native source is inferred.
"""
from dataclasses import dataclass
from datetime import datetime,date,timedelta
from decimal import Decimal
from hashlib import sha256
import json
from trader.execution_state import SemanticActionIdentity


MAX_LEGS=64
US_ACTION="SELL:TAKE_PROFIT_TP1"
KR_ACTION="SELL:KR_TAKE_PROFIT_TP1:KR_US_TP1"
FIRST_KIND={"US":"US_STANDARD_TP1_NATIVE_VALIDATION_V1","KR":"KR_PB1_NATIVE_SELECTIVE_TP1_FIXTURE_V1"}
LATER_KIND={"US":"US_STANDARD_TP1_ORDERLESS_CONTINUATION_FIXTURE_V1","KR":"KR_PB1_TP1_ORDERLESS_CONTINUATION_FIXTURE_V1"}
CANCEL_SOURCE_KIND="ISOLATED_NATIVE_SHAPED_COMPLETE_CANCEL_BOOK"
ACTUAL_US_SECOND_KIND="US_STANDARD_TP1_CONTINUATION_VALIDATION_V1"
ACTUAL_KR_SECOND_KIND="KR_PB1_NATIVE_SELECTIVE_TP1_REMAINDER_FIXTURE_V1"
ACTUAL_KR_SECOND_PARTIAL_MODE="PARTIAL1_CANCEL2_FIXTURE_ONLY"
ACTUAL_KR_THIRD_KIND="KR_PB1_NATIVE_SELECTIVE_TP1_FINAL_REMAINDER_FIXTURE_V1"
ACTUAL_KR_THIRD_FULL_MODE="FINAL_REMAINDER2_FIXTURE_ONLY"


def dump(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
def hash_text(v):return sha256(v.encode("utf-8")).hexdigest()
def digest(v):return hash_text(dump(v))
def is_sha(v):return type(v) is str and len(v)==64 and all(c in "0123456789abcdef" for c in v)
def text(v):return type(v) is str and 0<len(v)<=256 and v==v.strip()
def qty(v):return type(v) is int and v>=0
def clock(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None
def amount(v):return type(v) is Decimal and v.is_finite() and v>=0

def _native_order_key(market,trade_date,exchange,number):
    if not text(number):raise ValueError("native order identity")
    numeric=number.isascii() and number.isdecimal()
    if market=="KR":
        if not numeric or len(number)!=10 or int(number)<=0:raise ValueError("canonical KR original identity")
    elif market=="US" and numeric:
        if int(number)<=0:raise ValueError("positive US numeric identity")
        number=str(int(number))
    return (trade_date,exchange,number)

def _parse(raw):
    def unique(pairs):
        out={}
        for k,v in pairs:
            if k in out:raise ValueError("duplicate JSON key")
            out[k]=v
        return out
    obj=json.loads(raw,object_pairs_hook=unique)
    if dump(obj)!=raw:raise ValueError("not canonical fixture JSON")
    return obj

def _identity(i):
    return dict(env=i.env,market=i.market,account=i.account_id,epoch=i.trading_epoch_id,
        owner=i.strategy_owner,cycle=i.lifecycle_id,action=i.action,action_instance=i.action_instance,
        trade_date=i.trade_date.isoformat(),action_key=i.action_key)

def _ordinary(i,symbol):
    if type(i) is not SemanticActionIdentity or i.env!="practice" or i.action_instance is not None:
        return False
    if type(i.trade_date) is not date or not is_sha(i.account_id) or not all(text(x) for x in (i.trading_epoch_id,i.lifecycle_id,i.action,symbol)):
        return False
    if i.market=="US":
        return i.strategy_owner=="US_STANDARD" and i.action==US_ACTION and symbol!="TQQQ"
    # KR uses exact original canonical semantic stage identity to prevent
    # duplicate roots, with a distinct typed candidate proof-kind below.
    return i.market=="KR" and i.strategy_owner=="PB1" and symbol!="122630" and i.action==KR_ACTION


@dataclass(frozen=True)
class StageTargetRoot:
    identity:SemanticActionIdentity
    symbol:str
    target_body:str
    target_digest:str
    candidate_sha:str
    legacy_sha:str
    proof_kind:str
    original_buy_enrollment:str
    original_buy_receipt:str
    target_qty:int
    initial_holding:int
    first_event_id:str
    first_event_digest:str
    first_event_observed_at:datetime

    def valid(self):
        try:
            b=_parse(self.target_body);i=self.identity
            return (_ordinary(i,self.symbol) and self.proof_kind==FIRST_KIND.get(i.market) and all(is_sha(x) for x in (self.target_digest,self.candidate_sha,self.legacy_sha,
                self.original_buy_enrollment,self.original_buy_receipt,self.first_event_id,self.first_event_digest))
                and hash_text(self.target_body)==self.target_digest and b["fixture_only"] is True
                and b["key"]==dict(market=i.market,account=i.account_id,owner=i.strategy_owner,cycle=i.lifecycle_id,stage="TP1")
                and b["symbol"]==self.symbol and b["contract_sha"]==self.candidate_sha and is_sha(b["enrollment_digest"])
                and b["decision_epoch"]==i.trading_epoch_id and b["decision_date"]==i.trade_date.isoformat()
                and type(self.target_qty) is int and type(self.initial_holding) is int
                and 0<self.target_qty<=self.initial_holding and type(b["target_qty"]) is int and type(b["holding"]) is int
                and b["target_qty"]==self.target_qty and b["holding"]==self.initial_holding
                and type(b["orderable"]) is int and self.target_qty<=b["orderable"]<=self.initial_holding
                and b["event_id"]==self.first_event_id and b["event_digest"]==self.first_event_digest
                and clock(self.first_event_observed_at) and b["observed_at"]==self.first_event_observed_at.isoformat())
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class NativeCancelSourceFixture:
    """Canonical independently retained mock source, NOT actual broker auth.

    Market adapter must validate all raw rows/pages, native original order and
    cancel linkage, quantities, exact ACK and fill evidence, source cutoff,
    and current retained terminal row. Digest matching alone is insufficient.
    """
    market:str
    account:str
    symbol:str
    epoch:str
    cycle:str
    action_key:str
    attempt_id:str
    client_key:str
    trade_date:date
    exchange:str
    broker_order_no:str
    cancel_order_no:str
    requested:int
    filled:int
    cancelled:int
    open_qty:int
    observed_at:datetime
    query_id:str
    pages:int
    raw_pages_json:str
    raw_pages_digest:str
    ack_digest:str
    receipt_digest:str|None
    applied_notional:Decimal
    custody_snapshot_id:str
    custody_revision:int

    def payload(self):
        return dict(source_kind=CANCEL_SOURCE_KIND,fixture_only=True,actual_source_authenticated=False,
                    market=self.market,account=self.account,symbol=self.symbol,epoch=self.epoch,cycle=self.cycle,
                    action_key=self.action_key,attempt_id=self.attempt_id,client_key=self.client_key,
                    trade_date=self.trade_date.isoformat(),exchange=self.exchange,broker_order_no=self.broker_order_no,
                    cancel_order_no=self.cancel_order_no,requested=self.requested,filled=self.filled,cancelled=self.cancelled,
                    open_qty=self.open_qty,observed_at=self.observed_at.isoformat(),query_id=self.query_id,pages=self.pages,
                    raw_pages_json=self.raw_pages_json,raw_pages_digest=self.raw_pages_digest,ack_digest=self.ack_digest,
                    receipt_digest=self.receipt_digest,applied_notional=str(self.applied_notional),
                    custody_snapshot_id=self.custody_snapshot_id,custody_revision=self.custody_revision)

    @property
    def sha256(self):return digest(self.payload())

    def valid(self):
        try:
            if (type(self.raw_pages_json) is not str or not 0<len(self.raw_pages_json)<=262144
                    or len(self.raw_pages_json.encode("utf-8"))>262144):return False
            raw=_parse(self.raw_pages_json)
            return (self.market in ("KR","US") and is_sha(self.account) and is_sha(self.action_key)
                and all(text(x) for x in (self.symbol,self.epoch,self.cycle,self.attempt_id,self.client_key,
                    self.exchange,self.broker_order_no,self.cancel_order_no,self.query_id,self.custody_snapshot_id))
                and type(self.trade_date) is date and clock(self.observed_at)
                and all(qty(x) for x in (self.requested,self.filled,self.cancelled,self.open_qty,self.custody_revision))
                and self.requested>0 and self.cancelled>0 and self.open_qty==0 and self.filled+self.cancelled==self.requested
                and type(self.pages) is int and 1<=self.pages<=100
                and _native_order_key(self.market,self.trade_date,self.exchange,self.broker_order_no)!=_native_order_key(self.market,self.trade_date,self.exchange,self.cancel_order_no)
                and type(raw) in (list,dict) and bool(raw) and is_sha(self.raw_pages_digest)
                and hash_text(self.raw_pages_json)==self.raw_pages_digest and is_sha(self.ack_digest)
                and amount(self.applied_notional) and ((self.filled==0 and self.receipt_digest is None and self.applied_notional==0)
                    or (self.filled>0 and is_sha(self.receipt_digest) and self.applied_notional>0)))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class StageAttemptTerminalAudit:
    ordinal:int
    attempt_id:str
    client_key:str
    action_key:str
    target_digest:str
    previous_terminal_chain_digest:str|None
    trade_date:date
    exchange:str
    broker_order_no:str
    requested_qty:int
    filled_qty:int
    cumulative_notional:Decimal
    state:str
    stage_proof_digest:str
    proof_kind:str
    event_id:str
    event_digest:str
    event_observed_at:datetime
    submitted_at:datetime
    ack_digest:str
    journal_digest:str
    receipt_digest:str|None
    economic_proof_digest:str
    terminal_native_witness_digest:str
    terminal_observed_at:datetime
    terminal_custody_snapshot_id:str
    terminal_custody_revision:int
    cancel:NativeCancelSourceFixture|None=None

    def payload(self):
        return dict(ordinal=self.ordinal,attempt_id=self.attempt_id,client_key=self.client_key,
            action_key=self.action_key,target_digest=self.target_digest,previous_terminal_chain_digest=self.previous_terminal_chain_digest,
            trade_date=self.trade_date.isoformat(),exchange=self.exchange,broker_order_no=self.broker_order_no,
            requested_qty=self.requested_qty,filled_qty=self.filled_qty,cumulative_notional=str(self.cumulative_notional),state=self.state,
            stage_proof_digest=self.stage_proof_digest,proof_kind=self.proof_kind,event_id=self.event_id,event_digest=self.event_digest,
            event_observed_at=self.event_observed_at.isoformat(),submitted_at=self.submitted_at.isoformat(),
            ack_digest=self.ack_digest,journal_digest=self.journal_digest,receipt_digest=self.receipt_digest,
            economic_proof_digest=self.economic_proof_digest,terminal_native_witness_digest=self.terminal_native_witness_digest,
            terminal_observed_at=self.terminal_observed_at.isoformat(),terminal_custody_snapshot_id=self.terminal_custody_snapshot_id,
            terminal_custody_revision=self.terminal_custody_revision,cancel=self.cancel.payload() if self.cancel is not None else None)

    def terminal_chain_digest(self,root):
        return digest(dict(version="TP1_TERMINAL_CHAIN_FIXTURE_V1",root_target_digest=root.target_digest,
                           root_identity=_identity(root.identity),root_candidate=root.candidate_sha,root_proof_kind=root.proof_kind,
                           root_buy_enrollment=root.original_buy_enrollment,root_buy_receipt=root.original_buy_receipt,
                           leg=self.payload()))

    def valid(self,root):
        try:return self._valid_expected_kind(root,root.proof_kind if self.ordinal==1 else LATER_KIND.get(root.identity.market))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def _valid_expected_kind(self,root,expected_kind):
        # Shared structural arithmetic/source shape only; default public
        # valid() retains exact original synthetic orderless kind behavior.
        try:
            i=root.identity
            if not (type(self.ordinal) is int and 1<=self.ordinal<=MAX_LEGS
                and self.proof_kind==expected_kind
                and all(text(x) for x in (self.attempt_id,self.client_key,self.exchange,self.broker_order_no,self.terminal_custody_snapshot_id))
                and self.action_key==i.action_key and self.target_digest==root.target_digest
                and (self.previous_terminal_chain_digest is None or is_sha(self.previous_terminal_chain_digest))
                and type(self.trade_date) is date and i.trade_date<=self.trade_date
                and bool(_native_order_key(i.market,self.trade_date,self.exchange,self.broker_order_no))
                and qty(self.requested_qty) and qty(self.filled_qty) and 0<=self.filled_qty<=self.requested_qty and self.requested_qty>0
                and amount(self.cumulative_notional)
                and all(is_sha(x) for x in (self.stage_proof_digest,self.event_id,self.event_digest,self.ack_digest,self.journal_digest,
                    self.economic_proof_digest,self.terminal_native_witness_digest))
                and all(clock(x) for x in (self.event_observed_at,self.submitted_at,self.terminal_observed_at))
                and root.first_event_observed_at<=self.event_observed_at<=self.submitted_at<self.terminal_observed_at
                and qty(self.terminal_custody_revision)
                and ((self.filled_qty==0 and self.receipt_digest is None and self.cumulative_notional==0)
                     or (self.filled_qty>0 and is_sha(self.receipt_digest) and self.cumulative_notional>0))):return False
            if self.state=="FILLED":
                return self.filled_qty==self.requested_qty and self.cancel is None
            if self.state not in ("CANCELLED_ZERO_FILL","CANCELLED_PARTIAL_FILL") or not 0<=self.filled_qty<self.requested_qty:
                return False
            c=self.cancel
            return (type(c) is NativeCancelSourceFixture and c.valid()
                and (self.state=="CANCELLED_ZERO_FILL")== (self.filled_qty==0)
                and c.market==i.market and c.account==i.account_id and c.symbol==root.symbol and c.epoch==i.trading_epoch_id
                and c.cycle==i.lifecycle_id and c.action_key==self.action_key and c.attempt_id==self.attempt_id and c.client_key==self.client_key
                and c.trade_date==self.trade_date and c.exchange==self.exchange and c.broker_order_no==self.broker_order_no
                and c.requested==self.requested_qty and c.filled==self.filled_qty and c.applied_notional==self.cumulative_notional
                and c.ack_digest==self.ack_digest and c.receipt_digest==self.receipt_digest
                and c.observed_at==self.terminal_observed_at and c.custody_snapshot_id==self.terminal_custody_snapshot_id
                and c.custody_revision==self.terminal_custody_revision and c.sha256==self.terminal_native_witness_digest)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class StageActionAudit:
    action_key:str
    target_qty:int
    cumulative_filled_qty:int|None
    remaining_target_qty:int|None
    filled_qty_before_attempt:int
    active_attempt_id:str|None
    action_state:str
    trade_date:date


@dataclass(frozen=True)
class ContinuationCustodyAudit:
    market:str
    account:str
    epoch:str
    cycle:str
    symbol:str
    snapshot_id:str
    revision:int
    holding:int
    orderable:int
    observed_at:datetime
    now:datetime
    max_age:timedelta
    uncertain:bool
    unresolved:bool
    reflection_proven:bool
    unreflected_local_reserved:int
    source_digest:str


@dataclass(frozen=True)
class ContinuationAudit:
    status:str
    confirmed_stage_fill:int|None=None
    remaining_target:int|None=None
    diagnostic_qty:int=0
    cumulative_notional:Decimal|None=None
    terminal_chain_digest:str|None=None
    order_authorized:bool=False
    stage_completed:bool=False


def audit_continuation(*,root,legs,action,custody,verify_root,verify_attempt,verify_current):
    """Original pure synthetic/orderless diagnostic only; no actual second kind."""
    return _audit_continuation(root=root,legs=legs,action=action,custody=custody,verify_root=verify_root,
        verify_attempt=verify_attempt,verify_current=verify_current)

def _actual_us_second_binding(root,legs,second_proof):
    """Exact actual typed second source shape; does not authenticate source.

    Lazy import avoids changing pure legacy source dependency. Only the
    exact tested native fixture class is accepted, no generic caller kind or
    reconstructed/renamed synthetic leg.
    """
    try:
        from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondProof
        if (type(root) is not StageTargetRoot or not root.valid() or root.identity.market!="US"
            or root.identity.strategy_owner!="US_STANDARD" or root.identity.action!=US_ACTION
            or type(legs) is not tuple or len(legs)!=2 or any(type(x) is not StageAttemptTerminalAudit for x in legs)
            or type(second_proof) is not USStandardTP1SecondProof or not second_proof.valid()):
            return False
        first,second=legs;i=root.identity;d=json.loads(second_proof.body)
        chain=first.terminal_chain_digest(root)
        return (first.ordinal==1 and second.ordinal==2 and first.proof_kind==root.proof_kind==FIRST_KIND["US"]
            and second.proof_kind==ACTUAL_US_SECOND_KIND and d["kind"]==ACTUAL_US_SECOND_KIND
            and first.trade_date==second.trade_date==i.trade_date
            and first.state==second.state=="CANCELLED_PARTIAL_FILL"
            # Exact explicitly selected isolated BUY4/target3 fixture only:
            # first partial1/cancel2; second partial1/cancel1; no general
            # residual sizing or any third-leg candidate.
            and (root.initial_holding,root.target_qty,first.requested_qty,first.filled_qty,
                 second.requested_qty,second.filled_qty)==(4,3,3,1,2,1)
            and first.valid(root) and second._valid_expected_kind(root,ACTUAL_US_SECOND_KIND)
            and first.cancel.cancelled==2 and second.cancel.cancelled==1
            and second_proof.identity==i and second_proof.symbol==root.symbol
            and second_proof.attempt_id==second.attempt_id==d["attempt_id"]
            and second_proof.client_key==second.client_key==d["client_key"]
            and second_proof.event_id==second.event_id==d["event_id"]
            and second_proof.event_digest==second.event_digest==d["event_digest"]
            and d["event_observed_at"]==second.event_observed_at.isoformat()
            and second_proof.qty==second.requested_qty==d["qty"]==root.target_qty-first.filled_qty
            and second_proof.digest==second.stage_proof_digest==hash_text(second_proof.body)
            and second.stage_proof_digest!=first.stage_proof_digest
            and d["action_key"]==root.identity.action_key and d["cycle"]==root.identity.lifecycle_id
            and d["target_digest"]==root.target_digest and d["target_qty"]==root.target_qty
            and d["candidate_sha"]==root.candidate_sha and d["legacy_sha"]==root.legacy_sha
            and d["original_buy_enrollment"]==root.original_buy_enrollment
            and d["original_buy_receipt"]==root.original_buy_receipt
            and d["initial_holding"]==root.initial_holding and d["confirmed_prior"]==first.filled_qty
            and d["holding"]==root.initial_holding-first.filled_qty
            and d["prior_leg"]==first.payload()
            and d["terminal_chain_digest"]==chain==second.previous_terminal_chain_digest
            and is_sha(d["original_first_event_row_digest"])
            and d.get("first_partial_fixture") is True and d["fixture_only"] is True and d["order_authorized"] is False)
    except (ImportError,ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError):return False

def audit_us_native_second_cancelled_terminal_fixture(*,root,legs,action,custody,second_proof,
        verify_root,verify_attempt,verify_current,verify_actual_second_proof):
    """Read-only exact actual ordinal2 partial-cancel fixture diagnostic.

    This is separate from synthetic LATER_KIND and never accepts a third leg.
    Market callback must independently re-read actual typed second proof,
    original receipt/ACK/raw complete cancel source and terminal economics
    under original same writer/custody scope. No order permission or stage
    completion; no caller-provided proof-kind override.
    """
    if not callable(verify_actual_second_proof) or not _actual_us_second_binding(root,legs,second_proof):
        return ContinuationAudit("ACTUAL_US_SECOND_TERMINAL_PROOF_UNPROVEN")
    return _audit_continuation(root=root,legs=legs,action=action,custody=custody,verify_root=verify_root,
        verify_attempt=verify_attempt,verify_current=verify_current,_native_second=(second_proof,verify_actual_second_proof))

def _actual_kr_second_binding(root,legs,second_proof):
    """Exact new KR same-cycle native ordinal2 PARTIAL1/CANCEL2 fixture.

    Lazy import only for explicitly selected actual market proof. Neither
    original generic default nor US route accepts a caller-specified kind.
    """
    try:
        from kr_tp1_second_partial_cancel_fixture import KRSecondPartialProof
        from kr_tp1_selected_retry_fixture import SPEC
        from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
        if (type(root) is not StageTargetRoot or not root.valid() or root.identity.market!="KR"
            or root.identity.strategy_owner!="PB1" or root.identity.action!=KR_ACTION
            or type(legs) is not tuple or len(legs)!=2 or any(type(x) is not StageAttemptTerminalAudit for x in legs)
            or type(second_proof) is not KRSecondPartialProof):
            return False
        first,second=legs;i=root.identity;p=second_proof.payload();chain=first.terminal_chain_digest(root)
        if not (first.ordinal==1 and second.ordinal==2 and first.proof_kind==root.proof_kind==FIRST_KIND["KR"]
            and second.proof_kind==p["kind"]==ACTUAL_KR_SECOND_KIND
            and p["attempt_mode"]==second_proof.attempt_mode==ACTUAL_KR_SECOND_PARTIAL_MODE
            and first.trade_date==second.trade_date==i.trade_date and first.exchange==second.exchange=="KRX"
            and first.state==second.state=="CANCELLED_PARTIAL_FILL"
            # Exact native selected FULL target5: first partial2/cancel3,
            # ordinal2 partial1/cancel2. No third order or general sizing.
            and (root.initial_holding,root.target_qty,first.requested_qty,first.filled_qty,
                 second.requested_qty,second.filled_qty)==(5,5,5,2,3,1)
            and first.valid(root) and second._valid_expected_kind(root,ACTUAL_KR_SECOND_KIND)
            and first.cancel.cancelled==3 and second.cancel.cancelled==2
            and second_proof.identity==i and second_proof.symbol==root.symbol==p["symbol"]
            and second_proof.attempt_id==second.attempt_id==p["attempt_id"]==SPEC.attempt
            and second_proof.client_key==second.client_key==p["client_key"]==SPEC.client
            and second.broker_order_no==SPEC.odno and p["native_tick_id"]==SPEC.tick
            and second_proof.event_id==second.event_id==p["event_id"]
            and second_proof.event_digest==second.event_digest==p["event_digest"]
            and second_proof.qty==second.requested_qty==p["qty"]==root.target_qty-first.filled_qty
            and p["holding"]==p["orderable"]==root.initial_holding-first.filled_qty
            and all(qty(p[k]) for k in ("ordinal","root_target_qty","prior_fill","qty","holding","orderable","writer_term","custody_revision"))
            and kr_proof_digest(p)==second.stage_proof_digest and second.stage_proof_digest!=first.stage_proof_digest
            and p["action_key"]==i.action_key and p["cycle"]==i.lifecycle_id
            and p["ordinal"]==2 and p["reason"]=="KR_TAKE_PROFIT_TP1" and p["stage"]=="KR_US_TP1"
            and p["root_target_digest"]==root.target_digest and p["root_target_qty"]==root.target_qty
            and p["candidate_contract_sha"]==root.candidate_sha and p["contract_sha"]==root.legacy_sha
            and p["original_buy_enrollment"]==root.original_buy_enrollment and p["original_buy_receipt"]==root.original_buy_receipt
            and p["first_event_id"]==root.first_event_id and p["first_event_digest"]==root.first_event_digest
            and p["prior_attempt"]==first.attempt_id and p["prior_client"]==first.client_key and p["prior_fill"]==first.filled_qty
            and p["prior_cancel_sha"]==first.cancel.sha256
            and p["prior_terminal_chain"]==chain==second.previous_terminal_chain_digest
            and p["fixture_only"] is True and p["real_order_authorized"] is False
            and p["writer_term"]==1 and qty(p["custody_revision"])
            and first.terminal_custody_revision<p["custody_revision"] and p["custody_revision"]+1==second.terminal_custody_revision
            and text(p["custody_snapshot_id"]) and p["custody_snapshot_id"]==second.terminal_custody_snapshot_id
            and p["custody_snapshot_id"]!=first.terminal_custody_snapshot_id
            and all(text(p[k]) for k in ("native_lifecycle","portfolio_epoch")) and is_sha(p["policy_digest"])):
            return False
        deadline=datetime.fromisoformat(p["quote_deadline"])
        if not clock(deadline) or not second.event_observed_at<=second.submitted_at<=deadline:return False
        legacy=_parse(second_proof.legacy_proposal_json)
        if (p["legacy_proposal"]!=legacy or kr_proof_digest(legacy)!=p["legacy_proposal_digest"]
            or legacy["kind"]!="KR_PB1_NATIVE_PROTECTION_V2" or not all(qty(legacy[k]) for k in ("qty","holding","orderable")) or not 0<legacy["qty"]<p["qty"]
            or any(legacy[k]!=p[k] for k in ("action_key","cycle","native_lifecycle","portfolio_epoch","symbol","event_id","event_digest",
                "holding","orderable","reason","stage","order_type","quote_deadline","policy_digest","contract_sha","stage_ledger_digest"))):
            return False
        cutoff=_parse(second_proof.cutoff_json)
        if (p["cutoff"]!=cutoff or hash_text(second_proof.cutoff_json)!=p["cutoff_sha"]
            or cutoff["kind"]!="KR_TYPED_TP1_RETRY_CURRENT_BOOK_FIXTURE_V1" or cutoff["fixture_only"] is not True
            or cutoff["actual_source_authenticated"] is not False
            or cutoff["event_id"]!=second.event_id or cutoff["event_digest"]!=second.event_digest
            or cutoff["prior_terminal_chain"]!=chain or cutoff["prior_cancel_sha"]!=first.cancel.sha256
            or cutoff["query_id"]!="fixture-native-retry-current-complete" or cutoff["query_id"]==first.cancel.query_id
            or type(cutoff["raw_pages_json"]) is not str or not 0<len(cutoff["raw_pages_json"])<=262144
            or len(cutoff["raw_pages_json"].encode("utf-8"))>262144 or hash_text(cutoff["raw_pages_json"])!=cutoff["raw_pages_digest"]):
            return False
        started=datetime.fromisoformat(cutoff["started_at"]);observed=datetime.fromisoformat(cutoff["observed_at"])
        if not (clock(started) and clock(observed) and first.terminal_observed_at<started<=observed==second.event_observed_at
            and observed-started<=timedelta(seconds=10)):return False
        raw=_parse(cutoff["raw_pages_json"]);old=_parse(first.cancel.raw_pages_json)
        return (raw==old|{"query_id":cutoff["query_id"]} and len(raw["pages"])==1
                and raw["pages"][0]["continuation"]=="END")
    except (ImportError,ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError):return False

def audit_kr_native_second_cancelled_terminal_fixture(*,root,legs,action,custody,second_proof,
        verify_root,verify_attempt,verify_current,verify_actual_second_proof):
    """Explicit actual KR second partial/cancel orderless remainder only.

    Independent same-writer native market callback, exact terminal receipt/
    amount/ACK/full raw cancel/current custody remain required. No order or
    stage authority, no third route, no generic kind override.
    """
    if not callable(verify_actual_second_proof) or not _actual_kr_second_binding(root,legs,second_proof):
        return ContinuationAudit("ACTUAL_KR_SECOND_TERMINAL_PROOF_UNPROVEN")
    return _audit_continuation(root=root,legs=legs,action=action,custody=custody,verify_root=verify_root,
        verify_attempt=verify_attempt,verify_current=verify_current,_native_kr_second=(second_proof,verify_actual_second_proof))

def _actual_kr_third_binding(root,legs,second_proof,third_proof):
    """Exact separate native KR ordinal3 full terminal fixture shape.

    Re-proves existing selected two canceled legs; native market callbacks
    remain mandatory for actual receipts, raw book/cancel and current source.
    """
    try:
        from kr_tp1_third_final_fixture import KRThirdFinalProof,THIRD_SPEC
        from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
        if (type(legs) is not tuple or len(legs)!=3 or any(type(x) is not StageAttemptTerminalAudit for x in legs)
            or not _actual_kr_second_binding(root,legs[:2],second_proof)
            or type(third_proof) is not KRThirdFinalProof):
            return False
        first,second,third=legs;i=root.identity;p=third_proof.payload()
        first_chain=first.terminal_chain_digest(root);second_chain=second.terminal_chain_digest(root)
        if not (third.ordinal==3 and third.proof_kind==p["kind"]==ACTUAL_KR_THIRD_KIND
            and p["attempt_mode"]==third_proof.attempt_mode==ACTUAL_KR_THIRD_FULL_MODE
            and first.trade_date==second.trade_date==third.trade_date==i.trade_date and third.exchange=="KRX"
            and third.state=="FILLED" and third.cancel is None
            and (root.initial_holding,root.target_qty,first.requested_qty,first.filled_qty,
                 second.requested_qty,second.filled_qty,third.requested_qty,third.filled_qty)==(5,5,5,2,3,1,2,2)
            and third._valid_expected_kind(root,ACTUAL_KR_THIRD_KIND)
            and third_proof.identity==i and third_proof.symbol==root.symbol==p["symbol"]
            and third_proof.attempt_id==third.attempt_id==p["attempt_id"]==THIRD_SPEC.attempt
            and third_proof.client_key==third.client_key==p["client_key"]==THIRD_SPEC.client
            and third.broker_order_no==THIRD_SPEC.odno and p["native_tick_id"]==THIRD_SPEC.tick
            and third_proof.event_id==third.event_id==p["event_id"]
            and third_proof.event_digest==third.event_digest==p["event_digest"]
            and third_proof.qty==third.requested_qty==p["qty"]==root.target_qty-first.filled_qty-second.filled_qty
            and p["holding"]==p["orderable"]==root.initial_holding-first.filled_qty-second.filled_qty==2
            and all(qty(p[k]) for k in ("ordinal","root_target_qty","prior_fill","prior_first_fill","prior_second_fill",
                "qty","holding","orderable","writer_term","custody_revision"))
            and kr_proof_digest(p)==third.stage_proof_digest and third.stage_proof_digest not in (first.stage_proof_digest,second.stage_proof_digest)
            and p["action_key"]==i.action_key and p["cycle"]==i.lifecycle_id
            and p["ordinal"]==3 and p["reason"]=="KR_TAKE_PROFIT_TP1" and p["stage"]=="KR_US_TP1"
            and p["root_target_digest"]==root.target_digest and p["root_target_qty"]==root.target_qty
            and p["candidate_contract_sha"]==root.candidate_sha and p["contract_sha"]==root.legacy_sha
            and p["original_buy_enrollment"]==root.original_buy_enrollment and p["original_buy_receipt"]==root.original_buy_receipt
            and p["first_event_id"]==root.first_event_id and p["first_event_digest"]==root.first_event_digest
            and p["prior_attempt"]==second.attempt_id and p["prior_client"]==second.client_key
            and p["prior_fill"]==first.filled_qty+second.filled_qty==3
            and p["prior_cancel_sha"]==second.cancel.sha256
            and p["prior_terminal_chain"]==second_chain==third.previous_terminal_chain_digest
            and p["prior_first_attempt"]==first.attempt_id and p["prior_first_client"]==first.client_key
            and p["prior_first_fill"]==first.filled_qty and p["prior_second_fill"]==second.filled_qty
            and p["prior_first_terminal_chain"]==first_chain and p["prior_first_cancel_sha"]==first.cancel.sha256
            and p["prior_first_proof_digest"]==first.stage_proof_digest and p["prior_second_proof_digest"]==second.stage_proof_digest
            and p["fixture_only"] is True and p["real_order_authorized"] is False
            and p["writer_term"]==1 and second.terminal_custody_revision+1<p["custody_revision"]
            and p["custody_revision"]+1==third.terminal_custody_revision
            and text(p["custody_snapshot_id"]) and p["custody_snapshot_id"]==third.terminal_custody_snapshot_id
            and p["custody_snapshot_id"]!=second.terminal_custody_snapshot_id
            and all(text(p[k]) for k in ("native_lifecycle","portfolio_epoch")) and is_sha(p["policy_digest"])):
            return False
        deadline=datetime.fromisoformat(p["quote_deadline"])
        if not clock(deadline) or not third.event_observed_at<=third.submitted_at<=deadline:return False
        legacy=_parse(third_proof.legacy_proposal_json)
        if (p["legacy_proposal"]!=legacy or kr_proof_digest(legacy)!=p["legacy_proposal_digest"]
            or legacy["kind"]!="KR_PB1_NATIVE_PROTECTION_V2" or not all(qty(legacy[k]) for k in ("qty","holding","orderable"))
            or legacy["qty"]!=1
            or any(legacy[k]!=p[k] for k in ("action_key","cycle","native_lifecycle","portfolio_epoch","symbol","event_id","event_digest",
                "holding","orderable","reason","stage","order_type","quote_deadline","policy_digest","contract_sha","stage_ledger_digest"))):
            return False
        cutoff=_parse(third_proof.cutoff_json)
        if (p["cutoff"]!=cutoff or hash_text(third_proof.cutoff_json)!=p["cutoff_sha"]
            or cutoff["kind"]!="KR_TYPED_TP1_THIRD_CURRENT_BOOK_FIXTURE_V1" or cutoff["fixture_only"] is not True
            or cutoff["actual_source_authenticated"] is not False
            or cutoff["event_id"]!=third.event_id or cutoff["event_digest"]!=third.event_digest
            or cutoff["prior_terminal_chain"]!=second_chain or cutoff["prior_cancel_sha"]!=second.cancel.sha256
            or cutoff["prior_first_terminal_chain"]!=first_chain
            or cutoff["query_id"]!="fixture-native-retry-third-current-complete" or cutoff["query_id"] in (first.cancel.query_id,second.cancel.query_id)
            or type(cutoff["raw_pages_json"]) is not str or not 0<len(cutoff["raw_pages_json"])<=262144
            or len(cutoff["raw_pages_json"].encode("utf-8"))>262144 or hash_text(cutoff["raw_pages_json"])!=cutoff["raw_pages_digest"]):
            return False
        started=datetime.fromisoformat(cutoff["started_at"]);observed=datetime.fromisoformat(cutoff["observed_at"])
        if not (clock(started) and clock(observed) and second.terminal_observed_at<started<=observed==third.event_observed_at
            and observed-started<=timedelta(seconds=10)):return False
        raw=_parse(cutoff["raw_pages_json"]);old=_parse(second.cancel.raw_pages_json)
        return (raw==old|{"query_id":cutoff["query_id"]} and len(raw["pages"])==1
                and raw["pages"][0]["continuation"]=="END")
    except (ImportError,ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError):return False

def audit_kr_native_third_full_terminal_fixture(*,root,legs,action,custody,second_proof,third_proof,
        verify_root,verify_attempt,verify_current,verify_actual_second_proof,verify_actual_third_proof):
    """Exact actual native KR 2+1+2 economics and fresh explicit zero diagnostic.

    Separate selected full third fixture only. No fourth leg, original stage
    completion, native authorization, or generic kind override. Both market
    callbacks must re-read exact actual source under original writer/custody.
    """
    if (not callable(verify_actual_second_proof) or not callable(verify_actual_third_proof)
        or not _actual_kr_third_binding(root,legs,second_proof,third_proof)):
        return ContinuationAudit("ACTUAL_KR_THIRD_TERMINAL_PROOF_UNPROVEN")
    return _audit_continuation(root=root,legs=legs,action=action,custody=custody,verify_root=verify_root,
        verify_attempt=verify_attempt,verify_current=verify_current,_native_kr_second=(second_proof,verify_actual_second_proof),
        _native_kr_third=(third_proof,verify_actual_third_proof))

def _audit_continuation(*,root,legs,action,custody,verify_root,verify_attempt,verify_current,_native_second=None,_native_kr_second=None,_native_kr_third=None):
    """Diagnostic quantity only. All callbacks are explicit native fixture
    proof re-read contracts, not trusted booleans from a caller's classifier.

    A future market-specific adapter must hold exact writer/custody locks,
    verify complete ordinal/physical attempt inventory and all original rows,
    and revalidate actual source and priority at a separate pre-I/O boundary.
    This pure function neither opens a connection nor verifies external auth.
    """
    bad=lambda reason:ContinuationAudit(reason)
    try:
        if (type(root) is not StageTargetRoot or not root.valid() or not callable(verify_root)
                or verify_root(root) is not True):return bad("FROZEN_CANDIDATE_ROOT_UNPROVEN")
        if (type(legs) is not tuple or not 1<=len(legs)<=MAX_LEGS or type(action) is not StageActionAudit
                or not callable(verify_attempt) or not callable(verify_current)):return bad("TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        if (_native_second is not None and _native_kr_second is not None
            or _native_kr_third is not None and (_native_kr_second is None or _native_second is not None)):
            return bad("TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        if _native_second is not None:
            proof,actual_verifier=_native_second;actual_kind=ACTUAL_US_SECOND_KIND
            actual_error="ACTUAL_US_SECOND_TERMINAL_PROOF_UNPROVEN"
            if not callable(actual_verifier) or not _actual_us_second_binding(root,legs,proof):
                return bad(actual_error)
        elif _native_kr_second is not None:
            proof,actual_verifier=_native_kr_second;actual_kind=ACTUAL_KR_SECOND_KIND
            actual_error="ACTUAL_KR_SECOND_TERMINAL_PROOF_UNPROVEN"
            second_legs=legs[:2] if _native_kr_third is not None else legs
            if not callable(actual_verifier) or not _actual_kr_second_binding(root,second_legs,proof):
                return bad(actual_error)
        if _native_kr_third is not None:
            final_proof,final_verifier=_native_kr_third
            if not callable(final_verifier) or not _actual_kr_third_binding(root,legs,proof,final_proof):
                return bad("ACTUAL_KR_THIRD_TERMINAL_PROOF_UNPROVEN")
        if action.active_attempt_id is not None or action.action_state in ("IN_FLIGHT","UNCERTAIN","OPEN"):
            return bad("WAIT_ORIGINAL_TERMINAL")
        total=0;notional=Decimal(0);prefix=None;prior=None;used_ids=set();used_clients=set();used_native=set();used_events=set();used_event_digests=set()
        for index,leg in enumerate(legs,1):
            if type(leg) is not StageAttemptTerminalAudit or leg.ordinal!=index:
                return bad("TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
            exact_native_second=(_native_second is not None or _native_kr_second is not None) and index==2
            exact_native_third=_native_kr_third is not None and index==3
            if not (leg._valid_expected_kind(root,ACTUAL_KR_THIRD_KIND) if exact_native_third else
                leg._valid_expected_kind(root,actual_kind) if exact_native_second else leg.valid(root)):
                return bad("TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
            # Distinct native broker identities incl original date/exchange.
            # US numeric ODNO aliases may denote the same order; normalize
            # ASCII positive numeric identity only for collision detection.
            native_keys={_native_order_key(root.identity.market,leg.trade_date,leg.exchange,leg.broker_order_no)}
            if leg.cancel is not None:
                native_keys.add(_native_order_key(root.identity.market,leg.trade_date,leg.exchange,leg.cancel.cancel_order_no))
                if len(native_keys)!=2:return bad("TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
            if (leg.previous_terminal_chain_digest!=prefix or leg.attempt_id in used_ids or leg.client_key in used_clients
                    or bool(native_keys&used_native) or leg.event_id in used_events or leg.event_digest in used_event_digests
                    or leg.requested_qty>root.target_qty-total
                    or index==1 and leg.requested_qty!=root.target_qty
                    or prior is not None and (leg.event_observed_at<=prior.terminal_observed_at or leg.trade_date<prior.trade_date
                                               or leg.terminal_custody_revision<=prior.terminal_custody_revision
                                               or leg.terminal_custody_snapshot_id==prior.terminal_custody_snapshot_id)
                    or verify_attempt(root,leg) is not True):
                return bad("TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
            if exact_native_second and actual_verifier(root,legs[0],leg,proof) is not True:
                return bad(actual_error)
            if exact_native_third and final_verifier(root,legs[0],legs[1],leg,proof,final_proof) is not True:
                return bad("ACTUAL_KR_THIRD_TERMINAL_PROOF_UNPROVEN")
            used_ids.add(leg.attempt_id);used_clients.add(leg.client_key);used_native.update(native_keys)
            used_events.add(leg.event_id);used_event_digests.add(leg.event_digest)
            total+=leg.filled_qty;notional+=leg.cumulative_notional
            prefix=leg.terminal_chain_digest(root);prior=leg
        remaining=root.target_qty-total
        expected_state="SATISFIED" if remaining==0 else "PARTIALLY_SATISFIED" if total>0 else "RETRYABLE"
        if (action.action_key!=root.identity.action_key or not all(qty(v) for v in (action.target_qty,action.cumulative_filled_qty,action.remaining_target_qty,action.filled_qty_before_attempt))
                or type(action.trade_date) is not date or action.target_qty!=root.target_qty
                or action.cumulative_filled_qty!=total or action.remaining_target_qty!=remaining
                or action.filled_qty_before_attempt!=total-prior.filled_qty or action.trade_date!=prior.trade_date
                or action.action_state!=expected_state):return bad("STAGE_CUMULATIVE_OR_ACTION_UNPROVEN")
        result=lambda status,q=0:ContinuationAudit(status,total,remaining,q,notional,prefix)
        if type(custody) is not ContinuationCustodyAudit:return result("CURRENT_CUSTODY_UNPROVEN")
        i=root.identity
        if (custody.market,custody.account,custody.epoch,custody.cycle,custody.symbol)!=(i.market,i.account_id,i.trading_epoch_id,i.lifecycle_id,root.symbol):
            return result("CURRENT_CUSTODY_UNPROVEN")
        if (not text(custody.snapshot_id) or custody.snapshot_id==prior.terminal_custody_snapshot_id or not qty(custody.revision)
                or custody.revision<=prior.terminal_custody_revision or not all(qty(x) for x in (custody.holding,custody.orderable,custody.unreflected_local_reserved))
                or custody.orderable>custody.holding or not clock(custody.observed_at) or not clock(custody.now)
                or not prior.terminal_observed_at<custody.observed_at<=custody.now
                or type(custody.max_age) is not timedelta or not timedelta(0)<custody.max_age<=timedelta(seconds=30)
                or custody.now-custody.observed_at>custody.max_age or custody.uncertain is not False
                or custody.unresolved is not False or custody.reflection_proven is not True or not is_sha(custody.source_digest)
                or verify_current(root,legs,action,custody) is not True):return result("CURRENT_CUSTODY_OR_DEBT_UNPROVEN")
        if remaining==0:
            if _native_kr_third is not None and (custody.holding!=0 or custody.orderable!=0 or custody.unreflected_local_reserved!=0):
                return result("OTHER_ECONOMIC_CHANGE_UNPROVEN")
            # Stage economics exactly reached, NOT a real stage-completion
            # certificate; native stage ledger and other exits are separate.
            return result("TARGET_ECONOMICS_REACHED_AUDIT_ONLY")
        if custody.holding==0:return result("CUSTODY_ZERO_NOT_SYNTHETIC_TP_FILL")
        if custody.holding!=root.initial_holding-total:return result("OTHER_ECONOMIC_CHANGE_UNPROVEN")
        # Orderable already reflects broker-native reserved shares; subtract
        # only independently proven unreflected local reservations.
        available=max(0,min(custody.holding,custody.orderable)-custody.unreflected_local_reserved)
        return result("REMAINDER_AUDIT_ONLY",min(remaining,available))
    except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError):
        return bad("CONTINUATION_PROOF_UNPROVEN")


def generic_cancel_row_is_source_proof(*,row,source=None):
    """Opaque generic cancel row alone never establishes the raw source.

    This check is still only structural fixture binding; the market verifier
    must separately validate actual native-shaped raw pages/ACK/economics.
    """
    try:
        return (type(source) is NativeCancelSourceFixture and source.valid()
            and row["attempt_id"]==source.attempt_id and row["market"]==source.market and row["account"]==source.account
            and row["trade_date"]==source.trade_date and row["exchange"]==source.exchange
            and row["cancel_order_no"]==source.cancel_order_no and row["proof_digest"]==source.sha256
            and row["filled"]==source.filled and row["cancelled"]==source.cancelled)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
