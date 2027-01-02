"""Validation-only same-writer original US_STR05 candidate debt audit; no authority."""
from dataclasses import dataclass
from hashlib import sha256
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.balance_custody_evidence import account_balance_current,account_source_digest
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest

ACTION="SELL:STR05_B"

def require(ok,why):
    if not ok:raise ValueError("STR05_DEBT:"+why)

@dataclass(frozen=True)
class DebtAudit:
    status:str
    target_remaining:int|None=None
    order_authorized:bool=False

def identity_for(scope,cycle):
    return SemanticActionIdentity("practice",sha256(scope.account.encode()).hexdigest(),"US",scope.epoch,
                    "US_STANDARD",cycle,ACTION,scope.trading_date)

def one(c,g,tab,where):
    return c.execute(sa.select(tab).where(g._where(tab,where))).mappings().one_or_none()

def locked_scope(c,rt,identity,symbol,term,snapshot):
    g=rt._gateway;scope=rt._scope
    require(c.engine is g.engine and c.in_transaction() and c.dialect.name=="postgresql"
        and type(identity) is SemanticActionIdentity and identity==identity_for(scope,identity.lifecycle_id)
        and scope.market=="US" and symbol!="TQQQ" and type(term) is int and term==rt._writer_term,
        "exact scoped original PG writer")
    account=dict(market="US",account=identity.account_id);physical=dict(**account,symbol=symbol)
    w=g._locked(c,g.writer,account,"term");v=g._locked(c,g.custody,physical,"holding")
    require(w is not None and w["epoch"]==identity.trading_epoch_id and w["term"]==term and v is not None
            and v["snapshot_id"]==snapshot and type(snapshot) is str and snapshot.startswith("account-balance-")
            and v["uncertain"] is False,"same current exact original writer/custody")
    b=g.binding
    owner=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(g._where(b,dict(**physical,epoch=scope.epoch))).limit(2)).all()
    require(owner==[("US_STANDARD",identity.lifecycle_id)],"actual selected US_STANDARD owner")
    # Full native current account source, not custody clock alone.
    poll=one(c,g,g.balance_poll_state,account);proof=v["account_source_proof"]
    require(poll is not None and type(proof) is dict and poll["failures"]==0 and poll["next_ms"]==0
         and poll["active_token"] is None and poll["lease_until_ms"] is None and poll["verified_roster"] is not None
         and all(proof[k]==x for k,x in dict(snapshot=snapshot,market="US",account=identity.account_id,symbol=symbol,
            owner="US_STANDARD",lifecycle=identity.lifecycle_id,epoch=scope.epoch,date=scope.trading_date.isoformat(),
            term=term,revision=v["revision"],holding=v["holding"],orderable=v["orderable"]).items()),"exact original account source")
    roster=poll["verified_roster"];rows=tuple(CustodyRow(*row) for row in roster["rows"])
    require(len({r.symbol for r in rows})==len(rows) and all(type(r.symbol) is str and bool(r.symbol)
        and type(r.holding) is int and type(r.orderable) is int and 0<=r.orderable<=r.holding for r in rows)
        and balance_rows_digest(rows)==roster["rows_sha256"]==proof["rows_sha256"]
        and [r for r in rows if r.symbol==symbol]==[CustodyRow(symbol,v["holding"],v["orderable"])]
        and account_source_digest(scope,term,poll["verified_token"],roster["observed"],roster["rows_sha256"])
            ==proof["source_digest"]==poll["verified_source_digest"] and proof["source_token"]==poll["verified_token"]
        and proof["observed"]==roster["observed"] and account_balance_current(v,scope,identity,term,rt._gate.clock),
        "complete exact fresh original account roster")
    return dict(w),dict(v),dict(poll)

def _stage_debt(c,rt,identity,symbol,current):
    """Read original same-cycle semantic debt under caller-held writer.
    Explicitly includes terminal partial/cancel residual; no change to hard
    or soft exit route, and no assumption that physical capacity is authority."""
    g=rt._gateway;a=g.actions;t=g.attempts;r=g.reservations;rec=g.receipts
    market=dict(market="US",account=identity.account_id,symbol=symbol)
    # Physical pending fill and active reservation must always win.
    if c.execute(sa.select(rec.c.digest).where(g._where(rec,market),rec.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
        return DebtAudit("STR05_NATIVE_RECEIPT_DEBT")
    roots=c.execute(sa.select(a).where(a.c.market=="US",a.c.account_id==identity.account_id,
        a.c.trading_epoch_id==identity.trading_epoch_id,a.c.strategy_owner=="US_STANDARD",
        a.c.lifecycle_id==identity.lifecycle_id).limit(65)).mappings().all()
    require(len(roots)<=64,"bounded selected stage roots")
    sells=0
    for act in roots:
        require(act["env"]=="practice" and act["market"]=="US" and act["account_id"]==identity.account_id
            and act["trading_epoch_id"]==identity.trading_epoch_id and act["strategy_owner"]=="US_STANDARD"
            and act["lifecycle_id"]==identity.lifecycle_id and type(act["action"]) is str,"same semantic stage scope")
        state=act["action_state"];active=act["active_attempt_id"];action=act["action"];rem=act["remaining_target_qty"]
        # Existing ENTRY may be the actual complete single BUY, but an
        # active, retryable or uncertain old BUY also blocks a new partial.
        if active is not None or state in ("IN_FLIGHT","UNCERTAIN"):
            return DebtAudit("STR05_ACTIVE_LIFECYCLE_DEBT",rem)
        if state in ("OPEN","RETRYABLE","PARTIALLY_SATISFIED"):
            if type(rem) is not int or rem<=0:return DebtAudit("STR05_SEMANTIC_DEBT_UNPROVEN")
            return DebtAudit("STR05_UNPAID_SIBLING_TARGET",rem)
        if state!="SATISFIED" or rem!=0 or act["cumulative_filled_qty"]!=act["target_qty"]:
            return DebtAudit("STR05_SEMANTIC_DEBT_UNPROVEN")
        if action.startswith("SELL:"):
            sells+=1
            if action==ACTION:return DebtAudit("STR05_ALREADY_SATISFIED",0)
        elif action!="ENTRY":return DebtAudit("STR05_SEMANTIC_DEBT_UNPROVEN")
    if c.execute(sa.select(r.c.attempt_id).where(g._where(r,market),r.c.terminal.is_(False)).limit(1)).first():
        return DebtAudit("STR05_ACTIVE_PHYSICAL_DEBT")
    if current["holding"]<2:return DebtAudit("STR05_NO_PARTIAL_QUANTITY",0)
    if sells:return DebtAudit("STR05_COMPLETED_SELL_HISTORY_REQUIRES_TYPED_RESIDUAL_AUDIT")
    return DebtAudit("STR05_NO_PRIOR_SELL_DEBT")

def read_debt_locked(c,rt,identity,symbol,*,term,snapshot):
    try:
        _,inv,_=locked_scope(c,rt,identity,symbol,term,snapshot)
        return _stage_debt(c,rt,identity,symbol,inv)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return DebtAudit("STR05_CURRENT_SCOPE_UNPROVEN")

