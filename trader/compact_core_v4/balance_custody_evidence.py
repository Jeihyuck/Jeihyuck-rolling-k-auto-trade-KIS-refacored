"""Isolated shared account snapshot freshness, independent of quote age."""
from datetime import datetime,timedelta
from hashlib import sha256
import json


def account_balance_current(custody,scope,identity,term,clock,*,conn=None,gateway=None):
    if not str(custody["snapshot_id"]).startswith("account-balance-"):
        return True
    proof=custody["account_source_proof"]
    if not isinstance(proof,dict) or not callable(clock):
        return False
    try:
        observed=datetime.fromisoformat(proof["observed"])
        now=clock()
        clock_scope_current=(proof["snapshot"]==custody["snapshot_id"] and proof["epoch"]==scope.epoch
            and proof["market"]==scope.market and proof["account"]==sha256(scope.account.encode()).hexdigest()
            and proof["symbol"]==custody["symbol"] and proof["owner"]==identity.strategy_owner
            and proof["lifecycle"]==identity.lifecycle_id
            and proof["date"]==scope.trading_date.isoformat() and type(proof["term"]) is int and proof["term"]==term
            and proof["revision"]==custody["revision"] and proof["holding"]==custody["holding"]
            and proof["orderable"]==custody["orderable"] and observed.tzinfo is not None
            and now.tzinfo is not None and observed<=now<observed+timedelta(seconds=30))
        if not clock_scope_current:return False
        # Only ordinary KR custody produced by the account reader is covered.
        # The caller already holds the same account writer/custody locks used
        # by the poll and refresh. A prior clock alone can no longer establish
        # authority after a newer failed/omitted/partial account observation.
        if scope.market=="KR" and identity.strategy_owner=="PB1":
            if (conn is None or gateway is None or any(type(proof.get(k)) is not int
                    for k in ("revision","holding","orderable","term"))):return False
            token=proof.get("source_token")
            digest=account_source_digest(scope,term,token,proof["observed"],proof.get("rows_sha256"))
            if proof.get("source_digest")!=digest:return False
            import sqlalchemy as sa
            poll=gateway.balance_poll_state
            matched=conn.execute(sa.select(poll.c.verified_token).where(
                gateway._where(poll,dict(market=scope.market,account=proof["account"])),
                poll.c.verified_token==token,poll.c.verified_source_digest==digest,
                poll.c.failures==0,poll.c.next_ms==0,poll.c.active_token.is_(None))).scalar_one_or_none()==token
            return matched and observed<=clock()<observed+timedelta(seconds=30)
        return True
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return False


def account_source_digest(scope,term,token,observed_text,rows_sha256):
    """Bind the original complete GET clock and scope to its durable generation."""
    if (scope.market not in ("KR","US") or type(term) is not int or term<1
            or not isinstance(token,str) or len(token)!=32 or any(c not in "0123456789abcdef" for c in token)
            or not isinstance(observed_text,str)
            or not isinstance(rows_sha256,str) or len(rows_sha256)!=64
            or any(c not in "0123456789abcdef" for c in rows_sha256)):
        raise ValueError("unproven original account source identity")
    observed=datetime.fromisoformat(observed_text)
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("original account source time unproven")
    fields=(scope.market+"_ORIGINAL_BALANCE_V1",scope.market,sha256(scope.account.encode()).hexdigest(),
            scope.epoch,scope.trading_date.isoformat(),term,token,observed_text,rows_sha256)
    return sha256(json.dumps(fields,separators=(",",":"),ensure_ascii=True).encode()).hexdigest()
