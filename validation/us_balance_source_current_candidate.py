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
        # Ordinary US account custody also carries the original generation
        # and complete roster. A newer verified read may leave an active
        # attempt's exact old custody row untouched. Preserve its original
        # TTL only if the *current* full account source still proves the same
        # symbol quantity; do not infer holdings, extend TTL or authorize.
        if scope.market=="US" and identity.strategy_owner=="US_STANDARD" and custody["symbol"]!="TQQQ":
            return _us_account_source_current(custody,scope,term,clock,conn,gateway,proof,observed)
        return True
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return False


def _us_account_source_current(custody,scope,term,clock,conn,gateway,proof,old_observed):
    """Same original writer/custody, current full US roster, no new authority."""
    if (conn is None or gateway is None or conn.engine is not gateway.engine or not conn.in_transaction()
            or type(term) is not int or term<1
            or any(type(proof.get(k)) is not int for k in ("revision","holding","orderable","term"))
            or any(type(custody[k]) is not int for k in ("revision","holding","orderable"))
            or not 0<=custody["orderable"]<=custody["holding"]<=2**31-1):
        return False
    original_token=proof.get("source_token")
    original_digest=account_source_digest(scope,term,original_token,proof["observed"],proof.get("rows_sha256"))
    if proof.get("source_digest")!=original_digest:return False
    import sqlalchemy as sa
    from .recovery_sources import CustodyRow,balance_rows_digest
    poll=gateway.balance_poll_state
    # One fresh query in the original writer/custody transaction. A failed,
    # deferred or active attempted source cannot use the retained old roster.
    current=conn.execute(sa.select(poll.c.verified_token,poll.c.verified_source_digest,poll.c.verified_roster).where(
        gateway._where(poll,dict(market="US",account=proof["account"])),poll.c.failures==0,
        poll.c.next_ms==0,poll.c.active_token.is_(None),poll.c.lease_until_ms.is_(None))).mappings().one_or_none()
    if current is None:return False
    token=current["verified_token"];roster=current["verified_roster"]
    if type(roster) is not dict or set(roster)!={"observed","rows_sha256","rows"} or type(roster["observed"]) is not str:
        return False
    observed=datetime.fromisoformat(roster["observed"])
    if observed.utcoffset() is None or observed<old_observed or type(roster["rows"]) is not list:return False
    expected=account_source_digest(scope,term,token,roster["observed"],roster["rows_sha256"])
    if current["verified_source_digest"]!=expected:return False
    if token==original_token and (expected!=original_digest or roster["observed"]!=proof["observed"]
            or roster["rows_sha256"]!=proof["rows_sha256"]):
        return False
    rows=[];symbols=set();target=None
    for item in roster["rows"]:
        if type(item) is not list or len(item)!=3:return False
        sym,holding,orderable=item
        if (type(sym) is not str or not sym or sym in symbols or type(holding) is not int or type(orderable) is not int
                or not 0<=orderable<=holding<=2**31-1):return False
        symbols.add(sym);rows.append(CustodyRow(sym,holding,orderable))
        if sym==custody["symbol"]:target=(holding,orderable)
    if balance_rows_digest(tuple(rows))!=roster["rows_sha256"] or target!=(custody["holding"],custody["orderable"]):
        return False
    # Old proof's TTL is still required *after* reading the new source.
    # A new account GET, even same exact quantities, never refreshes the
    # linked attempt's old snapshot/TTL or any order/owner authority.
    now=clock()
    return (now.utcoffset() is not None and old_observed<=observed<=now
            and now<old_observed+timedelta(seconds=30) and now<observed+timedelta(seconds=30))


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
