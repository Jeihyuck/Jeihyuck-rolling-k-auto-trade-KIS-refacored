"""Narrow current-complete-source quantity contradiction for US native hard stops.

No new quantity, source authority or recovery. An old valid local proof is
still the existing fallback when a newer exact explicit row cannot be proven.
"""
from datetime import datetime
import sqlalchemy as sa
from .balance_custody_evidence import account_source_digest
from .recovery_sources import CustodyRow,balance_rows_digest

_TOKEN="_us_latest_poll_token"
_DIGEST="_us_latest_poll_digest"
_ROSTER="_us_latest_poll_roster"
_REQUESTED="_us_latest_transport_qty"


def us_hard_stop_account_snapshot(scope,identity,symbol,snapshot):
    return (scope.market=="US" and identity.env=="practice" and identity.market=="US"
            and identity.strategy_owner=="US_STANDARD" and identity.action=="SELL:HARD_STOP_FULL_EXIT"
            and identity.action_instance is None and symbol!="TQQQ" and isinstance(snapshot,str)
            and snapshot.startswith("account-balance-"))


def locked_custody_with_latest_roster(conn,g,physical):
    """Caller already holds the exact account writer; lock custody ONLY.

    The poll lease/publication/failure writers use that same writer. Read
    fresh current source alongside custody, never acquire a poll row lock or
    cache any proof. The ordinary same-token route need not decode the roster.
    """
    custody,poll=g.custody,g.balance_poll_state
    where=g._where(custody,physical)
    if conn.dialect.name=="sqlite":
        conn.execute(custody.update().where(where).values(holding=custody.c.holding))
    old_token=custody.c.account_source_proof["source_token"].as_string()
    changed=sa.and_(poll.c.verified_token.is_not(None),poll.c.verified_token.is_distinct_from(old_token))
    source=sa.case((changed,poll.c.verified_roster),else_=None).label(_ROSTER)
    stmt=sa.select(custody,poll.c.verified_token.label(_TOKEN),poll.c.verified_source_digest.label(_DIGEST),source
        ).select_from(custody.outerjoin(poll,sa.and_(poll.c.market==custody.c.market,poll.c.account==custody.c.account))
        ).where(where).with_for_update(of=custody)
    return conn.execute(stmt).mappings().one_or_none()


def verified_latest_quantity_lower(custody,scope,term,requested,clock):
    """True only for an exact later retained complete explicit lower row.

    Same-token, missing/omitted, invalid or out-of-scope witnesses are not
    affirmative new proof and do not extend the existing local proof. US
    retains its last completed source through a later failed/active GET; an
    exact known lower is not erased by those unverified attempts.
    """
    if type(requested) is not int or requested<=0:return False
    try:
        proof=custody["account_source_proof"];roster=custody[_ROSTER]
        token=custody[_TOKEN];source_digest=custody[_DIGEST]
        if (not isinstance(proof,dict) or not isinstance(roster,dict) or token==proof.get("source_token")
                or set(roster)!={"observed","rows_sha256","rows"}):
            return False
        # Both source generations must be coherently scoped. Never infer a
        # replacement from a local snapshot's display clock or raw alias.
        old_observed=datetime.fromisoformat(proof["observed"])
        old_digest=account_source_digest(scope,term,proof["source_token"],proof["observed"],proof["rows_sha256"])
        if proof["source_digest"]!=old_digest:return False
        observed=datetime.fromisoformat(roster["observed"]);now=clock()
        if (old_observed.tzinfo is None or observed.tzinfo is None or now.tzinfo is None
                or not old_observed<=observed<=now):
            return False
        if source_digest!=account_source_digest(scope,term,token,roster["observed"],roster["rows_sha256"]):
            return False
        raw=roster["rows"]
        if type(raw) is not list:return False
        rows=[];seen=set();target=None
        for row in raw:
            if (type(row) is not list or len(row)!=3 or type(row[0]) is not str or not row[0]
                    or type(row[1]) is not int or type(row[2]) is not int
                    or not 0<=row[2]<=row[1]<=2**31-1 or row[0] in seen):
                return False
            symbol,holding,orderable=row;seen.add(symbol)
            rows.append(CustodyRow(symbol,holding,orderable))
            if symbol==custody["symbol"]:target=(holding,orderable)
        if balance_rows_digest(tuple(rows))!=roster["rows_sha256"] or target is None:
            return False
        return min(target)<requested
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return False
