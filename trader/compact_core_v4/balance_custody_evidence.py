"""Isolated shared account snapshot freshness, independent of quote age."""
from datetime import datetime,timedelta
from hashlib import sha256
import json


def account_balance_current(custody,scope,identity,term,clock):
    if not str(custody["snapshot_id"]).startswith("account-balance-"):
        return True
    proof=custody["account_source_proof"]
    if not isinstance(proof,dict) or not callable(clock):
        return False
    try:
        observed=datetime.fromisoformat(proof["observed"])
        now=clock()
        return (proof["snapshot"]==custody["snapshot_id"] and proof["epoch"]==scope.epoch
            and proof["market"]==scope.market and proof["account"]==sha256(scope.account.encode()).hexdigest()
            and proof["symbol"]==custody["symbol"] and proof["owner"]==identity.strategy_owner
            and proof["lifecycle"]==identity.lifecycle_id
            and proof["date"]==scope.trading_date.isoformat() and type(proof["term"]) is int and proof["term"]==term
            and proof["revision"]==custody["revision"] and proof["holding"]==custody["holding"]
            and proof["orderable"]==custody["orderable"] and observed.tzinfo is not None
            and now.tzinfo is not None and observed<=now<observed+timedelta(seconds=30))
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return False


def account_source_digest(scope,term,token,observed_text,rows_sha256):
    """Bind the original complete GET clock and scope to its durable generation."""
    if (scope.market!="US" or type(term) is not int or term<1
            or not isinstance(token,str) or len(token)!=32 or any(c not in "0123456789abcdef" for c in token)
            or not isinstance(observed_text,str)
            or not isinstance(rows_sha256,str) or len(rows_sha256)!=64
            or any(c not in "0123456789abcdef" for c in rows_sha256)):
        raise ValueError("unproven original account source identity")
    observed=datetime.fromisoformat(observed_text)
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("original account source time unproven")
    fields=("US_ORIGINAL_BALANCE_V1",scope.market,sha256(scope.account.encode()).hexdigest(),
            scope.epoch,scope.trading_date.isoformat(),term,token,observed_text,rows_sha256)
    return sha256(json.dumps(fields,separators=(",",":"),ensure_ascii=True).encode()).hexdigest()
