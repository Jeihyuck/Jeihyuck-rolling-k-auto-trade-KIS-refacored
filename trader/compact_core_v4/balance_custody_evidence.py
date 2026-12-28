"""Isolated shared account snapshot freshness, independent of quote age."""
from datetime import datetime,timedelta
from hashlib import sha256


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
