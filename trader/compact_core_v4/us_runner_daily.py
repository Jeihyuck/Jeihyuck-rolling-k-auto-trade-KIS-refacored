"""Isolated PREP-produced native US V3 Runner daily feature.

Consumes a supplied original read-only cache envelope, never reads a runtime
file or reaches KIS. Cache SHA detects corruption, explicit source attestation
is still fixture provenance, not proof of real broker authentication.
"""
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from hashlib import sha256
import json
from math import isfinite
from trader.us.entry_exit_contract import verify_us_entry_exit_contract,US_SWING_V3_CONTRACT_VERSION
from trader.us.pb1.swing_runner_exit_v3 import chandelier_from_verified_completed_bars
from trader.us.market_calendar import previous_completed_us_session,us_calendar_load_error,is_us_trading_day
from .decision_events import Scope
from .decision_payload import _scope
from .us_atr_evidence import _symbol

CACHE_CONTRACT="US_V3_COMPLETED_KIS_DAILY_MODP0_V1"
PROVIDER="AUTHENTICATED_KIS_PRACTICE_GET_US_DAILY_PRICE_HISTORY"
QUARANTINE=frozenset({"CL","MDLZ","GILD"})


def cache_digest(facts):
    # Native cache envelope uses UTF-8 and ensure_ascii=False.
    return sha256(json.dumps(facts,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode("utf-8")).hexdigest()


def _aware(x):
    return isinstance(x,datetime) and x.tzinfo is not None and x.utcoffset() is not None


@dataclass(frozen=True)
class USRunnerDailyFeature:
    scope: Scope
    symbol: str
    exchange: str
    contract_sha: str
    captured: datetime
    cache_sha: str
    rows_count: int
    # Immutable calculated feature only; raw 44–80 bars are not repeatedly
    # carried through every quote or reprocessed in the execution lane.
    result: tuple
    verified: bool
    feature_digest: str

    def digest(self):
        return cache_digest(dict(scope=_scope(self.scope),symbol=self.symbol,exchange=self.exchange,
            contract_sha=self.contract_sha,captured=self.captured.isoformat(),cache_sha=self.cache_sha,
            rows_count=self.rows_count,result=self.result,verified=self.verified))

    def evidence(self,scope,symbol,exchange,contract_sha,now):
        if (self.verified is not True or self.feature_digest!=self.digest() or self.scope!=scope or self.symbol!=symbol
                or self.exchange!=exchange or self.contract_sha!=contract_sha
                or not _aware(now) or not _aware(self.captured)
                or not timedelta(0)<=now-self.captured<=timedelta(hours=24)):
            return {"valid":False,"reason":"KIS_COMPLETED_CACHE_MISSING_OR_STALE"}
        return dict(self.result)


def build_runner_daily_feature(*,scope,symbol,exchange,contract,cache,verified_original_source,now):
    """Verify native cache once and run the exact original Wilder/ratchet.

    Neither arbitrary position ATR nor a self-asserted daily marker is used.
    Full original cache provenance, contract and completed exchange day are
    retained. None means unavailable ATR; native non-ATR Runner rules remain
    separate and are not replaced with a synthetic value.
    """
    if (not isinstance(scope,Scope) or scope.market!="US" or not _symbol(symbol)
            or symbol in QUARANTINE or not isinstance(exchange,str) or not exchange
            or verified_original_source is not True or not _aware(now)
            or not isinstance(contract,dict) or not verify_us_entry_exit_contract(contract)
            or contract.get("version")!=US_SWING_V3_CONTRACT_VERSION
            or contract.get("strategy_owner")!="US_STANDARD"
            or not isinstance(cache,dict)):
        return None
    try:
        facts={k:v for k,v in cache.items() if k!="sha256"};signature=cache.get("sha256")
        captured=datetime.fromisoformat(str(facts["captured_utc"]).replace("Z","+00:00"))
        if (not isinstance(signature,str) or signature!=cache_digest(facts)
                or not _aware(captured) or not timedelta(0)<=now-captured<=timedelta(hours=24)
                or facts["contract"]!=CACHE_CONTRACT or facts["symbol"]!=symbol or facts["exchange"]!=exchange
                or facts["decision_date"]!=scope.trading_date.isoformat() or facts["provider"]!=PROVIDER
                or facts["modp"]!="0" or us_calendar_load_error()
                or not is_us_trading_day(scope.trading_date)):
            return None
        latest=previous_completed_us_session(scope.trading_date)
        if facts["last_completed_date"]!=latest.isoformat():return None
        rows=facts["bars"]
        if not isinstance(rows,list) or not 44<=len(rows)<=80:return None
        previous_day=None;previous_close=None
        for row in rows:
            if (not isinstance(row,dict) or row.get("complete") is not True
                    or row.get("source")!="KIS_DAILY_VERIFIED" or row.get("adjustment_basis")!="RAW_KIS_MODP0"):
                return None
            day=date.fromisoformat(row["trade_date"])
            if day>=scope.trading_date or (previous_day is not None and day<=previous_day) or not is_us_trading_day(day):
                return None
            h,l,c=(float(row[k]) for k in ("high","low","close"))
            if any(isinstance(row[k],bool) for k in ("high","low","close")) or not all(isfinite(v) for v in (h,l,c)) or not 0<l<=c<=h:
                return None
            if previous_close is not None and not .60<=c/previous_close<=1.40:return None
            previous_day,previous_close=day,c
        if previous_day!=latest:return None
        policy=contract["management"]["runner_exit"]
        result=chandelier_from_verified_completed_bars(rows,decision_date=scope.trading_date.isoformat(),
            atr_period=int(policy["atr_period"]),lookback=int(policy["chandelier_lookback"]),
            multiplier=float(policy["chandelier_atr_mult"]),ratchet=bool(policy["chandelier_ratchet"]))
        if result.get("valid") is not True or result.get("as_of_date")!=latest.isoformat():return None
        from dataclasses import replace
        feature=USRunnerDailyFeature(scope,symbol,exchange,contract["sha256"],captured,signature,len(rows),
                                    tuple(sorted(result.items())),True,"")
        return replace(feature,feature_digest=feature.digest())
    except (ValueError,TypeError,KeyError,ArithmeticError,AttributeError,OverflowError):
        return None
