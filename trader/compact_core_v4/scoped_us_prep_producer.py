"""Exact scoped, original native US PREP source composition (isolated only).

This verifies independently retained commitments to the upstream rank,
completed daily source and native lock. It does not authenticate a KIS
connection, source reader or calculate strategy scores. Only the existing
ATR formula, native selector/quality/cap checks and frozen lock adapter
decide the derived advisory membership. All three original source texts
are retained in an immutable V2 journal envelope and replayed at restart.
"""
from datetime import date,datetime,time
from hashlib import sha256
import json
import math
import re
from zoneinfo import ZoneInfo

from .decision_events import Scope
from .decision_payload import _dump,_scope,_unique_object
from .prep_workset import PrepLockEvidence
from .us_atr_daily_source import DailyATRSource,freeze_daily_source
from .us_prep_selector import select_us_prep,bind_selected_us_prep
from .native_us_rotation import theme_cluster_for
from trader.us.pb1.us_explain import validate_tradable_us_entry_style
from .us_prep_freeze import FrozenUSPrep,MAX_PAYLOAD

_RANK="US_NATIVE_RANKED_PREP_V1"
_DAILY="US_NATIVE_COMPLETED_DAILY_PREP_V1"
_LOCK="US_NATIVE_PREP_LOCK_V1"
_VERSION="US_SCOPED_PREP_FREEZE_V2"
_NY=ZoneInfo("America/New_York")


def _sha(value):
    return sha256(value.encode()).hexdigest()


def _source(raw,expected,scope,generation,version,fields):
    if (type(raw) is not str or len(raw)>MAX_PAYLOAD or type(expected) is not str
            or not re.fullmatch(r"[0-9a-f]{64}",expected) or _sha(raw)!=expected):
        raise ValueError("original PREP source commitment unproven")
    try:
        obj=json.loads(raw,object_pairs_hook=_unique_object,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON")))
    except RecursionError as exc:
        raise ValueError("original PREP source nesting unproven") from exc
    # Bound malformed nested reason/metadata before deepcopy or other
    # native helpers recurse. This is input integrity, not a risk rule.
    todo=[(obj,0)]
    while todo:
        value,depth=todo.pop()
        if depth>64:raise ValueError("original PREP source nesting unproven")
        if isinstance(value,dict):todo.extend((v,depth+1) for v in value.values())
        elif isinstance(value,list):todo.extend((v,depth+1) for v in value)
    common={"version","scope","generation","source_id","generated_at","captured_at"}
    if (type(obj) is not dict or set(obj)!=common|fields or obj["version"]!=version
            or obj["scope"]!=list(_scope(scope)) or obj["generation"]!=generation
            or type(obj["source_id"]) is not str or not obj["source_id"].strip()):
        raise ValueError("original PREP source scope or generation mismatch")
    times=[]
    for k in ("generated_at","captured_at"):
        if type(obj[k]) is not str:raise ValueError("original PREP source clock unproven")
        moment=datetime.fromisoformat(obj[k])
        if moment.tzinfo is None or moment.utcoffset() is None:
            raise ValueError("original PREP source clock unproven")
        times.append(moment)
    generated,captured=times
    local=captured.astimezone(_NY)
    # This is the original immutable PREP capture, not the current runtime
    # clock or a restart timestamp. Daily generation can precede capture.
    if generated>captured or local.date()!=scope.trading_date or local.time()>=time(9,30):
        raise ValueError("original PREP capture not before current native session")
    return obj,generated,captured


def _strict_symbols(value, *, sorted_unique=False):
    from .us_atr_evidence import _symbol
    if (type(value) is not list or any(not _symbol(x) or x=="TQQQ" for x in value)
            or len(set(value))!=len(value) or sorted_unique and value!=sorted(value)):
        raise ValueError("original PREP symbol list unproven")
    return tuple(value)


def freeze_scoped_us_prep(*,scope,generation,ranked_payload,daily_payload,lock_payload,
                          expected_ranked_source_digest,expected_original_daily_digest,
                          expected_native_lock_digest,expected_source_digest):
    if not isinstance(scope,Scope) or scope.market!="US" or type(generation) is not str or not generation:
        raise ValueError("exact US PREP scope and generation required")
    daily,d_gen,d_cap=_source(daily_payload,expected_original_daily_digest,scope,generation,_DAILY,
        {"completed_sessions","native_source","max_bar_tr_pct","max_atr_pct","rows"})
    ranked,r_gen,r_cap=_source(ranked_payload,expected_ranked_source_digest,scope,generation,_RANK,
        {"original_daily_digest","rows","constraints","rotation_regime","blocked_clusters","standby_capacity_priority"})
    locked,l_gen,l_cap=_source(lock_payload,expected_native_lock_digest,scope,generation,_LOCK,
        {"original_daily_digest","ranked_source_digest","final_symbols","hot","warm","entry_candidates"})
    if (not d_cap<=r_gen<=r_cap<=l_gen<=l_cap
            or ranked["original_daily_digest"]!=expected_original_daily_digest
            or locked["original_daily_digest"]!=expected_original_daily_digest
            or locked["ranked_source_digest"]!=expected_ranked_source_digest):
        raise ValueError("native PREP original source lineage mismatch")
    if (type(daily["completed_sessions"]) is not list
            or any(type(x) is not str or date.fromisoformat(x).isoformat()!=x for x in daily["completed_sessions"])
            or type(daily["rows"]) is not dict or type(ranked["rows"]) is not list):
        raise ValueError("original PREP daily or ranked rows malformed")
    source=DailyATRSource(scope,generation,tuple(date.fromisoformat(x) for x in daily["completed_sessions"]),
        daily["native_source"],True,daily["max_bar_tr_pct"],daily["max_atr_pct"])
    rows=ranked["rows"]
    if any(type(row) is not dict or row.get("trade_date")!=scope.trading_date.isoformat() for row in rows):
        raise ValueError("original ranked PREP row trade date mismatch")
    symbols=_strict_symbols([row.get("symbol") for row in rows])
    if any(row.get("theme_cluster")!=theme_cluster_for(row["symbol"],row) for row in rows):
        raise ValueError("original PREP native cluster derivation mismatch")
    blocked=ranked["blocked_clusters"]
    if (type(blocked) is not list or any(type(x) is not str or not x for x in blocked)
            or blocked!=sorted(set(blocked))):
        raise ValueError("original PREP blocked cluster contract unproven")
    pool,_=freeze_daily_source(source,symbols,daily["rows"])
    if pool.source_digest!=expected_source_digest:
        raise ValueError("normalized native PREP daily commitment mismatch")
    roster=select_us_prep(pool,rows,constraints=ranked["constraints"],rotation_regime=ranked["rotation_regime"],
        blocked_clusters=frozenset(blocked),standby_capacity_priority=ranked["standby_capacity_priority"],
        verified_native_scores=True)
    final=_strict_symbols(locked["final_symbols"]);hot=_strict_symbols(locked["hot"]);warm=_strict_symbols(locked["warm"])
    entry=frozenset(_strict_symbols(locked["entry_candidates"],sorted_unique=True))
    if final!=roster.final_symbols:
        raise ValueError("original native lock final roster disagrees with exact selector")
    native_lock=PrepLockEvidence(scope,hot,warm,entry,expected_native_lock_digest,True)
    selection=bind_selected_us_prep(pool,roster,native_lock)
    # Native PREP scores and theme fields remain exactly as supplied to
    # the selector. The runtime binding below cannot promote a mismatched
    # later candidate score or market regime. No intraday signal is created.
    scored=[]
    for r in roster.final30_scored:
        score=r["score_final"];trend=r.get("trend_score");theme=r["theme_cluster"]
        style_ok,style=validate_tradable_us_entry_style(r["entry_style_selected"])
        if (type(score) not in (int,float) or not math.isfinite(score) or type(trend) not in (int,float)
                or not math.isfinite(trend) or type(theme) is not str or not style_ok):
            raise ValueError("original final PREP score/style fields unproven")
        scored.append((r["symbol"],score,trend,theme,style))
    rows_tuple=tuple(scored)
    regime=ranked["constraints"]["market_regime"]
    payload=_dump([_VERSION,ranked_payload,daily_payload,lock_payload,list(final),
        sorted(selection.entry_lock.entry_candidates),roster.candidate_quality_ok,rows_tuple,regime])
    if len(payload)>MAX_PAYLOAD:raise ValueError("scoped PREP envelope too large")
    return FrozenUSPrep(selection,payload,_sha(payload),expected_ranked_source_digest,rows_tuple,regime)


def restore_scoped_us_prep(payload,body,*,expected_scope,expected_generation,expected_digest,
        expected_source_digest,expected_native_lock_digest,expected_ranked_source_digest,
        expected_original_daily_digest):
    if type(body) is not list or len(body)!=9 or body[0]!=_VERSION:
        raise ValueError("invalid scoped PREP envelope")
    snap=freeze_scoped_us_prep(scope=expected_scope,generation=expected_generation,
        ranked_payload=body[1],daily_payload=body[2],lock_payload=body[3],
        expected_ranked_source_digest=expected_ranked_source_digest,
        expected_original_daily_digest=expected_original_daily_digest,
        expected_native_lock_digest=expected_native_lock_digest,expected_source_digest=expected_source_digest)
    if snap.payload!=payload or snap.digest!=expected_digest:
        raise ValueError("scoped PREP exact native replay mismatch")
    return snap
