"""Exact source compatibility baseline: no final-gate patch or forced BUY.
The original signed fixture, native READY fixture and frozen PREP fixture have
different dates and scope facts. Do not re-date source records or fabricate a lock.
"""
import os,sys,json,hashlib
from pathlib import Path
from copy import deepcopy
from urllib.parse import urlsplit
assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("KIS_ENV")=="practice" and os.getenv("DRY_RUN")=="1" and os.getenv("ALLOW_REAL_ORDER")=="0"
root=Path.cwd()
assert (root/".git").is_file()
def block(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("no native transport or process allowed")
    if event=="sqlite3.connect":
        loc=os.fsdecode(args[0])
        if loc!=":memory:" and not Path(loc).resolve().is_relative_to(Path(os.getenv("TMPDIR","/tmp")).resolve()):
            raise RuntimeError("only isolated fixture SQLite")
sys.addaudithook(block)
import pytest
import sqlalchemy as sa
import requests
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,default=str)
def digest(v):return hashlib.sha256(canonical(v).encode()).hexdigest()
def params(fn):
    ms=[m for m in fn.pytestmark if m.name=="parametrize"]
    assert len(ms)==1
    return ms[0].args[1]
def ensure_no_http(*a,**k):raise AssertionError("Unexpected actual HTTP in no-order fixture")
requests.sessions.Session.request=ensure_no_http


from datetime import datetime
from zoneinfo import ZoneInfo
from tempfile import TemporaryDirectory
from contextlib import closing
NY=ZoneInfo("America/New_York")

def main():
    from tests.us import test_us_four_family_buy_contract_chain_20261010 as gen_fixture
    from tests.us import test_us_price_aware_opening_entry_20261029 as ready_fixture
    from tests.us import test_us_20261203_prep_real_readback as lock_fixture
    from trader.us.pb1 import us_entry_engine as entry
    from trader.us.execution import order_router as router
    from trader.us.db import repos
    from trader.us.entry_timing import opening_observer as obs, opportunity
    from trader.us import prep_contract as pc
    from trader.us.decision_evidence_5w1h import verify_decision_evidence
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract

    source=entry.generate_entry_intents; route=router.route_order; orig_argv=[];signed=[]
    def generate(*a,**kw):
        assert not a
        orig_argv.append({k:deepcopy(v) for k,v in kw.items() if k not in {"provider","diagnostics"}})
        return source(*a,**kw)
    def signal(intent,*a,**kw):
        assert kw.get("signal_only") is True
        result=route(intent,*a,**kw);signed.append(deepcopy(result));return result
    def no_persist(*a,**kw):raise AssertionError("unexpected original order persistence")
    with pytest.MonkeyPatch.context() as m:
        m.setattr(entry,"generate_entry_intents",generate)
        m.setattr(router,"route_order",signal)
        m.setattr(repos,"save_order_intent",no_persist)
        gen_fixture.test_standard_style_prep_db_live_buy_frozen_contract(m,"pb1_pullback","ENTRY_PULLBACK","pullback")
    assert len(orig_argv)==len(signed)==1 and signed[0]["status"]=="SIGNAL_ONLY"
    orig=orig_argv[0]
    assert orig["now"].date().isoformat()=="2026-10-09"
    assert len(orig["watchlist_entries"])==1
    candidate=orig["watchlist_entries"][0]
    assert candidate["symbol"]=="AAPL"
    exact_intent=signed[0]["intent"]; ev=exact_intent["meta"]["entry_decision_evidence_5w1h"]
    contract=exact_intent["meta"]["entry_exit_contract"]
    assert verify_decision_evidence(ev) and verify_us_entry_exit_contract(contract)
    assert contract["entry_provenance"]["entry_decision_evidence_5w1h"]==ev
    assert ev["who"]["code_sha"]==os.environ["US_PINNED_CODE_SHA"]

    # Independently execute the existing READY fixture and capture operands.
    old=ready_fixture.evaluate_price_opportunity; observed=[]
    def evaluate(**kw):
        out=old(**kw);observed.append((deepcopy(kw),deepcopy(out)));return out
    with pytest.MonkeyPatch.context() as m:
        m.setattr(ready_fixture,"evaluate_price_opportunity",evaluate)
        ready_fixture.test_reversal_price_room_ready_requires_true_contiguous_minute_bars()
    assert len(observed)==1
    args,out=observed[0]
    now=args["now_et"];day=args["trade_date"];raw=ready_fixture.sample_native_rows()
    quote=args["quote"]; bars=args["verified_bars"]
    assert day=="2026-10-28" and now.date().isoformat()==day and out["state"]=="READY"
    assert args["style"]=="ENTRY_PULLBACK" and len(raw)==len(bars)==34
    assert not any("symbol" in row or "exchange" in row for row in raw)
    assert "symbol" not in quote and "exchange" not in quote
    assert not any(k in quote for k in ("source_at","exchange_time","native_exchange_at","received_at"))
    assert opportunity.normalize_bars(raw,trade_date=day,now_et=now)==bars
    assert out["broker_authorized"] is False

    # Exact existing independent PREP builder->writer->priority->reader fixture.
    # Its untouched date is Dec1, not Oct9 or Oct28. No re-signing/re-dating.
    case_results=[]; lock_info={}
    with TemporaryDirectory(prefix="s11-da-native-generator-") as td, pytest.MonkeyPatch.context() as m:
        isolated=Path(td)
        lock_fixture.test_actual_builder_writer_observer_and_entry_reader_share_disk_hash(isolated,m)
        # Existing fixture patches disk path locations only; its immutable full
        # original PREP is still a Dec1 record. Redirect private observer root
        # to this disposable location, not a live/runtime copy.
        m.setattr(obs,"_US_PROJECT_ROOT",isolated)
        scope="scope:epoch"
        lock_day=lock_fixture.DAY
        lock_clock=datetime(2026,12,1,8,30,tzinfo=NY).timestamp()+1
        frozen=obs.locked_prep_entry_pairs(env="practice",scope=scope,trade_date=lock_day,base=isolated,now_epoch=lock_clock)
        assert len(frozen)==8 and lock_day!=day and lock_day!=orig["now"].date().isoformat()
        lock_info=dict(frozen_date=lock_day,frozen_pairs=sorted(frozen),exact_existing_lock_fixture=True)
        try:
            obs.locked_prep_entry_pairs(env="practice",scope=scope,trade_date=day,base=isolated,now_epoch=now.timestamp())
        except ValueError as e:
            assert "PREP_LOCK_DATE_MISMATCH" in str(e)
            lock_info["wrong_day_reason"]=str(e)
        else:raise AssertionError("different-day frozen lock authenticated native READY")
        # Original native rows have no symbol; this AAPL association is explicit
        # TEST-ONLY provider scope. Real observer persistence and scoped read,
        # no injected final proof, no synthesized bar or source timestamp.
        p=obs.store_path(env="practice",account_scope=scope,trade_date=day)
        with closing(obs.open_store(p)) as db:
            assert obs.persist_bars(db,trade_date=day,symbol=candidate["symbol"],owner="US_STANDARD",native_rows=raw,now_et=now)==34
            assert obs.load_bars(db,trade_date=day,symbol=candidate["symbol"])==bars
            assert obs.load_bars(db,trade_date=day,symbol="FOREIGN")==[]
            assert obs.load_bars(db,trade_date="2026-10-09",symbol=candidate["symbol"])==[]
        m.setattr(repos,"_get_engine_or_none",lambda:None)
        m.setattr(repos,"save_order_intent",no_persist)
        m.setenv("US_ENTRY_WINDOW_SCOPE",scope)
        m.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED","1")
        # Exercise existing approved-mode logic without changing any threshold
        # or final qualification. Both default shadow and test enforce must
        # respect the independent frozen PREP scope/date guard.
        m.setenv("US_MIN_ENTRY_SCORE","0.01")
        m.setenv("US_MAX_NEW_ENTRIES_PER_TICK","1")
        m.setenv("US_MAX_ORDER_USD","5000")
        m.setenv("US_MAX_POSITION_WEIGHT","1")
        m.setenv("US_MIN_CASH_BUFFER_USD","0")
        m.setenv("US_MAX_DAILY_NOTIONAL_USD","50000")
        for mode in ("SHADOW","ENFORCE"):
            m.setenv("US_ENTRY_OPPORTUNITY_MODE",mode)
            if mode=="ENFORCE":m.setenv("US_ENTRY_OPPORTUNITY_APPROVED","1")
            calls=[]
            class Provider:
                def get_current_price(self,symbol,exchange):
                    calls.append([symbol,exchange]);return deepcopy(quote)
            diagnostics={}
            kw=deepcopy(orig);kw["now"]=now
            intents=source(**kw,provider=Provider(),diagnostics=diagnostics)
            blocked=[b for b in diagnostics.get("blocked",[]) if b["symbol"]==candidate["symbol"]]
            assert not intents and not calls,diagnostics
            assert any(b["reason"]=="outside_locked_prep_hot_warm" for b in blocked),diagnostics
            assert not diagnostics.get("price_opportunity"),diagnostics
            case_results.append(dict(mode=mode,intents=0,provider_calls=0,reason="outside_locked_prep_hot_warm",blocked=blocked))
    return dict(original_fixture_date=orig["now"].date().isoformat(),symbol=candidate["symbol"],style="ENTRY_PULLBACK",
        original_signed_contract_sha=contract["sha256"],original_signed_5w1h_sha=ev["sha256"],original_signed_contract=contract,
        original_qty=exact_intent["qty"],original_limit=exact_intent["limit_price"],original_candidate_digest=digest(candidate),
        independent_ready_date=day,ready_quote=quote,ready_rows=raw,ready_evidence=out,ready_native_input_digest=digest(args),
        persisted_exact_rows=34,ready_scope_association_test_only=True,source_quote_has_symbol=False,source_quote_has_native_timestamp=False,
        scoped_lock=lock_info,actual_full_generator_attempts=case_results,
        common_authenticated_source=False,joined_signed_contract=None,v4_full_compare_possible=False,
        missing_adapter=["same dated scoped independently authenticated final30/PREP lock and original selected family",
                         "symbol/exchange/account/epoch binding of original native minute and WS quote",
                         "original native clock and generation provenance",
                         "actual current policy/risk/final-preflight and original cycle identity"],
        original_order_persistence_calls=0,broker_calls=0,formal_acceptance=False,operating_action=False)
if __name__=="__main__":
    print("S11_DA_NATIVE_GENERATOR_JOIN_BASELINE="+canonical(main()),flush=True)
