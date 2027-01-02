"""Validation-only actual captured KR source chronology through approved V4 adapter/window."""
from datetime import datetime,timedelta
from decimal import Decimal
import json,os
from pathlib import Path
from zoneinfo import ZoneInfo
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow

def economic(b):
    return b.start,b.open,b.high,b.low,b.close,b.volume,b.turnover

def main():
    payload=json.loads(Path(os.environ["KR_MINUTE_CAPTURE"]).read_text())
    assert payload["kind"]=="KR_SYNTHETIC_ACTUAL_HTTP_MINUTE_CHRONOLOGY" and not payload["actual_auth"] and payload["real_orders"]==0
    ks=ZoneInfo("Asia/Seoul");day=datetime.strptime(payload["day"],"%Y%m%d").date()
    scope=Scope("KR",payload["account"],day,"epoch")
    opening=datetime.combine(day,datetime.min.time(),ks)+timedelta(hours=9)
    close=opening+timedelta(hours=6,minutes=30)
    source="KIS_FHKST03010200";gen="fixture-diagnostic-native-minute"
    checks=payload["checks"];assert checks["true-final"]["stable"]==checks["cached-replay-c-late"]["stable"]==3
    assert checks["true-final"]["conflict"] is checks["cached-replay-c-late"]["conflict"] is False
    assert checks["same-id-replay"]["stable"]==1 and payload["actual_fast_span"]<10 and min(payload["true_intervals"])>=60
    def adapt(row,obs,seq):
        return adapt_verified_bar(row,scope=scope,symbol=code,source=source,generation=gen,
            local_sequence=seq,observed_at=datetime.fromisoformat(obs),session_open=opening,
            session_close=close,verified_native_scope=True)
    for code in ("005930","000660"):
        caps=payload["captures"]
        win=IncrementalBarWindow(scope,code,source,gen,session_open=opening,recent_limit=8)
        seq=0
        for suffix in ("initial-a","initial-b"):
            cap=caps[code+"-"+suffix];assert cap["code"]==code
            for raw,canonical in zip(cap["rows"],cap["canonical_rows"]):
                # Exact raw native GET format has no canonical timestamp; the
                # original DA cleaner added only derived native bar start.
                assert "timestamp" not in raw and "timestamp" in canonical
                assert {k:v for k,v in canonical.items() if k!="timestamp"}==raw
                assert adapt(raw,cap["receipt_observed_at"],seq) is None
                b=adapt(canonical,cap["receipt_observed_at"],seq)
                assert b is not None and win.add(b)=="ADDED"
                seq+=1
        snap=win.snapshot();old=snap.recent_bars[-1]
        assert snap.count==38 and snap.opening_complete and not snap.coverage_has_gap and old.close==Decimal(25000)
        samecap=caps[code+"-coherent"]
        same=adapt(samecap["canonical_rows"][0],samecap["receipt_observed_at"],38)
        assert same is not None and economic(old)==economic(same) and old.event!=same.event
        assert same.event.observed_at>old.event.observed_at
        assert win.add(same)=="REBUILD_REQUIRED" and win.snapshot()==snap
        # Do not restamp this new HTTP observation as the original event.
        # Only exact already-retained old event itself is an unchanged replay.
        assert win.add(old)=="DUPLICATE" and win.snapshot()==snap
        cap=caps[code+"-correction-a"]
        altered=adapt(cap["canonical_rows"][0],cap["receipt_observed_at"],39)
        assert altered is not None and economic(old)!=economic(altered) and altered.close==Decimal(24000)
        assert win.add(altered)=="REBUILD_REQUIRED" and win.snapshot()==snap
        # Existing bounded window does not persist a correction flag. This is
        # caller rebuild responsibility, not an observed automatic adapter path.
        later=caps[code+"-next-after-conflict"]
        new=adapt(later["canonical_rows"][0],later["receipt_observed_at"],40)
        assert new is not None and win.add(new)=="ADDED"
        final=win.snapshot()
        assert final.count==39 and not final.coverage_has_gap
        assert any(b.start==old.start and b.close==Decimal(25000) for b in final.recent_bars)
        assert samecap["rows"][0]["_kis_http_observation_id"]!=cap["rows"][0]["_kis_http_observation_id"]
        assert not hasattr(same,"_kis_http_observation_id") and not hasattr(altered,"_kis_http_observation_id")
        print("KR_V4_MINUTE_CHRONOLOGY "+json.dumps(dict(code=code,initial=38,raw_without_canonical_denied=True,
            coherent_new_http="REBUILD_REQUIRED",exact_retained_event="DUPLICATE",actual_correction="REBUILD_REQUIRED",
            correction_snapshot_unchanged=True,later_new_bar="ADDED",retained_old_close=int(old.close),window_gap=False,
            raw_http_id_not_in_completed_bar=True,observation_clock_preserved=True,source_auth=False,orders=0),sort_keys=True))
if __name__=="__main__":main()
