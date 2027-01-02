"""Validation-only same-input original/candidate safety and SQL/time trace.
One synthetic lifecycle per case/load/engine; not a whole tick performance gate.
"""
import json,sys
from pathlib import Path
MARK="COMMON_NATIVE_SOURCE_LOSS_PAIRED "
def summarize(path):
    rows=[json.loads(s[len(MARK):]) for s in Path(path).read_text().splitlines() if s.startswith(MARK)]
    assert len(rows)==80
    groups={}
    for r in rows:
        assert r["real_orders"]==0 and r["order_authorized"] is False
        key=(r["market"],r["kind"],r["phase"])
        assert r["variant"] in ("original","candidate")
        group=groups.setdefault(key,{})
        assert r["variant"] not in group;group[r["variant"]]=r
    assert len(groups)==40 and all(set(g)=={"original","candidate"} for g in groups.values())
    healthy={};safety=[];kr_parity=[]
    for key,g in sorted(groups.items()):
        market,kind,phase=key;o=g["original"];c=g["candidate"]
        assert o["load"]==c["load"]
        if market=="KR":
            assert (o["final"],o["fake_requests"])==(c["final"],c["fake_requests"])
            assert set(o["profile"])==set(c["profile"])
            for k in o["profile"]:
                assert (o["profile"][k]["sql_count"],o["profile"][k]["select_count"])==(c["profile"][k]["sql_count"],c["profile"][k]["select_count"])
            kr_parity.append(key)
        else:
            if kind=="same_after_old_ttl":
                assert (o["final"],c["final"],o["fake_requests"],c["fake_requests"])==("FINAL_BALANCE_NO_TRANSPORT_RECORDED","FINAL_BALANCE_NO_TRANSPORT_RECORDED",0,0)
                assert o["no_ttl_extension"] is True and c["no_ttl_extension"] is True
            elif kind in ("initial","same","peer_changed","recovered_latest"):
                assert (o["final"],c["final"],o["fake_requests"],c["fake_requests"])==("FAKE_ACK_OBSERVED","FAKE_ACK_OBSERVED",1,1)
                healthy[kind]={b:{"original":o["profile"][b],"candidate":c["profile"][b]} for b in o["profile"]}
            else:
                assert o["fake_requests"]==1 and c["fake_requests"]==0
                assert c["final"] in ("RESERVE_DENIED","ARM_DENIED","FINAL_BALANCE_NO_TRANSPORT_RECORDED")
                safety.append(dict(kind=kind,phase=phase,original=o["final"],candidate=c["final"]))
        if kind=="missing_sibling":
            assert o["sibling_final"]==c["sibling_final"]=="FAKE_ACK_OBSERVED"
            assert o["sibling_fake_requests"]==c["sibling_fake_requests"]==1
            assert o["old_target_debt_retained"] is True and c["old_target_debt_retained"] is True
        if kind=="active":
            assert all(x["actual_active_lease"] and x["source_completed_after_boundary"] for x in (o,c))
        if kind=="recovered_latest":
            assert all(x["latest_only_not_intermediate_history_proof"] and x["no_intermediate_send"] for x in (o,c))
        if kind.startswith("tamper_"):
            assert all(x["exact_fixture_rows_restored"] and x["consumed_permit_not_reused"] for x in (o,c))
    assert len(safety)==19 and len(kr_parity)==16 and len(healthy)==4
    return dict(load=rows[0]["load"],cases=40,actual_rows=80,us_new_source_loss_denied=len(safety),kr_exact_sql_and_result_parity=len(kr_parity),
        healthy_same_latest_policy_retained=healthy,us_safety=safety,
        latest_only_not_intermediate_history_proof=True,no_real_orders=True,no_product_authority=True,
        descriptive_profile_only_not_full_tick=True,raw_rows=rows)
if __name__=="__main__":
    print("COMMON_NATIVE_SOURCE_LOSS_PAIRED_SUMMARY "+json.dumps(summarize(sys.argv[1]),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)
