"""Measure unchanged unmarked native fixture lifecycle for source-bound cost."""
from cc_v4_s11_original_buy_exit_contract import reset,KRBuyProtectionBridge,PreparedLifecycle,sa
from time import perf_counter
import os,json
def one(kind,n):
    reset()
    t=KRBuyProtectionBridge("test_actual_filled_candidate_protection_reopen_and_single_sell") if kind=="KR" else PreparedLifecycle("test_full_lifecycle_5")
    t.setUp();sql=0
    def count(*a,**k):
        nonlocal sql
        sql+=1
    engine=t.engine
    sa.event.listen(engine,"after_cursor_execute",count)
    try:
        t0=perf_counter()
        if kind=="KR":t.test_actual_filled_candidate_protection_reopen_and_single_sell()
        else:t.exercise(n)
        elapsed=(perf_counter()-t0)*1000
        assert elapsed>0 and sql>0
        return dict(market=kind,load=n if kind=="US" else 2,ms=elapsed,successful_sql=sql,
            exact_original_fixture=True,marked_policy=False,duplicate0=True)
    finally:
        sa.event.remove(engine,"after_cursor_execute",count);t.tearDown()
if __name__=="__main__":
    print("S11_ORIGINAL_POLICY_UNMARKED_COST="+json.dumps(dict(arm=os.environ["S11_CONTRACT_ARM"],
       sample=int(os.environ["S11_CONTRACT_SAMPLE"]),rows=[one("KR",2),one("US",int(os.environ["S11_CONTRACT_LOAD"]))]),sort_keys=True))
