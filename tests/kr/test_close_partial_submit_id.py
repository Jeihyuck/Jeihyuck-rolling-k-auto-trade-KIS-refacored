from types import SimpleNamespace

import pytest
from trader.pb1_runner import submit_kr_close_policy_orders


@pytest.mark.parametrize("proof,expected,marker", [
    ({"rt_cd":"0","output":{"ODNO":"0000000042"}}, "ACCEPTED", "local-authoritative"),
    ({"rt_cd":"0","output":{}}, "UNRESOLVED_ACK", None),
    ({"rt_cd":"1","output":{"ODNO":"0000000042"}}, "REJECTED", None),
])
def test_close_submit_only_hands_off_persisted_acknowledged_id(proof, expected, marker):
    events=[]
    def record(name):
        def event(*args, **kwargs):
            events.append(name)
        return event

    repo=SimpleNamespace(has_open_order_for_code=lambda *a:False,
        create_intent_idempotent=lambda **kw:("local-authoritative",True),
        mark_submitted=record("submitted"), mark_unresolved_ack=record("unresolved"),
        mark_error=record("error"))
    kis=SimpleNamespace(sell_stock_market=lambda *a:{**proof,
        "_close_accepted_order_id":"broker-supplied-do-not-trust"})
    result,=submit_kr_close_policy_orders(policy_orders=[{"qty":80,"code":"005930",
        "position_cycle_id":"fixture-cycle","portfolio_epoch_id":"fixture-portfolio"}],
        kis_client=kis,orders_repo=repo,env="practice",dry_run=False)
    assert result["result"]==expected
    assert result.get("_close_accepted_order_id")==marker
    assert events==[{"ACCEPTED":"submitted","UNRESOLVED_ACK":"unresolved","REJECTED":"error"}[expected]]
