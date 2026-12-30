"""P0 legacy-nine ACTIVE V2 SELL evidence/authorization, offline and no POST."""
from __future__ import annotations

from copy import deepcopy

import pytest

from trader.us.entry_exit_contract import (
    US_ENTRY_EXIT_CONTRACT_VERSION, build_us_entry_exit_contract,
)
from trader.us.execution.us_legacy_nine_active_sell import (
    _evidence_from_db, prove_and_bind_legacy_nine_sell,
    recheck_legacy_nine_sell_before_http,
)

RAW_ACCOUNT="practice:fixture:01"
EPOCH="original-epoch"
PORTFOLIO="newer-active-portfolio"
OLD_CYCLE="e99168d3d539b95886a3ae4b"
SYMBOL="ABBV"
ORIGINAL_BUY_NO="0000038447"
OLD_SELL_NO="0000037437"


def _native_order(*, no, symbol, day, side, qty, filled=None, remaining=0):
    return {
        "odno":no,"pdno":symbol,"ord_dt":day.replace("-",""),
        "sll_buy_dvsn_cd":"02" if side=="BUY" else "01",
        "ord_qty":str(qty),
        "ft_ccld_qty":str(qty if filled is None else filled),
        "nccs_qty":str(remaining),
    }


class FakeResult:
    def __init__(self, rows):
        self._rows=rows
    def mappings(self):
        return self
    def all(self):
        return self._rows


class FakeConnection:
    def __init__(self, contract):
        sha=contract["sha256"]
        self.position={
            "symbol":SYMBOL,"qty":4,"exchange":"NYSE",
            "as_of":"2026-11-10",
            "account_id":None,"portfolio_epoch_id":None,
            "position_cycle_id":None,"trading_epoch_id":EPOCH,
            "meta":{"entry_exit_contract_sha256":sha,
                    "entry_exit_contract":contract},
        }
        self.history={
            "trade_date":"2026-11-04",
            "lifecycle":{
                "lifecycle_id":OLD_CYCLE, "opened_trade_date":"2026-10-27",
                "is_open":True, "env":"practice", "strategy_owner":"US_STANDARD",
                "account_id":RAW_ACCOUNT, "trading_epoch_id":EPOCH,
            },
        }
        self.buy={
            "trade_date":"2026-10-27","order_no":ORIGINAL_BUY_NO,
            "qty_requested":5,"qty_filled":5,"status":"FILLED",
            "meta":{"strategy_owner":"US_STANDARD",
                    "position_lifecycle_id":"ENTRY:US_STANDARD:ABBV",
                    "entry_exit_contract_sha256":sha},
        }
        self.fills=[
            {
                "side":"BUY","trade_date":"2026-10-27",
                "order_no":ORIGINAL_BUY_NO,"qty":5,
                "meta":{"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                        "strategy_owner":"US_STANDARD",
                        "position_lifecycle_id":"ENTRY:US_STANDARD:ABBV",
                        "entry_exit_contract_sha256":sha},
            },
            {
                "side":"SELL","trade_date":"2026-10-30",
                "order_no":OLD_SELL_NO,"qty":1,
                "meta":{"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL",
                        "strategy_owner":"US_STANDARD",
                        "position_lifecycle_id":OLD_CYCLE},
            },
        ]
        self.sell_orders=[{
            "trade_date":"2026-10-30","order_no":OLD_SELL_NO,
            "qty_requested":1,"qty_filled":1,"status":"FILLED",
            "meta":{"position_lifecycle_id":OLD_CYCLE},
        }]
        self.pending=[]
        self.stages=[{
            "trade_date":"2026-10-30","stage":"tp1","stage_status":"DONE",
            "position_lifecycle_id":OLD_CYCLE,
        }]
    def execute(self, query, params):
        q=str(query)
        if "FROM portfolio_epochs" in q:
            return FakeResult([(PORTFOLIO,)])
        if "FROM us_positions" in q:
            return FakeResult(
                [self.position]
                if self.position["trading_epoch_id"] == params["epoch"] else []
            )
        if "FROM us_position_risk_state" in q:
            return FakeResult(
                [self.history]
                if self.history["lifecycle"]["trading_epoch_id"] == params["epoch"]
                else []
            )
        if "FROM us_fills" in q:
            return FakeResult([
                row for row in self.fills
                if row.get("trading_epoch_id", EPOCH) == params["epoch"]
            ])
        if "FROM us_profit_capture_lifecycle" in q:
            return FakeResult(self.stages)
        if "FROM us_orders" in q:
            if "side='BUY'" in q:
                return FakeResult(
                    [self.buy]
                    if self.buy.get("trading_epoch_id", EPOCH) == params["epoch"]
                    else []
                )
            if "status NOT IN" in q:
                return FakeResult([
                    row for row in self.pending
                    if row.get("trading_epoch_id", EPOCH) == params["epoch"]
                    and row["trade_date"] >= params["buy_day"]
                ])
            if "side='SELL'" in q:
                return FakeResult([
                    row for row in self.sell_orders
                    if row.get("trading_epoch_id", EPOCH) == params["epoch"]
                    and row["trade_date"] >= params["buy_day"]
                ])
        raise AssertionError("Unexpected SQL: "+q)


class FakeKis:
    _cano="12345678"
    _acnt_prdt_cd="01"
    def __init__(self):
        self.holding=4
        self.orderable=4
        self.extra_today=[]
        self.order_days_requested=[]
        self.old_rows={
            "2026-10-27":[_native_order(
                no=ORIGINAL_BUY_NO,symbol="ABBV",day="2026-10-27",
                side="BUY",qty=5,
            )],
            "2026-10-30":[_native_order(
                no=OLD_SELL_NO,symbol="ABBV",day="2026-10-30",
                side="SELL",qty=1,
            )],
            "2026-11-11":[],
        }
    def get_us_balance(self, force_refresh=False):
        assert force_refresh is True
        return {"rt_cd":"0","balance_complete":True,
                "balance_authoritative":True,"balance_conflicts":[],
                "failed_exchanges":{},
                "output1":[{
                    "ovrs_pdno":"ABBV","ovrs_cblc_qty":str(self.holding),
                    "ord_psbl_qty":str(self.orderable),
                }]}
    def get_us_today_orders(self, trade_date=None):
        self.order_days_requested.append(trade_date)
        return self.old_rows.get(trade_date)


@pytest.fixture()
def scenario(monkeypatch):
    monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setenv("WSL_RUN_MARKET","US")
    monkeypatch.setenv("US_LEGACY_NINE_AUTO_SELL_ACTIVE","1")
    monkeypatch.setenv("US_SWING_EXIT_MODE","LEGACY_V2")
    from trader import account_state
    monkeypatch.setattr(account_state,"get_account_key",lambda **kwargs: RAW_ACCOUNT)
    contract=build_us_entry_exit_contract({
        "symbol":"ABBV","strategy_owner":"US_STANDARD",
        "book":"SWING_BOOK","horizon":"SWING_CARRY",
        "entry_reason":"TEST_ORIGINAL_BUY",
    })
    assert contract["version"]==US_ENTRY_EXIT_CONTRACT_VERSION
    db=FakeConnection(contract)
    client=FakeKis()
    intent={
        "symbol":"ABBV","side":"SELL","qty":1,
        "exchange":"NYSE","strategy_owner":"US_STANDARD",
        "trade_date":"2026-11-11","reason":"TAKE_PROFIT_TP2",
        "meta":{
            "source_entry_contract_sha256":contract["sha256"],
            "source_entry_contract_version":US_ENTRY_EXIT_CONTRACT_VERSION,
            "profit_capture_stage":"tp2",
        },
    }
    return db,client,intent


def _authorize(scenario):
    db,client,intent=scenario
    return prove_and_bind_legacy_nine_sell(
        intent,conn=db,kis_client=client,
        trade_date="2026-11-11",env="practice",
        raw_account=RAW_ACCOUNT,active_epoch=EPOCH,
    )


def test_active_v2_sell_true_only_after_current_epoch_db_and_fresh_kis(scenario):
    db,client,intent=scenario
    ok,reason,proof=_authorize(scenario)
    assert ok is True,reason
    assert reason=="LEGACY_FORWARD_ONLY_SELL_VERIFIED"
    assert intent["automated_sell_authorized"] is True
    assert intent["meta"]["automated_sell_authorized"] is True
    assert intent["position_cycle_id"]==proof["prospective_cycle"]
    assert intent["position_lifecycle_id"]!=OLD_CYCLE
    assert intent["meta"]["source_original_runtime_lifecycle_id"]==OLD_CYCLE
    assert intent["meta"]["source_original_buy_order_no"]==ORIGINAL_BUY_NO
    assert intent["meta"]["forward_management_not_original_buy"] is True
    assert db.position["position_cycle_id"] is None  # historic DB untouched
    assert db.buy["meta"]["position_lifecycle_id"]=="ENTRY:US_STANDARD:ABBV"
    assert proof["portfolio"]==PORTFOLIO
    assert client.order_days_requested==["2026-11-11"]
    assert recheck_legacy_nine_sell_before_http(
        intent,kis_client=client,proof=proof,qty=1,
    )[0] is True
    assert client.order_days_requested==["2026-11-11", "2026-11-11"]


@pytest.mark.parametrize("mutation,reason_prefix",[
    (lambda db,cl,it: setattr(cl,"holding",3),"BROKER_HOLDING_OR_ORDERABLE_UNVERIFIED"),
    (lambda db,cl,it: setattr(cl,"orderable",0),"KIS_LEGACY_INSUFFICIENT"),
    (lambda db,cl,it: db.position.update(qty=8),"ORIGINAL_FILL_NET"),
    (lambda db,cl,it: db.position["meta"].update(
        entry_exit_contract_sha256="forged"),"FROZEN_ORIGINAL_V2"),
    (lambda db,cl,it: db.history["lifecycle"].update(
        account_id="another-account"),"HISTORICAL_RUNTIME"),
    (lambda db,cl,it: db.fills[1]["meta"].update(
        fill_evidence_type="SYNTHETIC"),"NON_NATIVE"),
    (lambda db,cl,it: db.fills[1]["meta"].update(
        position_lifecycle_id="foreign-cycle"),"SELL_OTHER"),
    (lambda db,cl,it: db.stages[0].update(
        position_lifecycle_id="old-different-position"),"ORIGINAL_TP_STAGE"),
    (lambda db,cl,it: it["meta"].update(
        profit_capture_stage="tp1"),"TP_STAGE_ALREADY"),
    (lambda db,cl,it: it.update(
        qty=1.5),"LEGACY_STRATEGY_SELL"),
    (lambda db,cl,it: db.buy.update(account_id="foreign-account"),
        "ORIGINAL_BUY_ACTIVE_ACCOUNT"),
    (lambda db,cl,it: db.fills[0].update(account_id="foreign-account"),
        "ORIGINAL_FILL_ACTIVE_ACCOUNT"),
    (lambda db,cl,it: db.position["meta"].update(
        broker_account_hash="foreign-hash"),"LEGACY_POSITION_ACCOUNT"),
])
def test_no_automatic_authorization_without_exact_originals(
    scenario,mutation,reason_prefix,
):
    db,client,intent=scenario
    mutation(db,client,intent)
    ok,reason,proof=_authorize(scenario)
    assert not ok
    assert reason.startswith(reason_prefix),reason
    assert proof is None
    assert intent.get("automated_sell_authorized") is not True


def test_open_historical_tmo_like_sell_stops_auto_authority(scenario):
    db,client,intent=scenario
    db.pending=[{
        "trade_date":"2026-10-30","order_no":"0000048888",
        "qty_requested":1,"qty_filled":0,"status":"OPEN",
    }]
    client.old_rows["2026-10-30"].append(_native_order(
        no="0000048888",symbol="ABBV",day="2026-10-30",
        side="SELL",qty=1,filled=0,remaining=1,
    ))
    ok,reason,_=_authorize(scenario)
    assert not ok
    assert reason=="ACTIVE_EPOCH_HISTORICAL_SELL_UNRESOLVED"


def test_historical_kis_cancel_does_not_override_unresolved_current_epoch_db(scenario):
    db,client,intent=scenario
    db.pending=[{
        "trade_date":"2026-10-30","order_no":"0000048888",
        "qty_requested":1,"qty_filled":0,"status":"OPEN",
    }]
    # Even if a previous KIS snapshot claims cancellation, the current-epoch
    # unresolved DB row must first be reconciled at AM/CLOSE.
    row=_native_order(
        no="0000048888",symbol="ABBV",day="2026-10-30",
        side="SELL",qty=1,filled=0,remaining=0,
    )
    row["status"]="CANCELLED"
    client.old_rows["2026-10-30"].append(row)
    ok,reason,_=_authorize(scenario)
    assert not ok
    assert reason=="ACTIVE_EPOCH_HISTORICAL_SELL_UNRESOLVED"
    assert db.pending[0]["status"]=="OPEN"


def test_current_competing_order_blocks_even_if_originals_pass(scenario):
    db,client,intent=scenario
    client.old_rows["2026-11-11"].append(_native_order(
        no="0000048888",symbol="ABBV",day="2026-11-11",
        side="SELL",qty=1,filled=0,remaining=1,
    ))
    ok,reason,_=_authorize(scenario)
    assert not ok
    assert reason=="KIS_COMPETING_ORDER_OR_CANCEL_UNVERIFIED"


def test_pre_http_recheck_fences_new_competing_sell_and_balance_change(scenario):
    db,client,intent=scenario
    ok,reason,proof=_authorize(scenario)
    assert ok,reason
    client.old_rows["2026-11-11"].append(_native_order(
        no="0000048888",symbol="ABBV",day="2026-11-11",
        side="SELL",qty=1,filled=0,remaining=1,
    ))
    ok2,reason2=recheck_legacy_nine_sell_before_http(
        intent,kis_client=client,proof=proof,qty=1,
    )
    assert not ok2 and reason2=="KIS_COMPETING_ORDER_OR_CANCEL_UNVERIFIED"
    client.old_rows["2026-11-11"].clear()
    client.holding=3
    assert not recheck_legacy_nine_sell_before_http(
        intent,kis_client=client,proof=proof,qty=1,
    )[0]


def test_disabled_real_other_owner_or_symbol_never_authorizes(scenario,monkeypatch):
    db,client,intent=scenario
    for env,epoch in [("real",EPOCH),("practice","")]:
        out=prove_and_bind_legacy_nine_sell(
            intent,conn=db,kis_client=client,trade_date="2026-11-11",
            raw_account=RAW_ACCOUNT,env=env,active_epoch=epoch,
        )
        assert out[0] is False
    intent["symbol"]="TQQQ"
    assert not _authorize(scenario)[0]
    intent["symbol"]="ABBV"
    intent["strategy_owner"]="TQQQ_INFINITE"
    assert not _authorize(scenario)[0]
    intent["strategy_owner"]="US_STANDARD"
    monkeypatch.setenv("US_LEGACY_NINE_AUTO_SELL_ACTIVE","0")
    assert not _authorize(scenario)[0]


def test_original_buy_fields_are_never_backdated_for_new_management(scenario):
    db,client,intent=scenario
    _evidence,reason=_evidence_from_db(
        db,symbol="ABBV",trade_date="2026-11-11",
        active_epoch=EPOCH,raw_account=RAW_ACCOUNT,intent=intent,
    )
    assert reason=="DB_LEGACY_EVIDENCE_VERIFIED"
    ok,_,proof=_authorize(scenario)
    assert ok
    assert proof["source_cycle"]==OLD_CYCLE
    assert proof["prospective_cycle"]!=OLD_CYCLE
    assert db.position["portfolio_epoch_id"] is None
    assert db.buy["meta"]["position_lifecycle_id"]=="ENTRY:US_STANDARD:ABBV"



def test_pre_nov05_runtime_lifecycle_restored_for_inmemory_v2_exit_and_tp_only(
    scenario,monkeypatch,
):
    from contextlib import contextmanager
    from trader.us.execution.us_legacy_nine_active_sell import (
        enrich_legacy_nine_v2_decision_position,
    )
    from trader.us.db import repos
    db, client, intent = scenario
    class Engine:
        @contextmanager
        def connect(self):
            yield db
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda:Engine())
    monkeypatch.setattr(repos,"_active_us_epoch",lambda *a,**kw:EPOCH)
    position={
        "symbol":"ABBV","qty":4,"exchange":"NYSE",
        "strategy_owner":"US_STANDARD",
        "meta":{},
    }
    enriched=enrich_legacy_nine_v2_decision_position(
        position,trade_date="2026-11-11",
    )
    assert enriched["position_lifecycle_id"]==OLD_CYCLE
    assert enriched["meta"]["position_lifecycle_id"]==OLD_CYCLE
    assert enriched["meta"]["tp1_done"] is True
    assert enriched["meta"]["entry_exit_contract_sha256"]==db.position[
        "meta"
    ]["entry_exit_contract_sha256"]
    assert enriched["legacy_nine_decision_only_provisional"] is True
    # Actual DB original proof bridge feeds the same producer called by
    # trade_tick_runner, with no fake portfolio/cycle and no order authority.
    from trader.us.runner.protection_coverage import ProtectionCoverageEvidence
    assert enriched["_legacy_nine_db_original_provenance"]["verified_holding_qty"] == 4
    enriched.update(resolved_entry_price=100, resolved_current_price=101,
                    exit_quote_evidence={"price":101,"source":"KIS_LIVE",
                                         "quality":"FRESH","asof_epoch":1000})
    coverage=ProtectionCoverageEvidence([enriched],authoritative=True,
        observed_mono=10,env="practice",full_roster=True)
    coverage.evaluated(enriched,outcome="HOLD",completed_mono=11,now_epoch=1001)
    payload=coverage.result()
    assert payload["roster_unknown_count"]==0
    assert len(payload["roster"])==1
    assert payload["evaluations"][0]["status"]=="VALID_EVALUATION"
    assert not enriched.get("portfolio_epoch_id")
    assert not enriched.get("position_cycle_id")
    assert enriched.get("automated_sell_authorized") is not True
    assert enriched["meta"].get("automated_sell_authorized") is not True
    assert position["meta"]=={}
    assert db.position["position_cycle_id"] is None


def test_inmemory_provisional_lifecycle_never_adopts_mismatched_cycle(
    scenario,monkeypatch,
):
    from contextlib import contextmanager
    from trader.us.execution.us_legacy_nine_active_sell import (
        enrich_legacy_nine_v2_decision_position,
    )
    from trader.us.db import repos
    db,_,_=scenario
    class Engine:
        @contextmanager
        def connect(self):
            yield db
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda:Engine())
    monkeypatch.setattr(repos,"_active_us_epoch",lambda *a,**kw:EPOCH)
    pos={"symbol":"ABBV","qty":4,"strategy_owner":"US_STANDARD",
         "meta":{"position_lifecycle_id":"foreign-cycle"}}
    assert enrich_legacy_nine_v2_decision_position(
        pos,trade_date="2026-11-11",
    ) is pos
    assert not pos.get("automated_sell_authorized")


def test_legacy_through_canonical_router_and_original_tp_policy_static_contract():
    from pathlib import Path
    router=Path("trader/us/execution/order_router.py").read_text()
    exit_engine=Path("trader/us/pb1/us_exit_engine.py").read_text()
    market=Path("trader/us/market_state_overlay.py").read_text()
    assert router.index("prove_and_bind_legacy_nine_sell") < router.index(
        "bind_original_us_order_scope("
    )
    assert "recheck_legacy_nine_sell_before_http(" in router
    assert "_legacy_nine_auto_sell_proof" in router
    assert "enrich_legacy_nine_v2_decision_position(" in exit_engine
    assert "enrich_legacy_nine_v2_decision_position(" in market


def test_legacy_v2_tp2_native_actual_fill_completes_original_not_new_cycle(
    scenario, monkeypatch,
):
    """Broker-proven TP2 fill must update the ORIGINAL V2 TP stage ledger.

    This path tests the exact state router->order->native KIS fill->reconcile
    uses when the SELL execution cycle differs from the archived BUY cycle.
    """
    from trader.us.db import repos
    from trader.us.profit_capture import (
        sync_profit_capture_stage_from_order,
        tp_stage_lifecycle_from_order_proof,
    )

    db, client, intent = scenario
    ok, reason, proof = _authorize(scenario)
    assert ok, reason
    key=f"US_PC_2026-11-11_ABBV_{OLD_CYCLE}_TAKE_PROFIT_TP2"
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos.reset_memory_stores()
    repos.mark_us_profit_capture_stage(
        "2026-11-11","ABBV","tp2",position_lifecycle_id=OLD_CYCLE,
        order_key=key,qty=1,status="PENDING",
    )
    assert tp_stage_lifecycle_from_order_proof(
        proof["prospective_cycle"], intent["meta"], client_order_key=key,
    ) == OLD_CYCLE
    sync_profit_capture_stage_from_order(
        trade_date="2026-11-11",symbol="ABBV",
        position_lifecycle_id=proof["prospective_cycle"],
        order_meta=intent["meta"],client_order_key=key,
        profit_capture_stage="tp2",order_status="FILLED",
        evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
        filled_qty=1,requested_qty=1,
        broker_order_no="0000099999",
    )
    old = repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": OLD_CYCLE},
    ).get("ABBV") or {}
    new = repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": proof["prospective_cycle"]},
    ).get("ABBV") or {}
    assert old["tp2_done"] is True
    assert old["tp2_pending"] is False
    assert int((old.get("meta") or {})["tp2_filled_qty"]) == 1
    assert new.get("tp2_done") is not True
    assert db.buy["meta"]["position_lifecycle_id"] == "ENTRY:US_STANDARD:ABBV"


def test_legacy_prospective_cycle_never_allowed_to_steal_other_tp_stage(
    scenario, monkeypatch,
):
    from trader.us.db import repos
    from trader.us.profit_capture import (
        sync_profit_capture_stage_from_order,
        tp_stage_lifecycle_from_order_proof,
    )
    db,client,intent=scenario
    ok, reason, proof=_authorize(scenario)
    assert ok,reason
    key=f"US_PC_2026-11-11_ABBV_{OLD_CYCLE}_TAKE_PROFIT_TP2"
    for change in (
        {"source_original_runtime_lifecycle_id":"unrelated-cycle"},
        {"position_cycle_id":"unrelated-cycle"},
        {"broker_account_hash":""},
        {"source_entry_contract_sha256":"other"},
        {"source_entry_contract_version":"us_entry_exit_contract_v3"},
        {"automated_sell_authorized":False},
        {"strategy_owner":"TQQQ_INFINITE"},
        {"symbol":"KO"},
    ):
        altered={**intent["meta"],**change}
        with pytest.raises(ValueError,match="US_LEGACY_TP_STAGE_SOURCE_ID_UNVERIFIED"):
            tp_stage_lifecycle_from_order_proof(
                proof["prospective_cycle"],altered,client_order_key=key,
            )
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda: None)
    repos.reset_memory_stores()
    tampered={**intent["meta"],"source_original_runtime_lifecycle_id":"unrelated-cycle"}
    with pytest.raises(ValueError,match="US_LEGACY_TP_STAGE_SOURCE_ID_UNVERIFIED"):
        sync_profit_capture_stage_from_order(
            trade_date="2026-11-11", symbol="ABBV",
            position_lifecycle_id=proof["prospective_cycle"],order_meta=tampered,
            client_order_key=key,profit_capture_stage="tp2",
            order_status="FILLED",evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
            filled_qty=1,requested_qty=1,
        )
    assert not (repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": OLD_CYCLE},
    ).get("ABBV") or {}).get("tp2_done")
    assert not (repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": proof["prospective_cycle"]},
    ).get("ABBV") or {}).get("tp2_done")


def test_legacy_v2_tp_stage_replay_with_same_order_key_is_idempotent(
    scenario, monkeypatch,
):
    from trader.us.db import repos
    from trader.us.profit_capture import sync_profit_capture_stage_from_order
    db,client,intent=scenario
    ok,reason,proof=_authorize(scenario)
    assert ok,reason
    key=f"US_PC_2026-11-11_ABBV_{OLD_CYCLE}_TAKE_PROFIT_TP2"
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda: None)
    repos.reset_memory_stores()
    repos.mark_us_profit_capture_stage(
        "2026-11-11","ABBV","tp2",position_lifecycle_id=OLD_CYCLE,
        order_key=key,qty=1,status="PENDING",
    )
    event=dict(
        trade_date="2026-11-11",symbol="ABBV",
        position_lifecycle_id=proof["prospective_cycle"],
        order_meta=intent["meta"],client_order_key=key,
        profit_capture_stage="tp2",order_status="FILLED",
        evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
        filled_qty=1,requested_qty=1,
    )
    sync_profit_capture_stage_from_order(**event)
    sync_profit_capture_stage_from_order(**event)
    state=repos.load_us_profit_capture_state(
        "2026-11-11",["ABBV"],{"ABBV":OLD_CYCLE},
    )["ABBV"]
    assert state["tp2_done"] is True
    assert int(state["meta"]["tp2_filled_qty"])==1


def test_legacy_bridge_reconcile_boundaries_static_contract():
    from pathlib import Path
    repo=Path("trader/us/db/repos.py").read_text()
    router=Path("trader/us/execution/order_router.py").read_text()
    profit=Path("trader/us/profit_capture.py").read_text()
    market=Path("trader/us/market_state_overlay.py").read_text()
    assert "order_meta=order_meta" in repo
    assert "order_meta=merged" in repo
    assert "tp_stage_lifecycle_from_order_proof" in router
    assert "tp_stage_lifecycle_from_order_proof" in profit
    assert '"source_entry_contract_version": entry_contract.get("version")' in market


def test_legacy_zero_fill_open_original_sell_is_not_an_invented_fill(scenario):
    db,client,intent=scenario
    db.sell_orders.append({
        "trade_date":"2026-10-30","order_no":"0000050555",
        "qty_requested":1,"qty_filled":0,"status":"OPEN",
        "meta":{"position_lifecycle_id":OLD_CYCLE},
    })
    db.pending.append({
        "trade_date":"2026-10-30","order_no":"0000050555",
        "qty_requested":1,"qty_filled":0,"status":"OPEN",
    })
    client.old_rows["2026-10-30"].append(_native_order(
        no="0000050555",symbol="ABBV",day="2026-10-30",
        side="SELL",qty=1,filled=0,remaining=1,
    ))
    # This is the historic TMO-like case: no actual fill should ever be
    # synthesized merely to make SELL orders and fills match 1:1.
    evidence, reason = _evidence_from_db(
        db, symbol="ABBV",trade_date="2026-11-11",
        active_epoch=EPOCH,raw_account=RAW_ACCOUNT,intent=intent,
    )
    assert reason=="DB_LEGACY_EVIDENCE_VERIFIED"
    assert evidence["zero_fill_sell_proofs"] == [
        ("2026-10-30","0000050555",1,0),
    ]
    assert evidence["holding"]==4
    assert len(evidence["prior_sell_proofs"])==1
    ok,reason,_=_authorize(scenario)
    assert not ok
    assert reason=="ACTIVE_EPOCH_ZERO_FILL_SELL_UNRESOLVED"


def test_legacy_zero_fill_unknown_or_recorded_partial_fill_is_fenced(scenario):
    db,client,intent=scenario
    db.sell_orders.append({
        "trade_date":"2026-10-30","order_no":"0000050555",
        "qty_requested":1,"qty_filled":1,"status":"OPEN",
        "meta":{"position_lifecycle_id":OLD_CYCLE},
    })
    evidence, reason = _evidence_from_db(
        db,symbol="ABBV",trade_date="2026-11-11",
        active_epoch=EPOCH,raw_account=RAW_ACCOUNT,intent=intent,
    )
    assert evidence is None
    assert reason=="ORIGINAL_SELL_NO_FILL_UNVERIFIED"


@pytest.mark.parametrize(
    "symbol",
    ("ABBV", "DHR", "HCA", "KO", "KR", "MCK", "PFE", "PG", "TMO"),
)
@pytest.mark.parametrize("reason", ("TAKE_PROFIT_TP2", "HARD_STOP"))
def test_all_nine_v2_exit_signals_are_broker_fenced_offline(
    scenario, symbol, reason,
):
    """Each original V2 owner path reaches a guarded SELL with native fixtures.

    This is an offline regression only. It validates current-epoch DB lineage
    and a fake current KIS account, not actual practice fills or WSL deployment.
    """
    db, client, intent = scenario
    contract = build_us_entry_exit_contract({
        "symbol": symbol,
        "strategy_owner": "US_STANDARD",
        "book": "SWING_BOOK",
        "horizon": "SWING_CARRY",
        "entry_reason": "TEST_ORIGINAL_BUY",
    })
    digest = contract["sha256"]
    db.position["symbol"] = symbol
    db.position["meta"] = {
        "entry_exit_contract_sha256": digest,
        "entry_exit_contract": contract,
    }
    db.buy["meta"]["position_lifecycle_id"] = f"ENTRY:US_STANDARD:{symbol}"
    db.buy["meta"]["entry_exit_contract_sha256"] = digest
    db.fills[0]["meta"]["position_lifecycle_id"] = f"ENTRY:US_STANDARD:{symbol}"
    db.fills[0]["meta"]["entry_exit_contract_sha256"] = digest
    for rows in client.old_rows.values():
        for original_order in rows:
            original_order["pdno"] = symbol
    def balance(*, force_refresh=False):
        assert force_refresh is True
        return {
            "rt_cd": "0", "balance_complete": True,
            "balance_authoritative": True, "balance_conflicts": [],
            "failed_exchanges": {},
            "output1": [{
                "ovrs_pdno": symbol,
                "ovrs_cblc_qty": str(client.holding),
                "ord_psbl_qty": str(client.orderable),
            }],
        }
    client.get_us_balance = balance
    intent["symbol"] = symbol
    intent["reason"] = reason
    intent["meta"]["source_entry_contract_sha256"] = digest
    if reason == "HARD_STOP":
        intent["meta"].pop("profit_capture_stage", None)
    ok, why, proof = _authorize(scenario)
    assert ok, (symbol, reason, why)
    assert intent["automated_sell_authorized"] is True
    assert intent["meta"]["source_original_entry_exit_contract_sha256"] == digest
    assert intent["meta"]["source_original_runtime_lifecycle_id"] == OLD_CYCLE
    assert intent["position_cycle_id"] != OLD_CYCLE
    assert db.position["position_cycle_id"] is None
    assert db.buy["meta"]["position_lifecycle_id"] == f"ENTRY:US_STANDARD:{symbol}"
    assert recheck_legacy_nine_sell_before_http(
        intent, kis_client=client, proof=proof, qty=1
    )[0] is True

    # No stale pre-HTTP authorization survives a changed broker holding.
    client.holding -= 1
    recheck_ok, _ = recheck_legacy_nine_sell_before_http(
        intent, kis_client=client, proof=proof, qty=1,
    )
    assert recheck_ok is False


def test_forward_tp_ack_uses_original_buy_cycle_and_is_not_a_fill(scenario, monkeypatch):
    """Real runner ACK adapter: prospective SELL claim must not steal TP2."""
    from trader.us.db import repos
    from trader.us.runner.trade_tick_runner import persist_profit_capture_ack_from_route
    db, client, intent = scenario
    ok, reason, proof = _authorize(scenario)
    assert ok, reason
    key = f"US_PC_2026-11-11_ABBV_{OLD_CYCLE}_TAKE_PROFIT_TP2"
    intent["client_order_key"] = key
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos.reset_memory_stores()
    assert persist_profit_capture_ack_from_route(
        intent, {"status": "ACK", "order_no": "0000099999"}, "2026-11-11",
    ) is True
    original = repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": OLD_CYCLE},
    )["ABBV"]
    prospective = repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": proof["prospective_cycle"]},
    )["ABBV"]
    assert original["tp2_pending"] is True
    assert original["tp2_done"] is False
    assert int(original["meta"].get("tp2_filled_qty") or 0) == 0
    assert prospective["tp2_pending"] is False
    assert prospective["tp2_done"] is False


def test_forward_tp_ack_rejects_tampered_original_lineage(scenario, monkeypatch):
    from trader.us.db import repos
    from trader.us.runner.trade_tick_runner import persist_profit_capture_ack_from_route
    db, client, intent = scenario
    ok, reason, proof = _authorize(scenario)
    assert ok, reason
    intent["client_order_key"] = f"US_PC_2026-11-11_ABBV_{OLD_CYCLE}_TAKE_PROFIT_TP2"
    intent["meta"]["source_original_runtime_lifecycle_id"] = "tampered-cycle"
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos.reset_memory_stores()
    with pytest.raises(ValueError, match="US_LEGACY_TP_STAGE_SOURCE_ID_UNVERIFIED"):
        persist_profit_capture_ack_from_route(
            intent, {"status": "ACK", "order_no": "0000099999"}, "2026-11-11",
        )
    assert repos.load_us_profit_capture_state(
        "2026-11-11", ["ABBV"], {"ABBV": OLD_CYCLE},
    )["ABBV"]["tp2_done"] is False


def test_past_kis_order_day_unavailable_does_not_block_verified_active_epoch_db(scenario):
    db, client, intent = scenario
    client.old_rows["2026-10-27"] = []
    client.old_rows["2026-10-30"] = []
    ok, reason, proof = _authorize(scenario)
    assert ok, reason
    assert proof["source_cycle"] == OLD_CYCLE
    assert client.order_days_requested == ["2026-11-11"]


def test_foreign_epoch_unresolved_order_cannot_fence_current_epoch(scenario):
    db, client, intent = scenario
    db.pending.append({
        "trade_date": "2026-10-30", "order_no": "0000088888",
        "qty_requested": 1, "qty_filled": 0, "status": "OPEN",
        "trading_epoch_id": "retired-practice-epoch",
    })
    ok, reason, proof = _authorize(scenario)
    assert ok, reason
    assert proof is not None
    assert client.order_days_requested == ["2026-11-11"]


def test_foreign_epoch_original_buy_cannot_be_rebound_to_active_epoch(scenario):
    db, _, _ = scenario
    db.buy["trading_epoch_id"] = "retired-practice-epoch"
    ok, reason, proof = _authorize(scenario)
    assert not ok and reason == "ORIGINAL_BUY_NOT_UNIQUE"
    assert proof is None


def test_foreign_epoch_position_does_not_supply_active_position(scenario):
    db, _, _ = scenario
    db.position["trading_epoch_id"] = "retired-practice-epoch"
    ok, reason, proof = _authorize(scenario)
    assert not ok and reason == "ONE_LEGACY_POSITION_NOT_PROVEN"
    assert proof is None


def test_active_epoch_db_row_account_hash_is_verified(scenario):
    import hashlib
    db, client, intent = scenario
    h = hashlib.sha256(RAW_ACCOUNT.encode("utf-8")).hexdigest()
    db.buy["account_id"] = h
    db.fills[0]["account_id"] = h
    ok, reason, _ = _authorize(scenario)
    assert ok, reason
    db.fills[0]["account_id"] = "other-account-hash"
    ok, reason, _ = _authorize(scenario)
    assert not ok and reason == "ORIGINAL_FILL_ACTIVE_ACCOUNT_OR_EPOCH_MISMATCH"


def test_same_epoch_pending_order_remains_blocked_without_old_kis_lookup(scenario):
    db, client, intent = scenario
    db.pending.append({
        "trade_date": "2026-10-30", "order_no": "0000088888",
        "qty_requested": 1, "qty_filled": 0, "status": "OPEN",
        "trading_epoch_id": EPOCH,
    })
    ok, reason, _ = _authorize(scenario)
    assert not ok and reason == "ACTIVE_EPOCH_HISTORICAL_SELL_UNRESOLVED"
    assert client.order_days_requested == []


def test_native_terminal_zero_fill_requires_durable_broker_evidence(scenario):
    db, client, intent = scenario
    db.sell_orders.append({
        "trade_date": "2026-10-30", "order_no": "0000050555",
        "qty_requested": 1, "qty_filled": 0, "status": "CANCELLED",
        "meta": {"position_lifecycle_id": OLD_CYCLE,
                 "fill_evidence_type": "KIS_ORDER_STATUS_ACTUAL"},
    })
    ok, reason, _ = _authorize(scenario)
    assert ok, reason
    db.sell_orders[-1]["meta"].pop("fill_evidence_type")
    ok, reason, _ = _authorize(scenario)
    assert not ok and reason == "ACTIVE_EPOCH_ZERO_FILL_SELL_UNRESOLVED"


def test_active_scope_sql_does_not_select_unrelated_epoch_rows():
    from trader.us.execution import us_legacy_nine_active_sell as legacy
    for query in (
        legacy.POSITION_SQL, legacy.ORIGINAL_BUY_SQL, legacy.FILLS_SQL,
        legacy.SELL_ORDERS_SQL, legacy.HISTORICAL_PENDING_SQL,
        legacy.HISTORICAL_SQL, legacy.STAGES_SQL,
    ):
        assert "trading_epoch_id=:epoch" in query
    assert "dry_run IS FALSE" in legacy.HISTORICAL_PENDING_SQL
    assert "trade_date>=:buy_day" in legacy.HISTORICAL_PENDING_SQL



def _db_verified_legacy_stop_position(scenario, monkeypatch):
    from contextlib import contextmanager
    from trader.us.db import repos
    from trader.us.execution.us_legacy_nine_active_sell import (
        enrich_legacy_nine_v2_decision_position,
    )
    db, _client, _intent = scenario

    class Engine:
        @contextmanager
        def connect(self):
            yield db

    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: Engine())
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *a, **kw: EPOCH)
    original = {
        "symbol": SYMBOL, "qty": 4, "exchange": "NYSE",
        "strategy_owner": "US_STANDARD", "entry_price": 100.0,
        "max_price": 100.0, "meta": {},
    }
    enriched = enrich_legacy_nine_v2_decision_position(
        original, trade_date="2026-11-11",
    )
    assert enriched.get("legacy_nine_decision_only_provisional") is True
    assert original.get("account_id") is None
    assert original["meta"] == {}
    return enriched


def test_legacy_stop_durable_scope_matches_independently_proven_router(scenario, monkeypatch):
    from trader.us.execution.us_legacy_nine_active_sell import (
        build_verified_legacy_stop_obligation_position,
    )
    db, client, intent = scenario
    enriched = _db_verified_legacy_stop_position(scenario, monkeypatch)
    scoped = build_verified_legacy_stop_obligation_position(
        enriched, trade_date="2026-11-11",
    )
    assert scoped["_legacy_stop_proof_scoped"] is True
    assert scoped["account_id"] == RAW_ACCOUNT
    assert scoped["trading_epoch_id"] == EPOCH
    assert scoped["portfolio_epoch_id"] == PORTFOLIO
    assert scoped["position_cycle_id"] == scoped["position_lifecycle_id"]
    assert scoped["position_cycle_id"] != OLD_CYCLE
    assert enriched["position_lifecycle_id"] == OLD_CYCLE
    assert enriched.get("portfolio_epoch_id") is None
    assert db.position["portfolio_epoch_id"] is None
    ok, reason, proof = _authorize(scenario)
    assert ok, reason
    assert scoped["position_cycle_id"] == proof["prospective_cycle"]
    assert scoped["portfolio_epoch_id"] == proof["portfolio"]


def test_verified_legacy_hard_stop_is_not_dropped_before_sell_intent(scenario, monkeypatch):
    from datetime import datetime, timezone
    from trader.us.pb1 import us_exit_engine
    monkeypatch.setenv("US_PROTECTIVE_STOP_LEDGER_MODE", "ENFORCE")
    monkeypatch.setenv("KIS_HTTP_BLOCK", "0")
    monkeypatch.setenv("OFFLINE_MODE", "0")
    position = _db_verified_legacy_stop_position(scenario, monkeypatch)
    calls = []
    monkeypatch.setattr(
        "trader.us.protective_stop_obligation.record_confirmed_stop",
        lambda scoped_position, **kw: calls.append((scoped_position, kw)) or True,
    )
    monkeypatch.setattr(
        us_exit_engine, "_make_exit_intent",
        lambda **kw: {"side": "SELL", "symbol": kw["symbol"],
                      "exit_type": kw["exit_type"], "qty": kw["qty"]},
    )
    result = us_exit_engine.evaluate_exit(
        position, 90.0,
        now=datetime(2026, 11, 11, 15, 0, tzinfo=timezone.utc),
        include_trend_time=False,
    )
    assert result and result["side"] == "SELL"
    assert len(calls) == 1
    scoped, evidence = calls[0]
    assert evidence["exit_type"] in {"hard_stop_loss", "hard_stop"}
    assert scoped["account_id"] == RAW_ACCOUNT
    assert scoped["trading_epoch_id"] == EPOCH
    assert scoped["portfolio_epoch_id"] == PORTFOLIO
    assert scoped["position_cycle_id"] == scoped["position_lifecycle_id"]
    assert position["position_lifecycle_id"] == OLD_CYCLE


def test_legacy_stop_scope_rejects_changed_current_epoch_or_contract(scenario, monkeypatch):
    from trader.us.execution.us_legacy_nine_active_sell import (
        build_verified_legacy_stop_obligation_position,
    )
    from trader.us.db import repos
    db, client, intent = scenario
    enriched = _db_verified_legacy_stop_position(scenario, monkeypatch)
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *a, **kw: "new-epoch")
    with pytest.raises(ValueError, match="ACTIVE_ACCOUNT_OR_EPOCH_CHANGED"):
        build_verified_legacy_stop_obligation_position(
            enriched, trade_date="2026-11-11",
        )
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *a, **kw: EPOCH)
    db.position["meta"]["entry_exit_contract_sha256"] = "f" * 64
    with pytest.raises(ValueError, match="DB_ORIGINAL_UNVERIFIED"):
        build_verified_legacy_stop_obligation_position(
            enriched, trade_date="2026-11-11",
        )


def test_verified_legacy_buy_date_proves_min_hold_conservatively(scenario, monkeypatch):
    from datetime import datetime, timezone
    from trader.us.pb1.us_exit_router import _min_hold_elapsed
    pos = _db_verified_legacy_stop_position(scenario, monkeypatch)
    elapsed, held, required = _min_hold_elapsed(
        pos, datetime(2026, 11, 11, 15, 0, tzinfo=timezone.utc),
    )
    assert elapsed is True and held >= required == 390
    # No known intraday time: even a trusted BUY-date cannot bypass same-day.
    pos["_legacy_nine_db_original_provenance"]["source_buy_day"] = "2026-11-11"
    elapsed, held, required = _min_hold_elapsed(
        pos, datetime(2026, 11, 11, 15, 0, tzinfo=timezone.utc),
    )
    assert elapsed is False


def test_missing_legacy_buy_provenance_cannot_bypass_soft_min_hold():
    from datetime import datetime, timezone
    from trader.us.pb1.us_exit_router import _min_hold_elapsed
    position = {"symbol": "PFE", "strategy_owner": "US_STANDARD",
                "legacy_nine_decision_only_provisional": True}
    elapsed, held, required = _min_hold_elapsed(
        position, datetime(2026, 11, 17, 15, 0, tzinfo=timezone.utc),
    )
    assert elapsed is False and held == 0


def test_legacy_scoped_hard_stop_debt_replays_with_exact_active_epoch(scenario, monkeypatch):
    from datetime import datetime, timezone
    from trader.us.pb1 import us_exit_engine
    from trader.us.execution.us_legacy_nine_active_sell import (
        build_verified_legacy_stop_obligation_position,
    )
    from trader.us.protective_stop_obligation import (
        replay_confirmed_protective_intents,
    )
    original = _db_verified_legacy_stop_position(scenario, monkeypatch)
    scoped = build_verified_legacy_stop_obligation_position(
        original, trade_date="2026-11-11",
    )
    source_snapshot = {
        **original, "holding_qty": 4, "orderable_qty": 4,
        "resolved_current_price": 90.0, "current_price": 90.0,
    }
    debt = {
        "symbol": SYMBOL,
        "account_id": RAW_ACCOUNT,
        "trading_epoch_id": EPOCH,
        "portfolio_epoch_id": PORTFOLIO,
        "position_cycle_id": scoped["position_cycle_id"],
        "lifecycle_id": scoped["position_lifecycle_id"],
        "severity": 3, "obligation_state": "PENDING",
        "hard_stop_pct": 0.06, "soft_stop_pct": 0.03,
    }
    built = []
    monkeypatch.setattr(us_exit_engine, "_make_exit_intent",
                        lambda **kw: built.append(kw) or {
                            "side": "SELL", "symbol": kw["symbol"], "qty": kw["qty"]
                        })
    now = datetime(2026, 11, 11, 15, 0, tzinfo=timezone.utc)
    output = replay_confirmed_protective_intents(
        snapshots=[source_snapshot], existing_intents=[],
        pending=[debt], now=now,
    )
    assert len(output) == 1
    assert built[0]["position_lifecycle_id"] == scoped["position_cycle_id"]
    assert built[0]["meta_extra"]["stop_obligation_replay"] is True
    assert source_snapshot.get("portfolio_epoch_id") is None
    # A previous trading epoch's debt never replays on today's position.
    built.clear()
    assert replay_confirmed_protective_intents(
        snapshots=[source_snapshot], existing_intents=[],
        pending=[{**debt, "trading_epoch_id": "retired-epoch"}], now=now,
    ) == []
    assert built == []


@pytest.mark.parametrize("symbol", ["ABBV", "DHR", "KO", "PG", "TMO"])
def test_legacy_original_high_watermark_survives_empty_current_day(scenario, monkeypatch, symbol):
    from contextlib import contextmanager
    from datetime import datetime, timezone
    from trader import account_state
    from trader.us import position_lifecycle_state as lifecycle
    from trader.us.db import repos

    db, client, _ = scenario
    # Recreate the immutable fixture BUY for each incident legacy symbol.
    # No real account identifiers or production contracts are embedded.
    if symbol != SYMBOL:
        contract = build_us_entry_exit_contract({
            "symbol": symbol, "strategy_owner": "US_STANDARD",
            "book": "SWING_BOOK", "horizon": "SWING_CARRY",
            "entry_reason": "TEST_ORIGINAL_BUY",
        })
        db.position["symbol"] = symbol
        db.position["meta"].update(entry_exit_contract=contract,
                                   entry_exit_contract_sha256=contract["sha256"])
        db.buy["meta"].update(position_lifecycle_id=f"ENTRY:US_STANDARD:{symbol}",
                              entry_exit_contract_sha256=contract["sha256"])
        db.fills[0]["meta"].update(position_lifecycle_id=f"ENTRY:US_STANDARD:{symbol}",
                                  entry_exit_contract_sha256=contract["sha256"])
    db.history["lifecycle"].update({
        "high_watermark": 125.0,
        "high_watermark_at": "2026-11-04T16:00:00+00:00",
        "high_watermark_source": "us_position_risk_state",
    })
    class Engine:
        @contextmanager
        def connect(self):
            yield db
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: Engine())
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *a, **kw: EPOCH)
    monkeypatch.setattr(account_state, "resolve_env_name", lambda: "practice")
    writes = []
    monkeypatch.setattr(lifecycle, "load_latest_us_position_risk_state",
                        lambda *a, **kw: {"trade_date": "2026-11-11", "state": {}})
    monkeypatch.setattr(lifecycle, "_save_lifecycle",
                        lambda sym, day, data: writes.append(dict(data)) or dict(data))
    pos = {"symbol": symbol, "qty": 4, "strategy_owner": "US_STANDARD",
           "position_lifecycle_id": OLD_CYCLE, "account_id": RAW_ACCOUNT,
           "env": "practice", "trading_epoch_id": EPOCH}
    now = datetime(2026, 11, 11, 16, tzinfo=timezone.utc)
    result = lifecycle.update_us_position_high_watermark(
        symbol=symbol, trade_date="2026-11-11", lifecycle_id=OLD_CYCLE,
        current_price=120.0, entry_price=100.0, now=now, position=pos,
    )
    assert len(writes) == 1
    assert result["high_watermark"] == 125.0
    assert result["high_watermark_at"] == "2026-11-04T16:00:00+00:00"
    assert result["opened_trade_date"] == "2026-10-27"
    assert result["lifecycle_id"] == OLD_CYCLE
    assert not result.get("portfolio_epoch_id")
    assert not result.get("position_cycle_id")
    assert client.order_days_requested == []

    # After the initial recovery, a later peak in the same verified original
    # must survive subsequent ticks; archived history is not the mutable HWM.
    monkeypatch.setattr(lifecycle, "load_latest_us_position_risk_state",
                        lambda *a, **kw: {"trade_date": "2026-11-11",
                                         "state": {"lifecycle": dict(writes[-1])}})
    new_high = lifecycle.update_us_position_high_watermark(
        symbol=symbol, trade_date="2026-11-11", lifecycle_id=OLD_CYCLE,
        current_price=130.0, entry_price=100.0, now=now, position=pos,
    )
    assert new_high["high_watermark"] == 130.0 and len(writes) == 2
    carried = lifecycle.update_us_position_high_watermark(
        symbol=symbol, trade_date="2026-11-11", lifecycle_id=OLD_CYCLE,
        current_price=128.0, entry_price=100.0, now=now, position=pos,
    )
    assert carried["high_watermark"] == 130.0
    assert carried["high_watermark_at"] == new_high["high_watermark_at"]
    assert len(writes) == 2

    # An asserted original flag cannot substitute for matching native net fills.
    pos["qty"] = 3
    pos["legacy_nine_decision_only_provisional"] = True
    with pytest.raises(ValueError, match="US_HIGH_WATERMARK_LEGACY_ORIGINAL_UNVERIFIED"):
        lifecycle.update_us_position_high_watermark(
            symbol=symbol, trade_date="2026-11-11", lifecycle_id=OLD_CYCLE,
            current_price=999.0, entry_price=100.0, now=now, position=pos,
        )
    assert len(writes) == 2



@pytest.mark.parametrize("symbol", ["DHR", "KO", "PG", "TMO"])
def test_authoritative_legacy_reconcile_restores_original_peak_before_quote(scenario, monkeypatch, symbol):
    from contextlib import contextmanager
    from datetime import datetime, timezone
    from trader import account_state
    from trader.us import position_lifecycle_state as lifecycle
    from trader.us.db import repos

    db, client, _ = scenario
    contract = build_us_entry_exit_contract({
        "symbol": symbol, "strategy_owner": "US_STANDARD",
        "book": "SWING_BOOK", "horizon": "SWING_CARRY",
        "entry_reason": "TEST_ORIGINAL_BUY",
    })
    db.position["symbol"] = symbol
    db.position["meta"].update(entry_exit_contract=contract,
                               entry_exit_contract_sha256=contract["sha256"])
    db.buy["meta"].update(position_lifecycle_id=f"ENTRY:US_STANDARD:{symbol}",
                          entry_exit_contract_sha256=contract["sha256"])
    db.fills[0]["meta"].update(position_lifecycle_id=f"ENTRY:US_STANDARD:{symbol}",
                              entry_exit_contract_sha256=contract["sha256"])
    db.history["lifecycle"].update({
        "high_watermark": 125.0,
        "high_watermark_at": "2026-11-04T16:00:00+00:00",
        "high_watermark_source": "us_position_risk_state",
    })
    class Engine:
        @contextmanager
        def connect(self):
            yield db
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: Engine())
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *a, **kw: EPOCH)
    monkeypatch.setattr(account_state, "resolve_env_name", lambda: "practice")
    monkeypatch.setattr(lifecycle, "load_latest_open_us_position_lifecycles", lambda *a: {})
    writes = []
    def latest(*a, **kw):
        return {"trade_date": "2026-11-11", "trading_epoch_id": EPOCH,
                "state": {"lifecycle": dict(writes[-1])} if writes else {}}
    monkeypatch.setattr(repos, "load_us_position_risk_state_candidates_batch",
                        lambda *a: {symbol: [latest()]})
    monkeypatch.setattr(lifecycle, "load_latest_us_position_risk_state", latest)
    monkeypatch.setattr(lifecycle, "_save_lifecycle",
                        lambda sym, day, data: writes.append(dict(data)) or dict(data))
    pos = {"symbol": symbol, "qty": 4, "strategy_owner": "US_STANDARD",
           "account_id": RAW_ACCOUNT, "env": "practice", "trading_epoch_id": EPOCH}
    kwargs = dict(positions=[pos], trade_date="2026-11-11",
                  now=datetime(2026, 11, 11, 16, tzinfo=timezone.utc),
                  env="practice", managed_owners={"US_STANDARD"})
    lifecycle.reconcile_us_position_lifecycles(authoritative=False, **kwargs)
    assert writes == []
    lifecycle.reconcile_us_position_lifecycles(authoritative=True, **kwargs)
    assert len(writes) == 1
    assert pos["high_watermark"] == 125.0
    assert pos["high_watermark_at"] == "2026-11-04T16:00:00+00:00"
    assert writes[0]["lifecycle_id"] == OLD_CYCLE
    assert not writes[0].get("portfolio_epoch_id")
    assert not writes[0].get("position_cycle_id")
    lifecycle.reconcile_us_position_lifecycles(authoritative=True, **kwargs)
    assert len(writes) == 1
    assert client.order_days_requested == []

def test_single_position_read_per_readonly_legacy_decision(scenario,monkeypatch):
    from contextlib import contextmanager
    from trader.us.execution import us_legacy_nine_active_sell as bridge
    from trader.us.db import repos
    db,_,intent=scenario
    calls=[];original=db.execute
    def record(sql,params):
        calls.append(str(sql))
        return original(sql,params)
    monkeypatch.setattr(db,"execute",record)
    class Engine:
        @contextmanager
        def connect(self):yield db
    monkeypatch.setattr(repos,"_get_engine_or_none",lambda:Engine())
    monkeypatch.setattr(repos,"_active_us_epoch",lambda *a,**kw:EPOCH)
    position={"symbol":SYMBOL,"qty":4,"exchange":"NYSE","strategy_owner":"US_STANDARD","meta":{}}
    evidence=bridge.enrich_legacy_nine_v2_decision_position(position,trade_date="2026-11-11")
    assert evidence["legacy_nine_decision_only_provisional"] is True
    assert evidence["meta"]["tp1_done"] is True
    assert evidence.get("automated_sell_authorized") is not True
    assert position["meta"]=={}
    assert sum("FROM us_positions" in q for q in calls)==1
    # A changed original must be re-read, never memoized across evaluations.
    calls.clear()
    db.position["qty"]=3
    assert bridge.enrich_legacy_nine_v2_decision_position(position,trade_date="2026-11-11") is position
    assert sum("FROM us_positions" in q for q in calls)==1
    # Actual SELL intent always keeps the external frozen-contract binding.
    bad=deepcopy(intent);bad["meta"]["source_entry_contract_sha256"]="wrong"
    db.position["qty"]=4
    proof,why=bridge._evidence_from_db(db,symbol=SYMBOL,trade_date="2026-11-11",
        active_epoch=EPOCH,raw_account=RAW_ACCOUNT,intent=bad)
    assert proof is None and why=="SELL_NOT_FROM_FROZEN_V2_SIGNAL"


def test_coverage_legacy_original_bridge_actual_isolated_postgresql(scenario,monkeypatch):
    """Native PG read-only advisory queries feed the real coverage producer.

    Explicit fixture-only DB URL, temp tables, fake account, no order transport.
    No operations on any application or hosted database.
    """
    import json,os
    from contextlib import contextmanager
    from sqlalchemy import create_engine,text
    from sqlalchemy.engine import make_url
    from trader.us.db import repos
    from trader.us.execution.us_legacy_nine_active_sell import enrich_legacy_nine_v2_decision_position
    from trader.us.runner.protection_coverage import ProtectionCoverageEvidence,ProtectionCoverageTracker
    url=os.getenv("US_COVERAGE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("dedicated isolated PostgreSQL fixture not configured")
    parsed=make_url(url)
    assert parsed.drivername.startswith("postgresql")
    assert parsed.host in ("127.0.0.1","localhost") and parsed.database=="coverage_fixture"
    db,transport,_=scenario
    engine=create_engine(url,future=True)
    try:
        with engine.begin() as conn:
            for ddl in (
                """CREATE TEMP TABLE us_positions(symbol text, qty integer, exchange text,
                    as_of date, meta jsonb, account_id text, trading_epoch_id text,
                    portfolio_epoch_id text, position_cycle_id text,
                    created_at timestamptz default now()) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_position_risk_state(trade_date date,state jsonb,
                    symbol text,trading_epoch_id text) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_orders(id bigserial,trade_date date,order_no text,
                    qty_requested integer,qty_filled integer,status text,meta jsonb,
                    account_id text,trading_epoch_id text,portfolio_epoch_id text,
                    position_cycle_id text,client_order_key text,symbol text,side text,
                    env text,dry_run boolean) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_fills(id bigserial,trade_date date,order_no text,
                    side text,qty integer,meta jsonb,account_id text,trading_epoch_id text,
                    portfolio_epoch_id text,position_cycle_id text,client_order_key text,
                    symbol text) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_profit_capture_lifecycle(trade_date date,
                    position_lifecycle_id text,stage text,stage_status text,symbol text,
                    trading_epoch_id text) ON COMMIT DROP""",
            ):
                conn.exec_driver_sql(ddl)
            conn.execute(text("""INSERT INTO us_positions(symbol,qty,exchange,as_of,meta,
              trading_epoch_id) VALUES(:symbol,:qty,:exchange,:as_of,CAST(:meta AS jsonb),:epoch)"""),
              {**db.position,"meta":json.dumps(db.position["meta"]),"epoch":EPOCH})
            conn.execute(text("""INSERT INTO us_position_risk_state VALUES
                (:trade_date,CAST(:state AS jsonb),:symbol,:epoch)"""),
                {"trade_date":db.history["trade_date"],"state":json.dumps({"lifecycle":db.history["lifecycle"]}),
                 "symbol":SYMBOL,"epoch":EPOCH})
            for side,rows in [("BUY",[db.buy]),("SELL",db.sell_orders)]:
                for row in rows:
                    conn.execute(text("""INSERT INTO us_orders(trade_date,order_no,qty_requested,
                      qty_filled,status,meta,trading_epoch_id,symbol,side,env,dry_run)
                      VALUES(:trade_date,:order_no,:qty_requested,:qty_filled,:status,
                        CAST(:meta AS jsonb),:epoch,:symbol,:side,'practice',false)"""),
                      {**row,"meta":json.dumps(row["meta"]),"epoch":EPOCH,"symbol":SYMBOL,"side":side})
            for row in db.fills:
                conn.execute(text("""INSERT INTO us_fills(trade_date,order_no,side,qty,meta,
                  trading_epoch_id,symbol) VALUES(:trade_date,:order_no,:side,:qty,
                    CAST(:meta AS jsonb),:epoch,:symbol)"""),
                    {**row,"meta":json.dumps(row["meta"]),"epoch":EPOCH,"symbol":SYMBOL})
            for row in db.stages:
                conn.execute(text("""INSERT INTO us_profit_capture_lifecycle VALUES
                    (:trade_date,:position_lifecycle_id,:stage,:stage_status,:symbol,:epoch)"""),
                    {**row,"symbol":SYMBOL,"epoch":EPOCH})
            class TestEngine:
                @contextmanager
                def connect(self):
                    yield conn
            monkeypatch.setattr(repos,"_get_engine_or_none",lambda:TestEngine())
            monkeypatch.setattr(repos,"_active_us_epoch",lambda *a,**k:EPOCH)
            position={"symbol":SYMBOL,"qty":4,"exchange":"NYSE","strategy_owner":"US_STANDARD","meta":{}}
            enriched=enrich_legacy_nine_v2_decision_position(position,trade_date="2026-11-11")
            assert enriched is not position
            assert enriched["_legacy_nine_db_original_provenance"]["verified_holding_qty"]==4
            enriched.update(resolved_entry_price=100,resolved_current_price=101,
                exit_quote_evidence={"price":101,"source":"KIS_LIVE","quality":"FRESH","asof_epoch":1000})
            ev=ProtectionCoverageEvidence([enriched],authoritative=True,observed_mono=10,env="practice",full_roster=True)
            ev.evaluated(enriched,outcome="HOLD",completed_mono=11,now_epoch=1001)
            assert ProtectionCoverageTracker(0).observe_tick({"protection_coverage":ev.result()},11)["status"]=="OK"
            assert not enriched.get("portfolio_epoch_id")
            assert not enriched.get("automated_sell_authorized")
            # A duplicate native original fill invalidates the original bridge.
            conn.exec_driver_sql("""INSERT INTO us_fills(trade_date,order_no,side,qty,meta,trading_epoch_id,symbol)
                  SELECT trade_date,order_no,side,qty,meta,trading_epoch_id,symbol
                    FROM us_fills WHERE side='SELL'""")
            bad=enrich_legacy_nine_v2_decision_position(position,trade_date="2026-11-11")
            assert bad is position
            assert not transport.order_days_requested
    finally:
        engine.dispose()
