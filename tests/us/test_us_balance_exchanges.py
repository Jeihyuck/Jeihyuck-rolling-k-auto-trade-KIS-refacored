# -*- coding: utf-8 -*-
"""US balance multi-exchange tests."""
import pytest
from unittest.mock import MagicMock, patch


def test_us_balance_multi_exchange_merge():
    """NASD 4개, NYSE 1개 fixture를 병합하여 최종 positions=5."""
    from trader.us.execution.kis_us_client import KisUSClient
    
    # Mock _get_us_balance_single_exchange 반환값
    def mock_single_exchange(exchange_code: str, max_pages: int = 10):
        if exchange_code == "NASD":
            return {
                "rt_cd": "0",
                "output1": [
                    {"ovrs_pdno": "AAPL", "ovrs_cblc_qty": "4", "ovrs_excg_cd": "NASD"},
                    {"ovrs_pdno": "AVGO", "ovrs_cblc_qty": "2", "ovrs_excg_cd": "NASD"},
                    {"ovrs_pdno": "AMZN", "ovrs_cblc_qty": "4", "ovrs_excg_cd": "NASD"},
                    {"ovrs_pdno": "AAOI", "ovrs_cblc_qty": "6", "ovrs_excg_cd": "NASD"},
                ],
                "output2": {"tot_evlu_pfls_amt": "10000"},
            }
        elif exchange_code == "NYSE":
            return {
                "rt_cd": "0",
                "output1": [
                    {"ovrs_pdno": "CIEN", "ovrs_cblc_qty": "2", "ovrs_excg_cd": "NYSE"},
                ],
                "output2": {},
            }
        else:
            return {"rt_cd": "0", "output1": [], "output2": {}}
    
    client = KisUSClient(env="practice", offline=True)
    client._get_us_balance_single_exchange = mock_single_exchange
    client._offline = False  # get_us_balance는 offline check 하므로 False로
    
    # Mock _assert_not_offline
    client._assert_not_offline = lambda x: None
    
    result = client.get_us_balance()
    
    assert result["rt_cd"] == "0"
    assert len(result["output1"]) == 5
    assert result["queried_exchanges"] == ["NASD", "NYSE", "AMEX"]
    assert result["exchange_result_counts"]["NASD"] == 4
    assert result["exchange_result_counts"]["NYSE"] == 1
    assert result["exchange_result_counts"]["AMEX"] == 0
    
    symbols = [row["ovrs_pdno"] for row in result["output1"]]
    assert set(symbols) == {"AAPL", "AVGO", "CIEN", "AMZN", "AAOI"}


def test_us_balance_symbol_duplicate_merge():
    """동일 symbol이 여러 거래소에서 나오면 qty 합산."""
    from trader.us.execution.kis_us_client import KisUSClient
    
    rows = [
        {"ovrs_pdno": "AAPL", "ovrs_cblc_qty": "10", "ovrs_stck_evlu_amt": "1500.00"},
        {"ovrs_pdno": "AAPL", "ovrs_cblc_qty": "5", "ovrs_stck_evlu_amt": "750.00"},
    ]
    
    client = KisUSClient(env="practice", offline=True)
    merged = client._merge_duplicate_symbols(rows)
    
    assert len(merged) == 1
    assert merged[0]["ovrs_pdno"] == "AAPL"
    # qty 합산: 10 + 5 = 15
    assert int(merged[0]["ovrs_cblc_qty"]) == 15
    # market_value 합산: 1500 + 750 = 2250
    assert float(merged[0]["ovrs_stck_evlu_amt"]) == 2250.0



def test_targeted_balance_is_never_authoritative(monkeypatch):
    import time
    from trader.us.execution.kis_us_client import KisUSClient
    from trader.us.execution.tick_context import TickExecutionContext
    monkeypatch.setenv("US_BALANCE_EXCHANGES", "NASD,NYSE,AMEX")
    client = KisUSClient(env="practice", offline=True)
    client._offline = False
    client._assert_not_offline = lambda _: None
    ctx = TickExecutionContext("2026-11-24", "am", "run", 1, "targeted",
                               deadline=time.monotonic()+10)
    ctx.exchange_by_symbol = {"ABBV": "NYSE"}
    client._tick_context = ctx
    monkeypatch.setattr(client, "_get_us_balance_single_exchange",
                        lambda exchange: {"output1": [], "output2": {}})
    result = client.get_us_balance(force_refresh=True)
    assert result["queried_exchanges"] == ["NYSE"]
    assert result["balance_complete"] is False
    assert result["balance_authoritative"] is False
    assert set(result["failed_exchanges"]) == {"NASD", "AMEX"}


# 12/23 Close stage budget inheritance; virtual time and fake GET.
from trader.us.execution import kis_us_client as mod

@pytest.fixture
def nested_balance_clock(monkeypatch):
    clock=[104.585]
    monkeypatch.setattr(mod.time,"monotonic",lambda:clock[0])
    monkeypatch.setenv("US_BALANCE_EXCHANGES","NASD,NYSE,AMEX")
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC","30")
    monkeypatch.setenv("US_SELL_ROUTING_RESERVE_SEC","1")
    client=mod.KisUSClient(env="practice",offline=True)
    client._assert_not_offline=lambda _:None
    client._stage_deadline=110.0
    client._stage_max_attempts=1
    return client,clock

def test_original_nested_deadline_is_not_replaced_by_30_seconds(nested_balance_clock,monkeypatch):
    c,clock=nested_balance_clock
    seen=[]
    def get(exchange):
        seen.append((c._stage_deadline,c._stage_max_attempts,c._request_budget(30)))
        clock[0]+=1.05
        return dict(output1=[],output2={})
    monkeypatch.setattr(c,"_get_us_balance_single_exchange",get)
    raw=c.get_us_balance(force_refresh=True)
    assert raw["balance_authoritative"]
    assert len(seen)==3
    assert all(deadline==110 and attempts==1 for deadline,attempts,_ in seen)
    assert seen[0][2]==pytest.approx(5.365)
    assert c._stage_deadline==110 and c._stage_max_attempts==1

def test_expired_parent_prevents_any_broker_get(nested_balance_clock,monkeypatch):
    c,clock=nested_balance_clock
    clock[0]=110.0
    called=[]
    monkeypatch.setattr(c,"_get_us_balance_single_exchange",lambda exchange:called.append(exchange) or dict(output1=[],output2={}))
    with pytest.raises(mod.KisUSTemporaryError,match="budget exhausted"):
        c.get_us_balance(force_refresh=True)
    assert called==[] and c._stage_deadline==110 and c._stage_max_attempts==1

def test_partial_snapshot_after_late_exchange_never_cached_as_authoritative(nested_balance_clock,monkeypatch):
    c,clock=nested_balance_clock
    seen=[]
    def get(exchange):
        seen.append(exchange)
        clock[0]+=3
        return dict(output1=[dict(ovrs_pdno=exchange,ovrs_cblc_qty="1")],output2={})
    monkeypatch.setattr(c,"_get_us_balance_single_exchange",get)
    raw=c.get_us_balance(force_refresh=True)
    assert seen==["NASD","NYSE"]
    assert not raw["balance_complete"] and not raw["balance_authoritative"]
    assert raw["failed_exchanges"]=={"NYSE":"BALANCE_STAGE_BUDGET_EXHAUSTED","AMEX":"BALANCE_STAGE_BUDGET_EXHAUSTED"}
    assert [r["ovrs_pdno"] for r in raw["output1"]]==["NASD"]
    assert not c._response_cache
    assert c._stage_deadline==110 and c._stage_max_attempts==1

def test_outer_tick_reserve_stricter_than_stage(nested_balance_clock,monkeypatch):
    c,clock=nested_balance_clock
    c._tick_context=type("Tick",(),{"remaining_sec":lambda self:3})()
    seen=[]
    monkeypatch.setattr(c,"_get_us_balance_single_exchange",lambda ex:seen.append(c._stage_deadline-clock[0]) or dict(output1=[],output2={}))
    raw=c.get_us_balance(force_refresh=True)
    assert raw["balance_authoritative"] and seen==[2,2,2]
    assert c._stage_deadline==110

def test_normal_standalone_balance_budget_unchanged(nested_balance_clock,monkeypatch):
    c,clock=nested_balance_clock
    c._stage_deadline=None;c._stage_max_attempts=None
    seen=[]
    monkeypatch.setattr(c,"_get_us_balance_single_exchange",lambda ex:seen.append((c._stage_deadline-clock[0],c._stage_max_attempts)) or dict(output1=[],output2={}))
    raw=c.get_us_balance(force_refresh=True)
    assert raw["balance_authoritative"] and all(v==pytest.approx(30) and a==2 for v,a in seen)
    assert c._stage_deadline is None and c._stage_max_attempts is None
