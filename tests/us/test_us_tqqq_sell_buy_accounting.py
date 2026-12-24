from datetime import date
from trader.us.infinite.integration import run_sleeve
from trader.us.infinite.models import InfiniteState, Status
from tests.us.test_us_tqqq_infinite_integration import FakeRepository, market

DAY = date(2026, 12, 23)
class Repo(FakeRepository):
    def __init__(self, state, fail=False, pending=False):
        super().__init__(state)
        self.calls = []
        self.fail = fail
        self.pending = pending
    def reconcile_metadata(self,state,**kwargs):
        self.calls.append("reconcile")
        return state
    def load_open_orders(self,**kwargs):
        self.calls.append("open_orders")
        return [{"side":"SELL"}] if self.pending else []
    def pending_buy_notional(self,*args):
        self.calls.append("pending_buy_notional")
        if self.fail: raise RuntimeError("BUY-only lookup delayed")
        return 25
    def fill_accounting(self,*args):
        self.calls.append("fill_accounting")
        if self.fail: raise RuntimeError("BUY-only accounting delayed")
        return 1470.045, 125, 0, None, None

def invoke(monkeypatch, *, price=53.245, fail=False, pending=False, stale=False, env="practice", held=True, switch="1", market_state="RISK_OFF", authoritative=True):
    monkeypatch.setenv("KIS_ENV",env)
    monkeypatch.setenv("US_TQQQ_SELL_SKIP_BUY_ACCOUNTING",switch)
    monkeypatch.setenv("US_TQQQ_INFINITE_ENABLED","1")
    monkeypatch.setenv("US_TQQQ_INFINITE_REAL_ORDER","1")
    state = InfiniteState(cycle_id="owned", status=Status.ACTIVE, anchor_price=59.355,
                          core_filled_notional=1470.045,cycle_age_trading_days=29,
                          metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})
    repo=Repo(state,fail=fail,pending=pending)
    sent=[]
    rows=[{"symbol":"TQQQ","qty":29,"orderable_qty":29,"avg_price":50.691,
           "authoritative_positions":authoritative,"balance_source":"kis_balance_authoritative"}] if held else []
    out=run_sleeve(positions=rows,price=price,trading_date=DAY,
                   overlay=market(market_state,tqqq_quote_stale=stale, enforce_authoritative_preorder_balance=True),
                   repository=repo,route=lambda intent:(sent.append(intent) or {"status":"ACK"}))
    return out,repo.calls,sent

def test_original_29_to_20_sale_skips_only_buy_accounting(monkeypatch):
    out,calls,sent=invoke(monkeypatch)
    assert sent and sent[0]["qty"]==20 and sent[0]["side"]=="SELL"
    assert out["decision"].reason=="TAKE_PROFIT_TP1_DEFENSE"
    assert calls==["reconcile","open_orders"]
    assert sent[0]["meta"]["tqqq_buy_accounting_status"]=="NOT_APPLICABLE_SELL"
    assert "tqqq_daily_committed_before_usd" not in sent[0]["meta"]

def test_sell_does_not_wait_on_buy_only_lookup(monkeypatch):
    out,calls,sent=invoke(monkeypatch,fail=True)
    assert sent and sent[0]["qty"]==20
    assert calls==["reconcile","open_orders"]

def test_pending_sell_keeps_existing_decision_and_reads(monkeypatch):
    out,calls,sent=invoke(monkeypatch,pending=True)
    assert not sent
    assert calls==["reconcile","open_orders","pending_buy_notional","fill_accounting"]

def test_non_sale_keeps_buy_accounting(monkeypatch):
    out,calls,sent=invoke(monkeypatch,price=50)
    assert calls==["reconcile","open_orders","pending_buy_notional","fill_accounting"]
    if sent: assert sent[0]["side"]=="BUY" and sent[0]["meta"]["tqqq_daily_committed_before_usd"]==150

def test_real_mode_unchanged(monkeypatch):
    out,calls,sent=invoke(monkeypatch,env="real")
    assert sent and sent[0]["qty"]==20
    assert calls==["reconcile","open_orders","pending_buy_notional","fill_accounting"]
    assert sent[0]["meta"]["tqqq_daily_committed_before_usd"]==150

def test_stale_quote_still_no_route_or_db(monkeypatch):
    out,calls,sent=invoke(monkeypatch,stale=True)
    assert not sent and not calls and out["reason"]=="tqqq_quote_invalid"

def test_kill_switch_exact_sell_intent_parity(monkeypatch):
    old,old_calls,old_sent=invoke(monkeypatch,switch="0")
    new,new_calls,new_sent=invoke(monkeypatch,switch="1")
    assert old["decision"]==new["decision"]
    assert len(old_sent)==len(new_sent)==1
    for k in ("symbol","side","qty","client_order_key","available_qty","reason","notional_usd"):
        assert old_sent[0][k]==new_sent[0][k]
    assert len(old_calls)-len(new_calls)==2

def test_no_authoritative_balance_uses_original_reads(monkeypatch):
    out,calls,sent=invoke(monkeypatch,authoritative=False)
    assert calls==["reconcile","open_orders","pending_buy_notional","fill_accounting"]

def test_normal_buy_uses_exact_budget_inputs(monkeypatch):
    old,old_calls,old_sent=invoke(monkeypatch,held=False,price=50,market_state="NORMAL",switch="0")
    new,new_calls,new_sent=invoke(monkeypatch,held=False,price=50,market_state="NORMAL",switch="1")
    assert old["decision"]==new["decision"]
    assert old_calls==new_calls==["reconcile","open_orders","pending_buy_notional","fill_accounting"]
    assert old_sent==new_sent or (old_sent and new_sent and old_sent[0]["qty"]==new_sent[0]["qty"])

def test_actual_new_buy_preserves_budget_and_calls(monkeypatch):
    monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setenv("US_TQQQ_INFINITE_ENABLED","1")
    monkeypatch.setenv("US_TQQQ_INFINITE_REAL_ORDER","1")
    records=[]
    for flag in ("0","1"):
        monkeypatch.setenv("US_TQQQ_SELL_SKIP_BUY_ACCOUNTING",flag)
        repo=Repo(InfiniteState())
        # The account has no prior day's committed BUY and no pending order.
        repo.fill_accounting=lambda *_:(repo.calls.append("fill_accounting") or (0,0,0,None,None))
        sent=[]
        out=run_sleeve(positions=[],price=50,trading_date=DAY,overlay=market("NORMAL"),
                       repository=repo,route=lambda i:(sent.append(i) or {"status":"ACK"}))
        assert out["decision"].action.value=="BUY" and len(sent)==1
        assert sent[0]["meta"]["tqqq_daily_committed_before_usd"]==25
        records.append((out["decision"],repo.calls))
    assert records[0]==records[1]
