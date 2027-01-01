"""Validation only: actual original DA #705 native repository + run_sleeve
capture the exact pure evaluator input, no real transport/order."""
import copy,json,os,sys
from dataclasses import asdict
from datetime import date,datetime
from pathlib import Path
from unittest.mock import patch
import pytest
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external native transport/process")
sys.addaudithook(guard)
from test_us_tqqq_idle_io_20261229 import repo,rows,market,DAY
from trader.us.infinite import integration
from trader.us.infinite.models import Action

def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False,default=lambda y:y.isoformat() if isinstance(y,(date,datetime)) else str(y))
def pack(args,result):
    d=copy.deepcopy(args)
    for k in ("config","state","position"):d[k]=asdict(d[k])
    return dict(args=d,decision=asdict(result))
def test_actual_same_cycle_risk_off_then_tp(repo,monkeypatch):
    url=os.environ["PBCORE_TEST_POSTGRES_URL"];assert url=="postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/us_tqqq_idle_ci"
    with repo.engine.connect() as c:
        db,user,host,port=c.exec_driver_sql("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port()").one()
        import ipaddress
        assert db=="us_tqqq_idle_ci" and user=="postgres" and port==5432 and ipaddress.ip_interface(host).ip.version==4 and (ipaddress.ip_interface(host).ip.is_private or ipaddress.ip_interface(host).ip.is_loopback)
    def overlay():
        # These explicit session flags are same original #705 defaults; no
        # change to effective RISK_OFF policy, thresholds or original source.
        return market()|dict(entry_can_proceed=True,exit_can_proceed=True,opening_buy_blocked=False)
    calls=[];sent=[];original=integration.evaluate
    def traced(**kwargs):
        result=original(**kwargs);calls.append(pack(kwargs,result));return result
    def run(price):
        return integration.run_sleeve(positions=rows(),price=price,trading_date=DAY,overlay=overlay(),
            repository=repo,route=lambda intent:(sent.append(copy.deepcopy(intent)) or {"status":"BLOCK"}))
    warm=run(51.);assert warm["decision"].reason=="defense_risk_off_wait" and not sent
    stable=repo.load_state()
    monkeypatch.setenv("US_TQQQ_IDLE_NOOP_IO_ENABLED","1")
    with patch.object(integration,"evaluate",side_effect=traced):
        block=run(51.);assert block["decision"].action is Action.BLOCK and block["decision"].reason=="defense_risk_off_wait" and block["decision"].qty==0 and not sent and not block["orders"]
        assert repo.load_state()==stable
        block_calls=copy.deepcopy(calls);calls.clear()
        tp=run(53.245);assert tp["decision"].action is Action.SELL and tp["decision"].reason=="TAKE_PROFIT_TP1_DEFENSE" and tp["decision"].qty==20
        assert len(sent)==1 and sent[0]["side"]=="SELL" and sent[0]["qty"]==20
        assert sent[0]["meta"]["strategy_owner"]=="TQQQ_INFINITE"
        tp_calls=copy.deepcopy(calls)
    for arm in (block_calls,tp_calls):
        assert arm and arm[-1]["args"]["position"]["qty"]==29 and arm[-1]["args"]["position"]["orderable_qty"]==29 and arm[-1]["args"]["position"]["average_price"]==50.691
        assert arm[-1]["args"]["state"]["cycle_id"]=="owned"
        assert arm[-1]["args"]["trading_date"]==DAY
    assert block_calls[-1]["decision"]["reason"]=="defense_risk_off_wait" and tp_calls[-1]["decision"]["reason"]=="TAKE_PROFIT_TP1_DEFENSE"
    payload=dict(synthetic=True,order_authority=False,block=block_calls[-1],tp=tp_calls[-1],block_calls=block_calls,tp_calls=tp_calls)
    out=Path(os.environ["TQQQ_SCOPE_VECTOR_PATH"]);assert out.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve());out.write_text(canonical(payload))
    print("TQQQ705_DA "+canonical(dict(cycle="owned",date=DAY,qty=29,average=50.691,block=payload["block"]["decision"]["reason"],tp=payload["tp"]["decision"]["reason"],tp_qty=20,route_callback=1,actual_kis=False,stable_no_order_unchanged=True)))
