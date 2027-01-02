"""Clean interpreter scratch-only source-loss diagnostic, never rehydrates authority."""
import sys,os,json,hashlib,importlib
from pathlib import Path
from datetime import date

root=Path(os.environ["SOURCE_ROOT"]).resolve()
assert Path(__file__).resolve()==root/"validation/us_tp1_cold_worker_0102.py"
assert Path.cwd().resolve()==root and sys.flags.isolated==1 and len(sys.argv)==1
assert os.environ["CC_V4_ISOLATED_PG"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["KIS_HTTP_BLOCK"]=="1"
allowed={"PATH","HOME","TMPDIR","MPLCONFIGDIR","SOURCE_ROOT","CC_V4_ISOLATED_PG","ALLOW_REAL_ORDER","DRY_RUN",
         "DISABLE_REAL_TRADING","KIS_ENV","STRATEGY_ENV","KIS_HTTP_BLOCK","PYTHON_DOTENV_DISABLED"}
assert set(os.environ)<=allowed|{"LC_CTYPE"}
sys.path.insert(0,str(root/"validation"));sys.path.insert(0,str(root))
def guard(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:
        raise RuntimeError("cold fixture no external network/process")
sys.addaudithook(guard)
import requests
requests.sessions.Session.request=lambda *a,**k:(_ for _ in ()).throw(AssertionError("no real HTTP"))
import sqlalchemy as sa
from sqlalchemy.pool import NullPool
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_receipt_runtime import IsolatedUSReceiptRuntime
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
PINS=(
    ("trader.compact_core_v4.us_receipt_runtime","trader/compact_core_v4/us_receipt_runtime.py","766cfc4aa5aa5e3c0de89dabb4acdfa8588be66b"),
    ("trader.compact_core_v4.durable_decision_inbox","trader/compact_core_v4/durable_decision_inbox.py","9c96a67a5226ec8332101a3c9ae560a70eaf8311"),
    ("trader.compact_core_v4.buy_decision_handoff","trader/compact_core_v4/buy_decision_handoff.py","df9bac1888c3470d413657f44f86a1fbdf30c546"),
    ("trader.compact_core_v4.buy_cash_gate","trader/compact_core_v4/buy_cash_gate.py","f1a7b53a0889cb5e9564c8fee24b0cc92a613deb"),
    ("trader.compact_core_v4.receipt_recovery","trader/compact_core_v4/receipt_recovery.py","e3b67f1c69923948403493d350c21e75b6954f20"),
    ("trader.compact_core_v4.decision_events","trader/compact_core_v4/decision_events.py","b8f8bffa6acec40ef7a073e54c9951a611df8091"),
    ("trader.compact_core_v4.reservation_gateway","trader/compact_core_v4/reservation_gateway.py","b2d817ff52ae3a6edfc0974f44d640fb4f351572"),
    ("trader.compact_core_v4.decision_reservation_handoff","trader/compact_core_v4/decision_reservation_handoff.py","777e34c4dda1d8c3a204e4f034e48d9b17629c3d"),
    ("trader.compact_core_v4.us_standard_tp1_native_fixture","trader/compact_core_v4/us_standard_tp1_native_fixture.py","07972a6e055d00e3ab096546eb07a6f24a5481e0"),
    ("trader.compact_core_v4.us_standard_tp1_second_fixture","trader/compact_core_v4/us_standard_tp1_second_fixture.py","1018164271688abd053bb0e53495b4394ceba38f"),
    ("trader.compact_core_v4.settlement_inbox","trader/compact_core_v4/settlement_inbox.py","532ac898a27058f7d798add183656449490fca28"),
    ("trader.compact_core_v4.us_standard_tp1_third_fixture","trader/compact_core_v4/us_standard_tp1_third_fixture.py","7bc7a2ec58b6407d8afbe93af255816439f4cd63"),
    ("trader.execution_claims","trader/execution_claims.py","c0f28353f75a197d09d0644d65cb8095f1e8d4a9"),
    ("tp1_common_orderless_continuation","validation/tp1_common_orderless_continuation.py","fe3b50e2c1daf9eb41859af2de0c61838d97efaa"),
    ("tp1_common_locked_continuation","validation/tp1_common_locked_continuation.py","3390fe5cbf713ecdc74db10a5efa967033497c77"),
)
for name,path,blob in PINS:
    mod=importlib.import_module(name);p=Path(mod.__file__).resolve()
    assert p==root/path
    data=p.read_bytes();assert hashlib.sha1(b"blob "+str(len(data)).encode()+b"\0"+data).hexdigest()==blob,name

args=json.load(sys.stdin)
assert set(args)=={"market","account","epoch","trade_date","pending_digest","historical_digest","parent_pid"}
assert args["market"]=="US" and args["parent_pid"]!=os.getpid() and type(args["parent_pid"]) is int
assert all(type(args[k]) is str and bool(args[k]) for k in args if k!="parent_pid")
assert all(len(args[k])==64 and all(ch in "0123456789abcdef" for ch in args[k]) for k in ("pending_digest","historical_digest"))
scope=Scope("US",args["account"],date.fromisoformat(args["trade_date"]),args["epoch"])
# Only exact known local isolated service. No production URL, no DDL/create_all,
# no inherited connection/owner/registry/source callbacks, no order runtime.
engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated",poolclass=NullPool)
try:
    with engine.connect() as c:
        c.exec_driver_sql("SET TRANSACTION READ ONLY")
        row=c.exec_driver_sql("SELECT current_database(),current_user,current_setting('server_version_num'),current_setting('transaction_read_only')").one()
        assert row[0:2]==("cc_v4_isolated","postgres") and row[2].startswith("16") and row[3]=="on"
    g=IsolatedReservationGateway(engine);cash=IsolatedBuyCashGate(g)
    inbox=IsolatedDurableDecisionInbox(engine)
    sell=IsolatedDecisionReservationHandoff(inbox,g);buy=IsolatedBuyDecisionHandoff(inbox,cash)
    rt=IsolatedUSReceiptRuntime(scope=scope,gateway=g,cash_gate=cash,sell_outcomes=sell.outcomes,buy_outcomes=buy.outcomes,native_events=inbox.events)
    assert g._us_standard_tp1_fixture is None
    pending=args["pending_digest"];old=args["historical_digest"]
    with engine.connect() as c:
        row=c.execute(sa.select(g.receipts).where(g.receipts.c.digest==pending)).mappings().one()
        prior=c.execute(sa.select(g.receipts.c.state).where(g.receipts.c.digest==old)).scalar_one()
        ident=dict(row["body"]["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
        identity=SemanticActionIdentity(**ident)
        assert row["state"]=="PENDING" and prior=="APPLIED" and identity.market=="US" and identity.account_id==hashlib.sha256(scope.account.encode()).hexdigest()
        assert identity.trading_epoch_id==scope.epoch and identity.trade_date==scope.trading_date
        stage3=row["attempt_id"]
        assert c.execute(sa.select(g.us_standard_tp1_third_proofs.c.attempt_id).where(g.us_standard_tp1_third_proofs.c.attempt_id==stage3)).scalar_one()==stage3
    page=rt.discover_pending(attempt_limit=4,receipt_limit=32)
    assert any(attempt.attempt_id==stage3 and any(rc.digest==pending for rc in attempt.receipts) for attempt in page.attempts)
    naked=g.claims.acquire(identity,attempt_id="cold-no-source-generic-claim",requested_qty=1,
        client_order_key="cold-no-source-generic-client",fresh_validation=True)
    assert not naked.acquired and naked.reason=="typed_tp1_continuation_claim_required"
    try:rt.drain(pending)
    except SettlementConflict as exc:
        reason=str(exc);assert reason=="US_STANDARD_TP1_THIRD_RECEIPT_PREFIX_UNPROVEN"
    else:raise AssertionError("source-loss receipt must stay PENDING")
    assert rt.drain(old)=="APPLIED"
    with engine.connect() as c:
        assert c.execute(sa.select(g.receipts.c.state).where(g.receipts.c.digest==pending)).scalar_one()=="PENDING"
        assert c.execute(sa.select(g.receipts.c.state).where(g.receipts.c.digest==old)).scalar_one()=="APPLIED"
        assert not c.execute(sa.select(g.attempts.c.attempt_id).where(g.attempts.c.attempt_id=="cold-no-source-generic-claim")).first()
    print("US_TP1_COLD_WORKER "+json.dumps(dict(independent_interpreter=True,isolated_flag=True,
        original_source_present=False,durable_third_marker_present=True,pending_discovered=True,source_loss_reason=reason,
        pending_retained=True,historical_applied_audit=True,selected_direct_fresh_claim_denied=True,
        cold_reconstructed=False,order_authorized=False,actual_orders=0),sort_keys=True,separators=(",",":")),flush=True)
finally:engine.dispose()
