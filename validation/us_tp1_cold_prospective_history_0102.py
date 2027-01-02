"""Clean interpreter scratch-only prospective history reconstruction audit, never rehydrates authority."""
import sys,os,json,hashlib,importlib
from pathlib import Path
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256

root=Path(os.environ["SOURCE_ROOT"]).resolve()
assert Path(__file__).resolve()==root/"validation/us_tp1_cold_prospective_history_0102.py"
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
    ("trader.compact_core_v4.us_standard_tp1_native_fixture","trader/compact_core_v4/us_standard_tp1_native_fixture.py","d185cb2be1be485c25c74b8698594bfbc154776e"),
    ("trader.compact_core_v4.us_standard_tp1_second_fixture","trader/compact_core_v4/us_standard_tp1_second_fixture.py","3fe07a0713479d898aaa39577acc84c5a6b87f25"),
    ("trader.compact_core_v4.settlement_inbox","trader/compact_core_v4/settlement_inbox.py","532ac898a27058f7d798add183656449490fca28"),
    ("trader.compact_core_v4.us_standard_tp1_third_fixture","trader/compact_core_v4/us_standard_tp1_third_fixture.py","342d67d429c80ec33dc379c99f0b9cca4980c189"),
    ("trader.execution_claims","trader/execution_claims.py","c0f28353f75a197d09d0644d65cb8095f1e8d4a9"),
    ("tp1_common_orderless_continuation","validation/tp1_common_orderless_continuation.py","fe3b50e2c1daf9eb41859af2de0c61838d97efaa"),
    ("tp1_common_locked_continuation","validation/tp1_common_locked_continuation.py","3390fe5cbf713ecdc74db10a5efa967033497c77"),
    ("trader.compact_core_v4.decision_payload","trader/compact_core_v4/decision_payload.py","6c1f9fcb5d55b23dffc0c1015c3c8971488fa0a9"),
    ("trader.compact_core_v4.us_tp1_policy_review","trader/compact_core_v4/us_tp1_policy_review.py","2740dea1517cc47008c33ffecca5e148fa0fc74e"),
    ("trader.compact_core_v4.us_tp1_native_buy_review","trader/compact_core_v4/us_tp1_native_buy_review.py","dde4ad7ceabaa29c137a87d2319540a31f3f789b"),
    ("tp1_common_typed_contract_bridge","validation/tp1_common_typed_contract_bridge.py","0a536fa1417e578c509266a7cd6560b5158bf3c2"),
    ("tp1_common_target_fixture_registry","validation/tp1_common_target_fixture_registry.py","46995f241c1b52d49e3d07a4ec1be213c313bc28"),
    ("us_tp1_native_cancel_fixture","validation/us_tp1_native_cancel_fixture.py","fe37d69da8875098feb3cd45f1ab41a6345ff841"),
    ("trader.us.data_provider","trader/us/data_provider.py","68a1f97e526a5ca9de9231c76bccbc63b2e18eba"),
    ("trader.us.entry_exit_contract","trader/us/entry_exit_contract.py","d84e58e89c664e0176ad42c8dfa7757e8afb7fd7"),
    ("trader.compact_core_v4.shared_quotes","trader/compact_core_v4/shared_quotes.py","55692e6ab462337ef1665d9a092022cc0397e405"),
    ("trader.compact_core_v4.us_entry_advisory","trader/compact_core_v4/us_entry_advisory.py","39d614be123875c7e088986aaa54ead1b185e75d"),
    ("trader.compact_core_v4.original_ack_identity","trader/compact_core_v4/original_ack_identity.py","a9362a4cc604fe986dbbccde05c8119ab66f3deb"),
    ("trader.compact_core_v4.native_quote_generation_fence","trader/compact_core_v4/native_quote_generation_fence.py","83687176949139aeaf51cc3c95c1b24a6f916efb"),
    ("us_tp1_prospective_history_0102","validation/us_tp1_prospective_history_0102.py","b51b200902006adfef0ff7e7982e55361226d76c"),
    ("trader.compact_core_v4.native_ws_ingress","trader/compact_core_v4/native_ws_ingress.py","656cc6e7a26c5b9ac72686868169a5198d788593"),
    ("trader.compact_core_v4.native_ws_trade","trader/compact_core_v4/native_ws_trade.py","05af8272235eb3b73dfd9c54faedb0362b13c134"),
    ("trader.compact_core_v4.us_tp1_prior_daily","trader/compact_core_v4/us_tp1_prior_daily.py","03e78f47595868ac3c5eda66ec5681275760ed75"),
    ("trader.compact_core_v4.us_tp1_native_target","trader/compact_core_v4/us_tp1_native_target.py","d56c64a2038116d324b3c06f1ca0132787afc028"),
    ("trader.compact_core_v4.native_quote_adapter","trader/compact_core_v4/native_quote_adapter.py","df8949c1cc0c2d082e5c012ac58fac103460e826"),
    ("trader.compact_core_v4.ws_owner","trader/compact_core_v4/ws_owner.py","34f93f10f7c820aec91a3a50b32fcd90ca64c097"),
    ("trader.compact_core_v4.holding_ownership","trader/compact_core_v4/holding_ownership.py","fc9b547b965a52d40567ba980c8d91f25e5b1b76"),
    ("trader.compact_core_v4.balance_custody_evidence","trader/compact_core_v4/balance_custody_evidence.py","e80df891861a8736694d08839093ad9cbed59114"),
    ("trader.compact_core_v4.recovery_sources","trader/compact_core_v4/recovery_sources.py","29ea0c9fb2c186e75fe160ce281a0f5c4c598871"),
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

from trader.compact_core_v4.decision_payload import _dump,_load_event,_event,decode,event_identity,encode
from trader.compact_core_v4.decision_events import ClockSource,EventKind,Lane
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.us_tp1_policy_review import (ReviewScope,ReviewContract,verify_review)
from types import SimpleNamespace
from dataclasses import replace
from copy import deepcopy
from tp1_common_typed_contract_bridge import read_typed_enrollment
from us_tp1_prospective_history_0102 import verify_buy,validate_target,validate_stage,verify_daily,open_seal,seal
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1Proof
from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondProof
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdProof
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence as settlement_evidence
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest
from trader.compact_core_v4.original_ack_identity import receipt_ack_matches
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from tp1_common_typed_contract_bridge import _parse,_preimage,_binding_shape
from tp1_common_orderless_continuation import (StageTargetRoot,NativeCancelSourceFixture,StageAttemptTerminalAudit,
    generic_cancel_row_is_source_proof,digest as common_digest)
from tp1_common_locked_continuation import _primitive
from us_tp1_native_cancel_fixture import (FakeBook,verify_book,exact_original,exact_terminal_cancel,dg,dump)
from trader.us.data_provider import normalize_us_order_status_row
from trader.us.utils.order_no import normalize_us_order_no

def hash_text(s):return sha256(s.encode()).hexdigest()
def fingerprint(x):return common_digest(_primitive(x))
def ident(raw):
    d=dict(raw);d["trade_date"]=date.fromisoformat(d["trade_date"])
    return SemanticActionIdentity(**d)
def obs(raw):
    d=dict(raw);d["broker_trade_date"]=date.fromisoformat(d["broker_trade_date"])
    d["execution_price"]=Decimal(d["execution_price"])
    return SettlementObservation(**d)
def source(raw):
    d=dict(raw)
    for k in ("source_kind","fixture_only","actual_source_authenticated"):d.pop(k)
    d["trade_date"]=date.fromisoformat(d["trade_date"]);d["observed_at"]=datetime.fromisoformat(d["observed_at"])
    d["applied_notional"]=Decimal(d["applied_notional"]);s=NativeCancelSourceFixture(**d)
    assert s.valid() and s.payload()==raw
    return s
def leg(raw):
    d=dict(raw);d["trade_date"]=date.fromisoformat(d["trade_date"])
    for k in ("event_observed_at","submitted_at","terminal_observed_at"):d[k]=datetime.fromisoformat(d[k])
    d["cumulative_notional"]=Decimal(d["cumulative_notional"]);d["cancel"]=source(d["cancel"])
    l=StageAttemptTerminalAudit(**d);assert l.payload()==raw;return l
def book(raw,digest):
    d=_parse(raw);rows=[x for p in d["pages"] for x in p["response"]["output"]]
    b=FakeBook(scope,datetime.fromisoformat(d["observed_at"]),raw,digest,d["query"]["query_id"],len(d["pages"]),
        tuple(normalize_us_order_status_row(r) for r in rows))
    assert verify_book(b) is not None
    return b
def proof(cls,row,identity):
    b=_parse(row["payload"])
    p=cls(scope,identity,b["event_id"],b["event_digest"],row["attempt_id"],b["client_key"],b["qty"],row["payload"],row["proof_digest"])
    assert p.valid() and row["market"]=="US" and row["account"]==identity.account_id and row["cycle"]==identity.lifecycle_id and row["stage"]=="TP1"
    return p,b
def receipt_observation(rr,identity,symbol,attempt,state):
    b=rr["body"]
    assert rr["state"]==state and rr["attempt_id"]==attempt and rr["market"]=="US" and rr["account"]==identity.account_id and rr["symbol"]==symbol
    assert ident(b["identity"])==identity and b["attempt_id"]==attempt and b["symbol"]==symbol and receipt_digest(b)==rr["digest"]
    ob=obs(b["observation"])
    assert (ob.market,ob.env,ob.account_scope,ob.trading_epoch_id,ob.strategy_owner,ob.position_cycle_id,ob.broker_trade_date,ob.currency,ob.exchange)==(
        identity.market,identity.env,identity.account_id,identity.trading_epoch_id,identity.strategy_owner,identity.lifecycle_id,identity.trade_date,"USD","NASD")
    assert ob.execution_qty is None and ob.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and ob.execution_price>0
    return ob
# No mutable gateway, source verifier or order method. All SQL on one READ ONLY
# snapshot of the existing committed scratch catalog. No authority is constructed.
engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated",poolclass=NullPool)
try:
    g=IsolatedReservationGateway(engine);cash=IsolatedBuyCashGate(g);inbox=IsolatedDurableDecisionInbox(engine)
    sell=IsolatedDecisionReservationHandoff(inbox,g);buy=IsolatedBuyDecisionHandoff(inbox,cash)
    assert g._us_standard_tp1_fixture is None
    meta=sa.MetaData()
    en=sa.Table("cc_v4_fixture_native_buy_enrollment",meta,
        *[sa.Column(n,sa.String,primary_key=True) for n in ("market","account","owner","cycle")],
        sa.Column("attempt_id",sa.String),sa.Column("contract_sha",sa.String),sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    target=sa.Table("cc_v4_fixture_tp1_target",meta,
        *[sa.Column(n,sa.String,primary_key=True) for n in ("market","account","owner","cycle","stage")],
        sa.Column("symbol",sa.String),sa.Column("contract_sha",sa.String),sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    rawtable=sa.Table("cc_v4_fixture_us_tp1_cancel_raw_source",meta,
        sa.Column("attempt",sa.String,primary_key=True),sa.Column("kind",sa.String,primary_key=True),
        sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    with engine.connect() as c:
        c.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        dbname,user,version,ro=c.exec_driver_sql("SELECT current_database(),current_user,current_setting('server_version_num'),current_setting('transaction_read_only')").one()
        assert (dbname,user,ro)==("cc_v4_isolated","postgres","on") and version.startswith("16")
        def one(t,**k):return c.execute(sa.select(t).where(g._where(t,k))).mappings().one()
        def bounded(t,where=()):
            rows=c.execute(sa.select(t).where(*where).limit(65)).mappings().all()
            assert len(rows)<65;return [dict(r) for r in rows]
        rr3=one(g.receipts,digest=args["pending_digest"]);i=ident(rr3["body"]["identity"]);sym=rr3["symbol"]
        assert i.market=="US" and i.env=="practice" and i.account_id==hash_text(scope.account)
        assert i.trading_epoch_id==scope.epoch and i.trade_date==scope.trading_date and i.strategy_owner=="US_STANDARD"
        roots=dict(market="US",account=i.account_id,owner=i.strategy_owner,cycle=i.lifecycle_id)
        stage3=rr3["attempt_id"]
        m3=one(g.us_standard_tp1_third_proofs,attempt_id=stage3);p3,b3=proof(USStandardTP1ThirdProof,m3,i)
        assert m3["ordinal"]==3 and m3["prior_chain_digest"]==b3["terminal_chain_digest"]
        l1=leg(b3["prior_first"]);l2=leg(b3["prior_second"])
        m1=one(g.us_standard_tp1_proofs,attempt_id=l1.attempt_id);p1,b1=proof(USStandardTP1Proof,m1,i)
        m2=one(g.us_standard_tp1_second_proofs,attempt_id=l2.attempt_id);p2,b2=proof(USStandardTP1SecondProof,m2,i)
        assert m2["ordinal"]==2 and m2["prior_chain_digest"]==b2["terminal_chain_digest"] and b2["first_partial_fixture"] is True
        assert p1.digest==b3["first_proof_digest"] and p2.digest==b3["second_proof_digest"]
        assert b2["prior_leg"]==l1.payload() and args["historical_digest"]==l2.receipt_digest
        er=one(en,**roots);e=_parse(er["body"]);bind=_parse(e["envelope"])
        tr=one(target,**roots,stage="TP1");tb=_parse(tr["body"])
        assert dump(e)==er["body"] and hash_text(er["body"])==er["digest"]==b3["original_buy_enrollment"]
        assert dump(bind)==e["envelope"] and dg(bind)==e["market_binding_digest"] and e["typed_fixture"] is True
        assert e["contract_sha"]==er["contract_sha"]==bind["candidate_sha"]==tb["contract_sha"]==b3["candidate_sha"]
        assert dump(tb)==tr["body"] and hash_text(tr["body"])==tr["digest"]==b3["target_digest"]
        base=bind["base_payload"];rp=bind["candidate_payload"];rs=ReviewScope(**rp["scope"])
        rev=ReviewContract(json.dumps(rp,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),bind["candidate_sha"])
        assert verify_us_entry_exit_contract(base) and verify_review(rev,base_contract=base,scope=rs) is not None
        assert base["sha256"]==bind["legacy_sha"]==b3["legacy_sha"]
        ei=e["identity"];bi=SemanticActionIdentity(env=ei["env"],market=ei["market"],account_id=ei["account"],trading_epoch_id=ei["epoch"],strategy_owner=ei["owner"],lifecycle_id=ei["cycle"],action=ei["action"],action_instance=ei["action_instance"],trade_date=date.fromisoformat(ei["trade_date"]))
        assert bi.action_key==ei["action_key"]
        ba=e["attempt_id"];bc=e["client_key"]
        assert (bi.account_id,bi.trading_epoch_id,bi.lifecycle_id,bi.strategy_owner,bi.action)==(i.account_id,i.trading_epoch_id,i.lifecycle_id,i.strategy_owner,"ENTRY")
        assert ba==er["attempt_id"]==b3["original_buy_attempt"] and bc==b3["original_buy_client"] and bi.action_key==b3["original_buy_action"]
        bev=one(inbox.events,identity=e["bar_event_id"]);bo=one(buy.outcomes,attempt_id=ba)
        item=decode(bev["payload"],bev["digest"]);assert item.event.scope==scope and item.event.symbol==sym and item.lane is Lane.ENTRY
        assert item.event.clock_source is ClockSource.NATIVE_EXCHANGE and item.event.kind is EventKind.MINUTE_COMPLETED
        assert event_identity(item)==bev["identity"]==e["bar_event_id"]==bo["identity"] and encode(item)[1]==bev["digest"]==e["bar_event_digest"]==bo["digest"]
        assert bev["state"]=="DONE" and bo["action_key"]==bi.action_key and bo["client_key"]==bc
        assert (item.event.source_at.isoformat(),item.event.observed_at.isoformat())==(e["bar_source_at"],e["bar_observed_at"])
        raw=e["native_evidence_preimage"];data=_parse(raw);q=QuoteSnapshot(_load_event(data[2]),Decimal(data[3]),Decimal(data[4]),Decimal(data[5]))
        when=datetime.fromisoformat(data[6]);age=timedelta(microseconds=e["actual_max_quote_age_us"])
        _preimage(raw,market="US",event_digest=bev["digest"],quote=q,style=data[7],now=when,max_quote_age=age,native_digest=e["native_evidence"])
        assert q.event.scope==scope and q.event.symbol==sym and q.event.generation==e["buy_quote_generation"] and q.event.sequence==e["buy_quote_sequence"]
        assert q.event.source_id==e["quote_source_id"]=="US_WS_COLLECTOR" and q.event.clock_source.value==e["buy_quote_clock"]
        assert (q.event.source_at.isoformat(),q.event.observed_at.isoformat(),str(q.bid),str(q.ask),when.isoformat(),data[7])==(
            e["buy_quote_source_at"],e["buy_quote_observed_at"],e["buy_quote_bid"],e["buy_quote_ask"],e["buy_decision_at"],e["style"])
        assert e["native_evidence"]==bo["native_evidence"] and e["historical_verified_quote_owner"] is True
        _binding_shape(bind,ident=bi,symbol=sym,style=e["style"],bar_digest=bev["digest"],now=when,native_kr_proof=None)
        # Historical claim only, not an independently verified WS owner.
        old=evaluate_us_entry_advisory(item,quote=q,now=when,style=data[7],prep=data[8],thresholds=data[9],
            verified_quote_owner=e["historical_verified_quote_owner"],max_quote_age=age)
        assert old==data[12] and old["state"]=="READY" and old["broker_authorized"] is False
        mb=_parse(bind["market_envelope_json"])
        assert mb["native_evidence"]==e["native_evidence"] and mb["native_quote_digest"]==hash_text(_dump([_event(q.event),str(q.last),str(q.bid),str(q.ask)]))
        assert mb["bar_event_id"]==bev["identity"] and mb["bar_event_digest"]==bev["digest"] and mb["action_key"]==bi.action_key
        assert mb["attempt_id"]==ba and mb["client_order_key"]==bc and mb["qty"]==e["requested_qty"]==4
        # Exact prospectively retained owner/raw source only. No activation.
        assert "historical_native_wire" in bind and "historical_source" in tb and "native_owner_digest" in mb
        facade=SimpleNamespace(_gateway=g,_cash_gate=cash,_inbox=inbox,_buy=buy,_sell=sell)
        historical=read_typed_enrollment(c,runtime=facade,enrollment_table=en,identity=bi,symbol=sym,
             receipt_digest=b3["original_buy_receipt"],verify_historical_adapter=lambda saved,ctx:verify_buy(saved,ctx))
        assert historical.status=="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY" and historical.order_authorized is False
        assert historical.context.quote==q and historical.candidate_sha==bind["candidate_sha"] and historical.enrollment_digest==er["digest"]
        rootproof=StageTargetRoot(i,sym,tr["body"],tr["digest"],bind["candidate_sha"],bind["legacy_sha"],b1["kind"],
            er["digest"],b3["original_buy_receipt"],tb["target_qty"],tb["holding"],tb["event_id"],tb["event_digest"],datetime.fromisoformat(tb["observed_at"]))
        assert rootproof.valid() and (rootproof.target_qty,rootproof.initial_holding)==(3,4)
        projection_body=dict(key=dict(**roots,stage="TP1"),symbol=sym,contract_sha=bind["candidate_sha"],legacy_sha=bind["legacy_sha"],
            fixture_only=True,mode=bind["mode"],buy_epoch=bi.trading_epoch_id,buy_date=bi.trade_date.isoformat(),fixture_buy_event_digest=e["bar_event_digest"],
            typed_native_enrollment_digest=er["digest"],terminal_buy_receipt_digest=b3["original_buy_receipt"])
        assert dg(projection_body)==tb["enrollment_digest"]
        assert l1.valid(rootproof) and l2._valid_expected_kind(rootproof,b2["kind"])
        assert l1.terminal_chain_digest(rootproof)==l2.previous_terminal_chain_digest==b2["terminal_chain_digest"]
        assert l2.terminal_chain_digest(rootproof)==b3["terminal_chain_digest"]
        fe=one(inbox.events,identity=rootproof.first_event_id);fi=decode(fe["payload"],fe["digest"])
        assert fe["state"]=="NO_ORDER" and fe["no_order_reason"]=="US_NATIVE_PROTECTION_HOLD" and fe["token"] is None and fe["term"] is None
        assert fe["digest"]==rootproof.first_event_digest and event_identity(fi)==fe["identity"] and fi.event.scope==scope and fi.event.symbol==sym
        assert fi.event.clock_source is ClockSource.NATIVE_EXCHANGE and fi.event.kind is EventKind.QUOTE and fi.lane is Lane.PB1_PROTECTION
        assert fi.event.source_at.isoformat()==tb["source_at"] and fi.event.observed_at.isoformat()==tb["observed_at"] and fi.quote.bid==Decimal(tb["decision_price"])
        refresh=one(cash.cash_refreshes,attempt_id=ba)
        assert tuple(fingerprint(dict(x)) for x in (tr,er,refresh,fe))==tuple(b3[k] for k in (
            "original_target_row_digest","original_enrollment_row_digest","original_buy_cash_refresh_digest","original_first_event_row_digest"))
        brr=one(g.receipts,digest=b3["original_buy_receipt"]);bob=receipt_observation(brr,bi,sym,ba,"APPLIED")
        back=one(g.ack_bindings,attempt_id=ba)
        assert (bob.client_order_key,bob.side,bob.requested_qty,bob.cumulative_qty)==(bc,"BUY",4,4)
        assert back["client_key"]==bc and back["side"]=="BUY" and back["broker_order_no"]==bob.broker_order_no and receipt_ack_matches(back,bob)
        bap=one(applications,settlement_key=canonical_settlement_key(bob));bee=one(settlement_evidence,evidence_id=_evidence_id(bob))
        assert (bap["requested_qty"],bap["applied_qty"],bap["priced_qty"],bap["applied_notional"],bap["last_evidence_id"])==(4,4,4,bob.execution_price*4,bee["evidence_id"])
        # Full prospective historical source is independently reproduced;
        # arithmetic check is also retained separately for comparison.
        assert validate_target(tb,original_item=fi,enrollment=historical)
        td=open_seal(tb["historical_source"],"US_HISTORICAL_FIRST_TARGET_FIXTURE_V1");prior_feature=verify_daily(td["prior_daily"])
        assert prior_feature.feature.digest==prior_feature.expected_digest
        ce=_parse(tb["classifier_evidence"]);daily=ce["previous_session"]
        assert hash_text(tb["classifier_evidence"])==tb["classifier_digest"] and daily is not None
        assert "evidence_digest" in daily and "request_body" not in daily and "response_body" not in daily
        # Direct retained arithmetic independently checked, no summary-derived source.
        h,l,cl=(Decimal(daily[k]) for k in ("high","low","close"));mark=fi.quote.bid;entry=bob.execution_price
        assert 0<l<=cl<=h and 4*(cl-l)>=3*(h-l) and 100*(mark-entry)>=3*entry and 25*(mark-entry)<entry
        assert ce["selected_style"]=="PULLBACK" and ce["selected"] is True and ce["entry_price"]==str(entry)
        assert ce["first_decision_price"]==str(mark) and ce["target_qty"]==3*tb["holding"]//4==tb["target_qty"]==3
        assert ce["first_event_id"]==fe["identity"] and ce["first_event_digest"]==fe["digest"] and ce["candidate_contract_sha"]==rev.digest
        assert ce["scope"]==rs.payload() and ce["reason"]==tb["reason"]=="PULLBACK_TOP_QUARTILE_BELOW_4"
        assert datetime.fromisoformat(daily["expected_close"])<=datetime.fromisoformat(daily["known_at"])<=datetime.fromisoformat(ce["first_decision_at"])
        # Exact one already-applied native receipt/economics for each prior leg.
        def economics(o,ap,ee,state):
            f=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
            assert all(ap[k]==ee[k]==getattr(o,k) for k in f)
            key=canonical_settlement_key(o);eid=_evidence_id(o)
            assert (ap["settlement_key"],ee["settlement_key"],ee["evidence_id"],ap["last_evidence_id"])==(key,key,eid,eid)
            assert (ap["requested_qty"],ap["applied_qty"],ap["priced_qty"],ap["applied_notional"])==(o.requested_qty,o.cumulative_qty,o.cumulative_qty,o.execution_price*o.cumulative_qty)
            assert (ap["price_status"],ap["settlement_status"])==("CONFIRMED",state)
            assert ee["confirmed_cumulative_qty"]==o.cumulative_qty and ee["execution_price"]==o.execution_price and ee["execution_qty"] is None
            assert ee["evidence_digest"]==o.evidence_digest and ee["evidence_type"]==o.evidence_type and ee["broker_order_no"]==o.broker_order_no
        economics(bob,bap,bee,"SETTLED")
        known_orders={normalize_us_order_no(bob.broker_order_no)}
        all_ids=[ba,l1.attempt_id,l2.attempt_id];all_clients=[bc,l1.client_key,l2.client_key]
        for ll,p,marker,part_kind,cancel_kind in (
            (l1,p1,m1,"PARTIAL_BOOK","CANCEL_SOURCE"),(l2,p2,m2,"SECOND_BOOK","SECOND_CANCEL_SOURCE")):
            assert p.digest==ll.stage_proof_digest and p.client_key==ll.client_key and p.qty==ll.requested_qty
            lr=one(g.receipts,digest=ll.receipt_digest);o=receipt_observation(lr,i,sym,ll.attempt_id,"APPLIED")
            assert (o.side,o.client_order_key,o.broker_order_no,o.requested_qty,o.cumulative_qty,o.execution_price)==(
                "SELL",ll.client_key,ll.broker_order_no,ll.requested_qty,ll.filled_qty,ll.cumulative_notional/ll.filled_qty)
            t=one(g.attempts,attempt_id=ll.attempt_id);r=one(g.reservations,attempt_id=ll.attempt_id)
            ack=one(g.ack_bindings,attempt_id=ll.attempt_id);j=one(g.dispatch_journal,attempt_id=ll.attempt_id);cc=one(g.cancel_proofs,attempt_id=ll.attempt_id)
            event=one(inbox.events,identity=p.event_id);out=one(sell.outcomes,attempt_id=ll.attempt_id)
            x=decode(event["payload"],event["digest"])
            assert event["state"]=="DONE" and event_identity(x)==p.event_id==ll.event_id and encode(x)[1]==ll.event_digest==p.event_digest==out["digest"]
            assert x.event.scope==scope and x.event.symbol==sym and x.event.clock_source is ClockSource.NATIVE_EXCHANGE and x.event.observed_at==ll.event_observed_at
            assert out["identity"]==p.event_id and out["action_key"]==i.action_key and out["qty"]==ll.requested_qty and out["client_key"]==ll.client_key
            assert (t["action_key"],t["attempt_no"],t["attempt_state"],t["requested_qty"],t["cumulative_filled_qty"],t["authoritative"])==(
                i.action_key,ll.ordinal,"CANCELLED_PARTIAL_FILL",ll.requested_qty,ll.filled_qty,True)
            assert (r["action_key"],r["market"],r["account"],r["symbol"],r["client_key"],r["requested"],r["filled"],r["terminal"])==(
                i.action_key,"US",i.account_id,sym,ll.client_key,ll.requested_qty,ll.filled_qty,True)
            assert (ack["client_key"],ack["broker_order_no"],ack["side"],ack["proof_digest"],ack["market"],ack["account"],ack["symbol"],ack["trade_date"],ack["exchange"])==(ll.client_key,ll.broker_order_no,"SELL",ll.ack_digest,"US",i.account_id,sym,i.trade_date,"NASD")
            assert receipt_ack_matches(ack,o)
            assert j["action_key"]==i.action_key and dg(dict(j))==ll.journal_digest
            ap=one(applications,settlement_key=canonical_settlement_key(o));ee=one(settlement_evidence,evidence_id=_evidence_id(o))
            economics(o,ap,ee,"PARTIALLY_SETTLED")
            if ll.ordinal==1:
                ed=dg(dict(application={k:str(ap[k]) for k in ("settlement_key","requested_qty","applied_qty","applied_notional","priced_qty","price_status","settlement_status","last_evidence_id","client_order_key")},
                    evidence={k:str(ee[k]) for k in ("evidence_id","settlement_key","evidence_digest","broker_order_no","confirmed_cumulative_qty","execution_price")}))
            else:ed=fingerprint([dict(ap),dict(ee)])
            assert ed==ll.economic_proof_digest
            pr=one(rawtable,attempt=ll.attempt_id,kind=part_kind);cr=one(rawtable,attempt=ll.attempt_id,kind=cancel_kind)
            assert cr["body"]==dump(ll.cancel.payload()) and cr["digest"]==ll.cancel.sha256 and generic_cancel_row_is_source_proof(row=cc,source=ll.cancel)
            pb=book(pr["body"],pr["digest"]);cb=book(ll.cancel.raw_pages_json,ll.cancel.raw_pages_digest)
            part=exact_original(pb,symbol=sym,broker_order_no=ll.broker_order_no,requested=ll.requested_qty,filled=ll.filled_qty,open_qty=ll.cancel.cancelled,
                price=o.execution_price,submitted_at=ll.submitted_at,status="PARTIALLY_FILLED")
            terminal=exact_terminal_cancel(cb,symbol=sym,broker_order_no=ll.broker_order_no,cancel_order_no=ll.cancel.cancel_order_no,
                requested=ll.requested_qty,filled=ll.filled_qty,cancelled=ll.cancel.cancelled,price=o.execution_price,submitted_at=ll.submitted_at)
            assert part is not None and terminal is not None and ll.event_observed_at<=ll.submitted_at<pb.observed_at<cb.observed_at==ll.terminal_observed_at
            aid=ll.attempt_id
            if ll.ordinal==1:
                a_digest=dg(dict(kind="US_ORIGINAL_NATIVE_ACK_FAKE_BOOK_FIXTURE_V1",attempt_id=aid,client_key=ll.client_key,
                    action_key=i.action_key,broker_order_no=ll.broker_order_no,symbol=sym,side="SELL",exchange="NASD",
                    book_digest=pb.raw_pages_digest,raw=part["raw"],source_authenticated=False))
                e_digest=dg(dict(kind="US_ORIGINAL_NATIVE_PARTIAL_FAKE_BOOK_FIXTURE_V1",book=pb.raw_pages_digest,row=part["raw"],attempt_id=aid,client_key=ll.client_key))
            else:a_digest=e_digest=dg(dict(kind="US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1",attempt_id=aid,client_key=ll.client_key,book=pb.raw_pages_digest,raw=part["raw"]))
            assert a_digest==ack["proof_digest"] and e_digest==o.evidence_digest
            oldknown=set(known_orders);known_orders.add(normalize_us_order_no(ll.broker_order_no))
            expected_partial={normalize_us_order_no(ll.broker_order_no)} if ll.ordinal==1 else known_orders
            assert len(known_orders)==len(oldknown)+1 and len(verify_book(pb))==len(expected_partial) and {r["canonical_order_no"] for r in verify_book(pb)}==expected_partial
            known_orders.add(normalize_us_order_no(ll.cancel.cancel_order_no))
            assert len(known_orders)==len(oldknown)+2 and len(verify_book(cb))==len(known_orders) and {r["canonical_order_no"] for r in verify_book(cb)}==known_orders
            for candidate in (cb,) if ll.ordinal==1 else (pb,cb):
                rawbuy=next(r for r in verify_book(candidate) if r["canonical_order_no"]==normalize_us_order_no(bob.broker_order_no))
                assert rawbuy["side"]=="BUY" and rawbuy["symbol"]==sym and rawbuy["exchange"]=="NASD" and rawbuy["status"]=="FILLED"
                assert all(rawbuy[k] is True for k in ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
                assert (rawbuy["requested_qty"],rawbuy["filled_qty"],rawbuy["broker_open_qty"])==(4,4,0)
                assert Decimal(rawbuy["raw"]["ft_ccld_unpr3"])==Decimal(str(rawbuy["avg_price"]))==bob.execution_price
        # Actual immutable prior raw fingerprint from frozen proof, no callback
        # or inferred current source. Exact original writer proof body retained.
        original=[]
        for table in (g.attempts,g.ack_bindings,g.dispatch_journal,g.reservations,cash.reserved,buy.outcomes,sell.outcomes,g.cancel_proofs,g.receipts,g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs):
            rs2=bounded(table,(table.c.attempt_id.in_(all_ids),));original.append([table.name,sorted(rs2,key=lambda rr:_dump(_primitive(rr)))])
        for table in (applications,settlement_evidence):
            rs2=bounded(table,(table.c.client_order_key.in_(all_clients),));original.append([table.name,sorted(rs2,key=lambda rr:_dump(_primitive(rr)))])
        rr=bounded(rawtable,(rawtable.c.attempt.in_((l1.attempt_id,l2.attempt_id)),));assert len(rr)==4
        original.append([rawtable.name,sorted(rr,key=lambda rr:_dump(_primitive(rr)))])
        original.append([dict(one(g.actions,action_key=bi.action_key)),[dict(one(inbox.events,identity=x)) for x in (bo["identity"],l1.event_id,l2.event_id,fe["identity"])]])
        assert fingerprint(original)==b3["prior_raw_economics_fingerprint"]
        # Pending third native observation and durable linked outcome only.
        o3=receipt_observation(rr3,i,sym,stage3,"PENDING")
        assert (o3.side,o3.client_order_key,o3.requested_qty,o3.cumulative_qty)==("SELL",p3.client_key,1,1)
        t3=one(g.attempts,attempt_id=stage3);r3=one(g.reservations,attempt_id=stage3);a3=one(g.actions,action_key=i.action_key)
        ack3=one(g.ack_bindings,attempt_id=stage3);j3=one(g.dispatch_journal,attempt_id=stage3);out3=one(sell.outcomes,attempt_id=stage3)
        ev3=one(inbox.events,identity=p3.event_id);it3=decode(ev3["payload"],ev3["digest"])
        assert (t3["attempt_no"],t3["attempt_state"],t3["cumulative_filled_qty"],t3["authoritative"],t3["action_key"],t3["client_order_key"],t3["requested_qty"])==(3,"ACKED",0,True,i.action_key,p3.client_key,1)
        assert (r3["requested"],r3["filled"],r3["terminal"],r3["market"],r3["account"],r3["symbol"],r3["action_key"],r3["client_key"],r3["writer_term"],r3["native_economics_mode"])==(1,0,False,"US",i.account_id,sym,i.action_key,p3.client_key,b3["term"],None)
        assert (a3["target_qty"],a3["filled_qty_before_attempt"],a3["cumulative_filled_qty"],a3["remaining_target_qty"],a3["active_attempt_id"],a3["action_state"])==(3,2,2,1,stage3,"IN_FLIGHT")
        assert (a3["env"],a3["market"],a3["account_id"],a3["trading_epoch_id"],a3["strategy_owner"],a3["lifecycle_id"],a3["action"],a3["action_instance"],a3["trade_date"])==(i.env,i.market,i.account_id,i.trading_epoch_id,i.strategy_owner,i.lifecycle_id,i.action,i.action_instance,i.trade_date)
        assert ev3["state"]=="DONE" and ev3["token"] is None and ev3["term"] is None and ev3["symbol"]==sym and event_identity(it3)==p3.event_id==out3["identity"] and encode(it3)[1]==p3.event_digest==out3["digest"]
        assert it3.event.scope==scope and it3.event.symbol==sym and it3.event.clock_source is ClockSource.NATIVE_EXCHANGE and it3.event.kind is EventKind.QUOTE and it3.lane is Lane.PB1_PROTECTION
        assert it3.event.observed_at.isoformat()==b3["event_observed_at"] and it3.event.generation==b3["source_generation"] and it3.event.sequence==b3["source_sequence"]
        assert str(it3.quote.bid)==b3["current_bid"] and str(it3.quote.ask)==b3["current_ask"]
        assert (ack3["proof_digest"],ack3["broker_order_no"],ack3["client_key"],ack3["market"],ack3["account"],ack3["symbol"],ack3["trade_date"],ack3["exchange"],ack3["side"])==(
            o3.evidence_digest,o3.broker_order_no,p3.client_key,"US",i.account_id,sym,i.trade_date,"NASD","SELL") and receipt_ack_matches(ack3,o3)
        assert (j3["action_key"],j3["writer_term"],j3["snapshot_id"],j3["kr_native_intent"])==(i.action_key,b3["term"],b3["snapshot_id"],None)
        assert j3["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED") and type(j3["token_digest"]) is str and len(j3["token_digest"])==64 and all(ch in "0123456789abcdef" for ch in j3["token_digest"])
        assert (out3["action_key"],out3["attempt_id"],out3["client_key"],out3["qty"],out3["native_quote_deadline"])==(i.action_key,stage3,p3.client_key,1,p3.deadline.isoformat())
        assert out3["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(p3.event_id,p3.event_digest,i.action_key,stage3,p3.deadline.isoformat())
        raw3=one(rawtable,attempt=stage3,kind="THIRD_BOOK");bk3=book(raw3["body"],raw3["digest"])
        last=next(x for x in verify_book(bk3) if x["canonical_order_no"]==normalize_us_order_no(o3.broker_order_no))
        at3=datetime.fromisoformat(last["submitted_at_utc"])
        assert l2.terminal_observed_at<it3.event.observed_at<=at3<bk3.observed_at
        assert exact_original(bk3,symbol=sym,broker_order_no=o3.broker_order_no,requested=1,filled=1,open_qty=0,
            price=o3.execution_price,submitted_at=at3,status="FILLED") is not None
        assert dg(dict(kind="US_ORIGINAL_NATIVE_THIRD_FULL_FAKE_BOOK_V1",attempt_id=stage3,client_key=p3.client_key,
            book=bk3.raw_pages_digest,raw=last["raw"]))==o3.evidence_digest
        known_orders.add(normalize_us_order_no(o3.broker_order_no))
        assert len(known_orders)==len(verify_book(bk3))==6 and {r["canonical_order_no"] for r in verify_book(bk3)}==known_orders
        br=next(r for r in verify_book(bk3) if r["canonical_order_no"]==normalize_us_order_no(bob.broker_order_no))
        assert br["normalization_result"]=="normalized" and br["broker_operation"]=="ORDER" and br["side"]=="BUY" and br["symbol"]==sym and br["exchange"]=="NASD" and br["status"]=="FILLED"
        assert all(br[k] is True for k in ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
        assert (br["requested_qty"],br["filled_qty"],br["broker_open_qty"])==(4,4,0) and br["us_trade_date"]==bi.trade_date.isoformat()
        assert Decimal(br["raw"]["ft_ccld_unpr3"])==Decimal(str(br["avg_price"]))==bob.execution_price and Decimal(br["raw"]["ft_ccld_unpr3"])*4==bap["applied_notional"]
        for ll in (l1,l2):
            assert exact_terminal_cancel(bk3,symbol=sym,broker_order_no=ll.broker_order_no,cancel_order_no=ll.cancel.cancel_order_no,
                requested=ll.requested_qty,filled=ll.filled_qty,cancelled=ll.cancel.cancelled,price=ll.cumulative_notional/ll.filled_qty,submitted_at=ll.submitted_at) is not None
        assert len(bounded(g.us_standard_tp1_proofs))==len(bounded(g.us_standard_tp1_second_proofs))==len(bounded(g.us_standard_tp1_third_proofs))==1
        assert not c.execute(sa.select(applications.c.settlement_key).where(applications.c.settlement_key==canonical_settlement_key(o3))).first()
        assert not c.execute(sa.select(settlement_evidence.c.evidence_id).where(settlement_evidence.c.evidence_id==_evidence_id(o3))).first()
        assert len(bounded(rawtable))==5 and not c.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.state=="CONFLICT")).first()
        assert c.exec_driver_sql("SELECT current_setting('transaction_read_only')").scalar_one()=="on"
        # Cold reconstructed all actual stage historical redacted contexts,
        # not the original full context/token digest or current authority.
        for ordinal,data,p in ((1,b1,p1),(2,b2,p2),(3,b3,p3)):
            ee=one(inbox.events,identity=p.event_id);it=decode(ee["payload"],ee["digest"])
            assert validate_stage(data,item=it,enrollment=historical,ordinal=ordinal,prior=prior_feature)
        checks=0
        d=open_seal(bind["historical_native_wire"],"US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1")
        for field,value in (("owner_id",d["owner_id"]+"-other"),("trade_frame",d["trade_frame"].replace("HDFSCNT0","HDFSCNTX",1))):
            altered=deepcopy(d);altered[field]=value
            bad=deepcopy(bind);bad["historical_native_wire"]=seal("US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1",altered)
            assert not verify_buy(bad,historical.context);checks+=1
        bad=deepcopy(tb);bad.pop("historical_source")
        assert not validate_target(bad,original_item=fi,enrollment=historical);checks+=1
        for kind in ("risk","runner"):
            altered=deepcopy(td);altered[kind][{"risk":"verified_native_risk_row","runner":"high_verified"}[kind]]=False
            bad=deepcopy(tb);bad["historical_source"]=seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",altered)
            assert not validate_target(bad,original_item=fi,enrollment=historical);checks+=1
        dd=open_seal(td["prior_daily"],"US_HISTORICAL_PRIOR_CAPTURE_FIXTURE_V1")
        pp=dd["pages"][0];raw=_parse(pp.response_body);raw["output2"][0]["clos"]="111.11"
        new=replace(pp,response_body=json.dumps(raw,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),digest="")
        new=replace(new,digest=new.computed_digest());dd["pages"]=(new,)+dd["pages"][1:]
        dd["page_digests"]=tuple(p.digest for p in dd["pages"])
        changed=deepcopy(td);changed["prior_daily"]=seal("US_HISTORICAL_PRIOR_CAPTURE_FIXTURE_V1",dd)
        bad=deepcopy(tb);bad["historical_source"]=seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",changed)
        assert not validate_target(bad,original_item=fi,enrollment=historical);checks+=1
        st=open_seal(b3["historical_source"],"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1");st["risk"]["verified_native_risk_row"]=False
        bad=deepcopy(b3);bad["historical_source"]=seal("US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1",st)
        try:validate_stage(bad,item=it3,enrollment=historical,ordinal=3,prior=prior_feature)
        except ValueError:checks+=1
        else:raise AssertionError("corrupt retained historical stage must deny")
        altered=deepcopy(td);wire=open_seal(altered["wire"],"US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1");wire["owner_id"]+="-other"
        altered["wire"]=seal("US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1",wire);bad=deepcopy(tb)
        bad["historical_source"]=seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",altered)
        assert not validate_target(bad,original_item=fi,enrollment=historical);checks+=1
        st=open_seal(b3["historical_source"],"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1")
        wire=open_seal(st["wire"],"US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1");wire["term"]+=1
        st["wire"]=seal("US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1",wire);bad=deepcopy(b3)
        bad["historical_source"]=seal("US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1",st)
        try:validate_stage(bad,item=it3,enrollment=historical,ordinal=3,prior=prior_feature)
        except ValueError:checks+=1
        else:raise AssertionError("coherently changed historical owner term must deny")
        for kind in ("active","roster"):
            changed=deepcopy(td)
            if kind=="active":changed["poll"]["active_token"]="f"*32
            else:
                rows=changed["poll"]["verified_roster"]["rows"]
                idx=next(j for j,r in enumerate(rows) if r[0]==sym)
                rows[idx][1]+=1
            bad=deepcopy(tb);bad["historical_source"]=seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",changed)
            assert not validate_target(bad,original_item=fi,enrollment=historical);checks+=1
        assert checks==11
        # Never claim that any live source or receipt authority is restored.
        result=dict(independent_interpreter=True,read_only=True,retained_buy_timing_and_contract="PROVEN_FROM_RETAINED",
            retained_target_event_and_classifier_arithmetic="PROVEN_FROM_RETAINED_SUMMARY_ONLY",
            retained_cancel_pair_and_economics="PROVEN_FROM_RETAINED",
            retained_prior_raw_fingerprint="PROVEN_FROM_RETAINED",
            retained_pending_third_native_book_link="PROVEN_FROM_RETAINED",
            historical_buy_owner_raw="PROVEN_FROM_PROSPECTIVE_RETAINED",historical_target_daily_and_policy="PROVEN_FROM_PROSPECTIVE_RETAINED",
            historical_stage_contexts=3,retained_context_negatives=checks,
            source_authenticated=False,cold_reconstructed=False,order_authorized=False,stage_completed=False,actual_orders=0)
        print("US_TP1_COLD_PROSPECTIVE_HISTORY "+json.dumps(result,sort_keys=True,separators=(",",":")),flush=True)
finally:engine.dispose()
