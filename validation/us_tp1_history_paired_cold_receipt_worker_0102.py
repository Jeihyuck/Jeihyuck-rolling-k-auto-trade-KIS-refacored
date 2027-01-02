"""Clean interpreter scratch-only prospective history reconstruction audit, never rehydrates authority."""
import sys,os,json,hashlib,importlib
from pathlib import Path
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256

root=Path(os.environ["SOURCE_ROOT"]).resolve()
assert Path(__file__).resolve()==root/"validation/us_tp1_history_paired_cold_receipt_worker_0102.py"
assert Path.cwd().resolve()==root and sys.flags.isolated==1 and len(sys.argv)==1
assert os.environ["CC_V4_ISOLATED_PG"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["KIS_HTTP_BLOCK"]=="1"
allowed={"PATH","HOME","TMPDIR","MPLCONFIGDIR","SOURCE_ROOT","CC_V4_ISOLATED_PG","ALLOW_REAL_ORDER","DRY_RUN",
         "DISABLE_REAL_TRADING","KIS_ENV","STRATEGY_ENV","KIS_HTTP_BLOCK","PYTHON_DOTENV_DISABLED","CC_V4_PROFILE_VARIANT"}
assert set(os.environ)<=allowed|{"LC_CTYPE"} and os.environ["CC_V4_PROFILE_VARIANT"] in ("A","B")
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
    ("trader.compact_core_v4.us_standard_tp1_native_fixture","trader/compact_core_v4/us_standard_tp1_native_fixture.py","fa2ab33c12a4f48f588b54db5001b94ed438bc1f"),
    ("trader.compact_core_v4.us_standard_tp1_second_fixture","trader/compact_core_v4/us_standard_tp1_second_fixture.py","3fe07a0713479d898aaa39577acc84c5a6b87f25"),
    ("trader.compact_core_v4.settlement_inbox","trader/compact_core_v4/settlement_inbox.py","5d58ae889efcb072d7ef76384d497351bc264827"),
    ("trader.compact_core_v4.us_standard_tp1_third_fixture","trader/compact_core_v4/us_standard_tp1_third_fixture.py","947597a8e3b9980985d26de4b832e97c208fd40e" if os.environ["CC_V4_PROFILE_VARIANT"]=="A" else "801e74589b7ffa0093f1e9705b2cb209ae287f74"),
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
    ("us_tp1_prospective_history_0102","validation/us_tp1_prospective_history_0102.py","2e30e4e048dff6032026c5890095dc7149c312e5"),
    ("trader.compact_core_v4.native_ws_ingress","trader/compact_core_v4/native_ws_ingress.py","656cc6e7a26c5b9ac72686868169a5198d788593"),
    ("trader.compact_core_v4.native_ws_trade","trader/compact_core_v4/native_ws_trade.py","05af8272235eb3b73dfd9c54faedb0362b13c134"),
    ("trader.compact_core_v4.us_tp1_prior_daily","trader/compact_core_v4/us_tp1_prior_daily.py","03e78f47595868ac3c5eda66ec5681275760ed75"),
    ("trader.compact_core_v4.us_tp1_native_target","trader/compact_core_v4/us_tp1_native_target.py","d56c64a2038116d324b3c06f1ca0132787afc028"),
    ("trader.compact_core_v4.native_quote_adapter","trader/compact_core_v4/native_quote_adapter.py","df8949c1cc0c2d082e5c012ac58fac103460e826"),
    ("trader.compact_core_v4.ws_owner","trader/compact_core_v4/ws_owner.py","34f93f10f7c820aec91a3a50b32fcd90ca64c097"),
    ("trader.compact_core_v4.holding_ownership","trader/compact_core_v4/holding_ownership.py","fc9b547b965a52d40567ba980c8d91f25e5b1b76"),
    ("trader.compact_core_v4.balance_custody_evidence","trader/compact_core_v4/balance_custody_evidence.py","e80df891861a8736694d08839093ad9cbed59114"),
    ("trader.compact_core_v4.recovery_sources","trader/compact_core_v4/recovery_sources.py","29ea0c9fb2c186e75fe160ce281a0f5c4c598871"),
    ("us_tp1_cold_history_receipt_0102","validation/us_tp1_cold_history_receipt_0102.py","3b4932166681424f45b20f1a5b921d761d8df01b"),
    ("trader.compact_core_v4.preio_fence","trader/compact_core_v4/preio_fence.py","14cf06a17075e688011a2189ed381b94905b4c9c"),
    ("trader.compact_core_v4.us_receipt_runtime","trader/compact_core_v4/us_receipt_runtime.py","766cfc4aa5aa5e3c0de89dabb4acdfa8588be66b"),
    ("tp1_common_terminal2_raw_prefix","validation/tp1_common_terminal2_raw_prefix.py","0a80dd9bc73853b8c533384af512427f30874ae7"),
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

from unittest.mock import patch
from dataclasses import replace
from time import perf_counter
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.decision_payload import _dump
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest
from trader.settlement.core import canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence as settlement_evidence
from tp1_common_locked_continuation import _primitive
from us_tp1_cold_history_receipt_0102 import (ColdSelectedUSReceiptValidator,MODE,hash_text,obs)
from us_tp1_prospective_history_0102 import open_seal,seal

engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated",poolclass=NullPool)
try:
    # Verify actual private scratch PostgreSQL before any original receipt DML.
    with engine.connect() as c:
        c.exec_driver_sql("SET TRANSACTION READ ONLY")
        row=c.exec_driver_sql("SELECT current_database(),current_user,current_setting('server_version_num'),current_setting('transaction_read_only')").one()
        assert row[0:2]==("cc_v4_isolated","postgres") and row[2].startswith("16") and row[3]=="on"
    g=IsolatedReservationGateway(engine);cash=IsolatedBuyCashGate(g);inbox=IsolatedDurableDecisionInbox(engine)
    sell=IsolatedDecisionReservationHandoff(inbox,g);buy=IsolatedBuyDecisionHandoff(inbox,cash)
    rt=IsolatedUSReceiptRuntime(scope=scope,gateway=g,cash_gate=cash,sell_outcomes=sell.outcomes,buy_outcomes=buy.outcomes,native_events=inbox.events)
    assert g._us_standard_tp1_fixture is None
    validator=ColdSelectedUSReceiptValidator(rt,inbox=inbox,buy_handoff=buy,sell_handoff=sell,mode=MODE,
        pending_digest=args["pending_digest"],previous_digest=args["historical_digest"])
    with engine.connect() as c:
        c.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        pre=validator.preflight(c)
    assert (pre.confirmed_prior,pre.target,pre.qty)==(2,3,1)
    identity=pre.identity;stage3=pre.attempt_id;symbol=pre.symbol;pending=pre.receipt_digest
    # Synthetic scratch-only complete snapshot. No account/record output.
    def snapshot():
        with engine.connect() as c:
            c.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            tables=sa.inspect(c).get_table_names(schema="public");assert 1<=len(tables)<=80
            out={}
            for name in sorted(tables):
                t=sa.Table(name,sa.MetaData(),schema="public",autoload_with=c)
                rows=[_primitive(dict(r)) for r in c.execute(sa.select(t).limit(2049)).mappings().all()]
                assert len(rows)<2049;out[name]=sorted(rows,key=_dump)
            return out
    def one(t,**kw):
        with engine.connect() as c:return dict(c.execute(sa.select(t).where(g._where(t,kw))).mappings().one())
    def replace_row(table,keys,changes):
        with engine.begin() as c:
            n=c.execute(table.update().where(g._where(table,keys)).values(**changes))
            assert n.rowcount==1
    def negatives(reason="US_STANDARD_TP1_THIRD_RECEIPT_PREFIX_UNPROVEN"):
        before=snapshot()
        try:rt.drain(pending)
        except SettlementConflict as exc:assert str(exc)==reason,str(exc)
        else:raise AssertionError("cold receipt should deny")
        assert snapshot()==before
    before=snapshot()
    page=rt.discover_pending(attempt_limit=4,receipt_limit=32)
    assert any(attempt.attempt_id==stage3 and any(rc.digest==pending for rc in attempt.receipts) for attempt in page.attempts)
    # Old source-loss remains fail-closed without the explicit receipt-only validator.
    negatives()
    assert rt.drain(pre.second_receipt)=="APPLIED" and snapshot()==before
    validator.attach()
    assert g._us_standard_tp1_fixture is None
    def order_denials():
        naked=g.claims.acquire(identity,attempt_id="cold-preview-naked",requested_qty=1,client_order_key="cold-preview-naked-client",fresh_validation=True)
        assert not naked.acquired and naked.reason=="typed_tp1_continuation_claim_required"
        res=g.reserve_sell(scope=scope,identity=identity,symbol=symbol,attempt_id=stage3,client_order_key=pre.proof.client_key,qty=1,
            writer_term=pre.term,custody_snapshot_id=pre.snapshot_id,verified_fresh_custody=True,_us_standard_tp1_proof=pre.proof)
        assert res.status=="US_STANDARD_TP1_NATIVE_PROOF_REQUIRED"
        f=IsolatedPreIOFence(g);p=f.arm(scope=scope,identity=identity,symbol=symbol,attempt_id=stage3,
            writer_term=pre.term,custody_snapshot_id=pre.snapshot_id,verified_fresh_quote=True)
        assert p is None
        transport=FakeTransport();assert f.dispatch_fake(p,transport,verified_fresh_quote=True)=="PERMIT_INVALID" and not transport.requests
    order_denials();assert snapshot()==before
    # Actual coherent persisted corruption, isolated scratch fixture only.
    marker=one(g.us_standard_tp1_third_proofs,attempt_id=stage3)
    broken=json.loads(marker["payload"]);broken.pop("historical_source");raw=_dump(broken)
    replace_row(g.us_standard_tp1_third_proofs,{"attempt_id":stage3},{"payload":raw,"proof_digest":hash_text(raw)})
    negatives();replace_row(g.us_standard_tp1_third_proofs,{"attempt_id":stage3},{"payload":marker["payload"],"proof_digest":marker["proof_digest"]})
    assert snapshot()==before
    # Existing native source body+digest coherent mutation must not be accepted
    # in the original receipt writer. Exact prior terminal chain remains.
    rawtable=sa.Table("cc_v4_fixture_us_tp1_cancel_raw_source",sa.MetaData(),sa.Column("attempt",sa.String,primary_key=True),
                  sa.Column("kind",sa.String,primary_key=True),sa.Column("body",sa.Text),sa.Column("digest",sa.String))
    second=one(g.receipts,digest=pre.second_receipt);akey={"attempt":second["attempt_id"],"kind":"SECOND_BOOK"}
    book=one(rawtable,**akey);changed=json.loads(book["body"]);changed["query"]["all_exchanges"]=False;raw=_dump(changed)
    replace_row(rawtable,akey,{"body":raw,"digest":hash_text(raw)})
    negatives();replace_row(rawtable,akey,{"body":book["body"],"digest":book["digest"]});assert snapshot()==before
    # Actual old native receipt ingress of a contradictory later cumulative.
    old=obs(second["body"]["observation"]);late=replace(old,cumulative_qty=2,evidence_digest=hash_text("prospective-cold-late-actual-fixture"))
    late_digest=rt.receive(identity=identity,symbol=symbol,attempt_id=second["attempt_id"],observation=late,authoritative_fill=True)
    assert late_digest!=pre.second_receipt and one(g.receipts,digest=late_digest)["state"]=="PENDING"
    negatives()
    # Remove ONLY the deliberately inserted adverse scratch row; no operator
    # recovery/data deletion. Restore exact pre-injection fixture state.
    with engine.begin() as c:
        assert c.execute(g.receipts.delete().where(g.receipts.c.digest==late_digest,g.receipts.c.state=="PENDING")).rowcount==1
    assert snapshot()==before
    o=pre.observation;appkey=canonical_settlement_key(o);eid=_evidence_id(o)
    fs=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")
    av={k:getattr(o,k) for k in fs}|dict(settlement_key=appkey,requested_qty=1,applied_qty=0,applied_notional=Decimal(0),priced_qty=0,
         price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
    ev={k:getattr(o,k) for k in fs}|dict(evidence_id=eid,settlement_key=appkey,broker_order_no=o.broker_order_no,confirmed_cumulative_qty=1,
         evidence_type=o.evidence_type,evidence_digest=o.evidence_digest,execution_price=o.execution_price,execution_qty=None)
    def actual_inserts(expected,reason=None):
        writes=[]
        def witness_write(conn,cursor,statement,params,ctx,executemany):
            st=getattr(getattr(ctx,"compiled",None),"statement",None);tab=getattr(st,"table",None)
            if getattr(st,"is_insert",False) is not True or (tab is not applications and tab is not settlement_evidence):return
            values=ctx.compiled_parameters
            if len(values)==1 and values[0].get("settlement_key")==appkey:
                if tab is settlement_evidence:assert values[0].get("evidence_id")==eid
                writes.append((conn,tab.name,cursor.rowcount))
        sa.event.listen(engine,"after_cursor_execute",witness_write)
        try:
            if reason is None:assert rt.drain(pending)=="APPLIED"
            else:negatives(reason)
        finally:sa.event.remove(engine,"after_cursor_execute",witness_write)
        assert [(z[1],z[2]) for z in writes]==expected and writes and all(z[0] is writes[0][0] for z in writes)
    with engine.begin() as c:c.execute(applications.insert().values(**av))
    actual_inserts([(applications.name,0),(settlement_evidence.name,1)],"US_STANDARD_TP1_THIRD_RECEIPT_PREFIX_UNPROVEN")
    with engine.begin() as c:c.execute(settlement_evidence.insert().values(**ev))
    actual_inserts([(applications.name,0)],"US_STANDARD_TP1_THIRD_RECEIPT_REPLAY_UNPROVEN")
    with engine.begin() as c:
        assert c.execute(settlement_evidence.delete().where(settlement_evidence.c.evidence_id==eid)).rowcount==1
        assert c.execute(applications.delete().where(applications.c.settlement_key==appkey)).rowcount==1
    assert snapshot()==before
    # Actual stage-wide mutation observed, then injected fault rolls back the
    # original transaction including app/evidence/reservation/cash/custody.
    original=g.claims.record_observation;trace=[]
    def abort_after_claim(*a,**kw):
        out=original(*a,**kw);trace.append((out.target_qty,out.cumulative_filled_qty,out.remaining_target_qty,out.action_state))
        raise RuntimeError("cold fixture fault after actual third claim observation")
    with patch.object(g.claims,"record_observation",side_effect=abort_after_claim):
        try:rt.drain(pending)
        except RuntimeError as exc:assert str(exc)=="cold fixture fault after actual third claim observation"
        else:raise AssertionError("actual post-claim fault not executed")
    assert trace==[(3,3,0,"SATISFIED")] and snapshot()==before
    phys=dict(market="US",account=identity.account_id,symbol=symbol);wk=dict(market="US",account=identity.account_id)
    old_cash=one(cash.cash,**wk);old_holding=one(g.custody,**phys)
    # Positive actual original cold receipt timing and SQL alone, excluding
    # prior child startup/read-only snapshot/adverse tests. No params/values.
    from collections import Counter
    from time import perf_counter_ns
    ops=Counter();ns=Counter();pending_cursors={}
    def cursor_before(conn,cursor,statement,params,context,executemany):
        st=getattr(getattr(context,"compiled",None),"statement",None)
        label=next((name for attr,name in (("is_select","SELECT"),("is_insert","INSERT"),("is_update","UPDATE"),("is_delete","DELETE")) if getattr(st,attr,False) is True),None)
        if label is None:
            label=statement.lstrip().split(None,1)[0].upper() if statement.strip() else "GENERIC"
            if label not in {"SELECT","INSERT","UPDATE","DELETE","WITH","SET","SHOW","BEGIN","COMMIT","ROLLBACK","SAVEPOINT","RELEASE"}:label="GENERIC"
        ops[label]+=1;assert id(context) not in pending_cursors
        pending_cursors[id(context)]=(label,perf_counter_ns())
    def cursor_after(conn,cursor,statement,params,context,executemany):
        label,started=pending_cursors.pop(id(context));ns[label]+=perf_counter_ns()-started
    sa.event.listen(engine,"before_cursor_execute",cursor_before);sa.event.listen(engine,"after_cursor_execute",cursor_after)
    try:
        start=perf_counter();actual_inserts([(applications.name,1),(settlement_evidence.name,1)]);receipt_ms=1000*(perf_counter()-start)
    finally:
        sa.event.remove(engine,"before_cursor_execute",cursor_before);sa.event.remove(engine,"after_cursor_execute",cursor_after)
    assert not pending_cursors and sum(ops.values())>0
    a=one(g.actions,action_key=identity.action_key);t=one(g.attempts,attempt_id=stage3);r=one(g.reservations,attempt_id=stage3)
    c=one(g.custody,**phys);ca=one(cash.cash,**wk);ap=one(applications,settlement_key=appkey);ee=one(settlement_evidence,evidence_id=eid)
    assert (a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"],a["action_state"])==(3,0,None,"SATISFIED")
    assert (t["attempt_no"],t["attempt_state"],t["cumulative_filled_qty"],r["filled"],r["terminal"])==(3,"FILLED",1,1,True)
    assert (c["holding"],c["orderable"],c["revision"],c["uncertain"])==(1,1,old_holding["revision"]+1,True)
    assert c["uncertain_reason"]=="FILL_REQUIRES_FRESH_CUSTODY"
    assert (ca["spendable_micros"],ca["revision"],ca["uncertain"])==(old_cash["spendable_micros"],old_cash["revision"]+1,True)
    assert (ap["applied_qty"],ap["priced_qty"],ap["applied_notional"],ap["settlement_status"],ap["last_evidence_id"])==(1,1,o.execution_price,"SETTLED",eid)
    assert (ee["confirmed_cumulative_qty"],ee["execution_price"],ee["execution_qty"])==(1,o.execution_price,None)
    assert one(g.receipts,digest=pending)["state"]=="APPLIED" and validator.trace==[(2,1),(2,1)]
    after=snapshot()
    # Exactly the original receipt transaction may mutate these eight selected
    # rows; every other row/table, including old economic/source/typed
    # histories, must be byte-for-byte equal under typed snapshot encoding.
    expected_delta={
        g.actions.name:({"action_key":identity.action_key},1),
        g.attempts.name:({"attempt_id":stage3},1),
        g.reservations.name:({"attempt_id":stage3},1),
        g.receipts.name:({"digest":pending},1),
        applications.name:({"settlement_key":appkey},0),
        settlement_evidence.name:({"evidence_id":eid},0),
        g.custody.name:(phys,1),
        cash.cash.name:(wk,1),
    }
    assert set(before)==set(after) and set(expected_delta)<=set(before)
    for name in before:
        if name not in expected_delta:
            assert before[name]==after[name],name
            continue
        key,old_count=expected_delta[name]
        def selected(row):return row[0]=="dict" and all(row[1].get(k)==_primitive(v) for k,v in key.items())
        old=[row for row in before[name] if selected(row)];new=[row for row in after[name] if selected(row)]
        assert len(old)==old_count and len(new)==1 and old!=new,name
        assert [row for row in before[name] if not selected(row)]==[row for row in after[name] if not selected(row)],name
    assert rt.drain(pending)=="APPLIED" and rt.drain(pre.first_receipt)=="APPLIED" and rt.drain(pre.second_receipt)=="APPLIED"
    order_denials();assert snapshot()==after
    print("US_TP1_COLD_RECEIPT_RECOVERY "+json.dumps(dict(independent_interpreter=True,prior_histories_proven=True,
        old_no_source_denied=True,missing_preimage_denied=True,coherent_native_source_denied=True,late_prior_debt_denied=True,
        app_only_denied=True,paired_replay_denied=True,after_claim_rollback=True,actual_original_atomic_applied=True,applied_once=True,
        retained_prior_receipts=True,exact_positive_delta_8_tables=True,original_insert_1_1=True,exact_stage_qty=3,local_custody=1,custody_uncertain=True,source_authenticated=False,
        current_owner_restored=False,full_old_token_reconstructed=False,direct_claim_reserve_arm_dispatch_denied=True,new_fake_orders=0,actual_orders=0,
        stage_completed=False,order_authorized=False,receipt_ms=receipt_ms,cold_sql_count=sum(ops.values()),cold_sql_cursor_ms=sum(ns.values())/1e6,cold_sql_by_op=dict(ops)),sort_keys=True,separators=(",",":")),flush=True)
finally:engine.dispose()
