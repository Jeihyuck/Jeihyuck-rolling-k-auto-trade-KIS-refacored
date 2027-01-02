"""Separate cold child: exact isolated terminal durable subset only.
Read-only PG/SQLite. No typed source recreation, order, stage or DB mutation.
"""
import os,sys,json
from pathlib import Path

PG=os.getenv("CC_V4_ISOLATED_PG")=="1"
def restricted(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:
        raise RuntimeError("External process/transport prohibited in cold child")
    if event in {"socket.connect","socket.connect_ex"}:
        if not (PG and isinstance(args[1],tuple) and args[1][:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated local PG permitted")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:
        raise RuntimeError("No external DNS")
sys.addaudithook(restricted)

import sqlalchemy as sa
from decimal import Decimal
from hashlib import sha256
from tp1_common_orderless_continuation import dump,digest,hash_text
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest,verify_native_kr_book_proof
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest

FIRST_TABLE="cc_v4_fixture_kr_selective_cancel_source"
SECOND_TABLE="cc_v4_fixture_kr_tp1_ordinal2_cancel_source"
THIRD_TABLE="cc_v4_fixture_kr_tp1_ordinal3_binding"
THIRD="fixture-kr-tp1-ordinal3"
THIRD_ODNO="0000000790"
FIXTURE_ACCOUNT=sha256("practice:fake:01".encode()).hexdigest()

def run():
    assert len(sys.argv)==2
    arg=sys.argv[1]
    if PG:
        assert arg=="--pg"
        engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    else:
        path=Path(arg).resolve(strict=True)
        assert path.is_file() and path.name=="gateway.sqlite"
        engine=sa.create_engine("sqlite:///file:"+str(path)+"?mode=ro&uri=true")
    try:
        with engine.connect() as c:
            if PG:
                c.exec_driver_sql("SET TRANSACTION READ ONLY")
                assert c.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on"
            else:
                c.exec_driver_sql("PRAGMA query_only=ON")
                assert c.exec_driver_sql("PRAGMA query_only").scalar_one()==1
            md=sa.MetaData()
            def table(name):return sa.Table(name,md,autoload_with=c)
            receipt=table("cc_v4_iso_fill_receipt");out=table("cc_v4_iso_advisory_reservation")
            ack=table("cc_v4_iso_ack");claim=table("cc_v4_iso_claim");attempt=table("cc_v4_iso_attempt")
            custody=table("cc_v4_iso_custody");app=table("settlement_applications")
            cancel=table("cc_v4_iso_cancel_proof");journal=table("cc_v4_iso_dispatch")
            retained=[]
            for name,expected_filled,expected_cancelled,expected_fill_rows,expected_cancel_rows in (
                (FIRST_TABLE,2,3,3,4),(SECOND_TABLE,1,2,5,6)):
                row=c.execute(sa.select(table(name))).mappings().one()
                b=json.loads(row["body"]);src=b["source"];cap=b["fill"]
                br=cap["book"];source_pages=json.loads(src["raw_pages_json"])
                assert row["body"]==dump(b) and row["digest"]==digest(b)
                assert b["source_digest"]==digest(src)==c.execute(sa.select(cancel.c.proof_digest).where(
                    cancel.c.attempt_id==row["attempt_id"])).scalar_one()
                assert src["filled"]==expected_filled and src["cancelled"]==expected_cancelled
                assert hash_text(src["raw_pages_json"])==src["raw_pages_digest"] and source_pages["complete"] is True
                assert len(source_pages["pages"])==1 and len(source_pages["pages"][0]["rows"])==expected_cancel_rows
                assert len(br["rows"])==expected_fill_rows and raw_rows_digest(tuple(br["rows"]))==br["digest"]
                assert br["verified"] is br["complete"] is True and "response" in cap["ack"] and "observed" in cap
                rr=c.execute(sa.select(receipt).where(receipt.c.digest==cap["receipt"])).mappings().one()
                assert rr["state"]=="APPLIED" and rr["market"]=="KR" and rr["account"]==FIXTURE_ACCOUNT and rr["symbol"]=="005930"
                assert rr["native_kr_book_proof"]["data"]["book_rows_sha256"]==br["digest"]
                assert verify_native_kr_book_proof(rr["native_kr_book_proof"],body=rr["body"])
                retained.append({"partial_rows":expected_fill_rows,"cancel_rows":expected_cancel_rows,
                                 "raw_ack":True,"terminal_clock":True})
            rr=c.execute(sa.select(receipt).where(receipt.c.attempt_id==THIRD)).mappings().one()
            o=c.execute(sa.select(out).where(out.c.attempt_id==THIRD)).mappings().one()
            a=c.execute(sa.select(ack).where(ack.c.attempt_id==THIRD)).mappings().one()
            j=c.execute(sa.select(journal).where(journal.c.attempt_id==THIRD)).mappings().one()
            binding=c.execute(sa.select(table(THIRD_TABLE))).mappings().one();b=json.loads(binding["body"])
            p=o["native_kr_proof"];rp=rr["native_kr_book_proof"];data=rp["data"]
            assert rr["state"]=="APPLIED" and rr["market"]=="KR" and rr["account"]==FIXTURE_ACCOUNT and rr["symbol"]=="005930"
            assert p["kind"]=="KR_PB1_NATIVE_SELECTIVE_TP1_FINAL_REMAINDER_FIXTURE_V1" and p["ordinal"]==3
            assert binding["attempt_id"]==THIRD and binding["body"]==dump(b) and binding["digest"]==digest(b)
            assert b["native_proof_digest"]==kr_proof_digest(p)==o["native_kr_proof_digest"]
            assert verify_native_kr_book_proof(rp,body=rr["body"])
            assert set(data)=={"stable","query_id","pages","book_rows_sha256"}
            assert data["stable"]["broker_order_no"]==THIRD_ODNO and data["stable"]["filled"]==2
            # A complete prior cutoff and digest of final book are not raw
            # current terminal book. Never reconstruct final row or clock.
            raw=p["cutoff"]["raw_pages_json"];prior=json.loads(raw)
            assert hash_text(raw)==p["cutoff"]["raw_pages_digest"] and len(prior["pages"][0]["rows"])==6
            assert all(row["odno"]!=THIRD_ODNO for row in prior["pages"][0]["rows"])
            assert "response" not in a and "raw_response" not in a and a["native_received_at"] and a["native_receipt_digest"]
            assert "kr_native_intent" in j and "submitted_at" in j["kr_native_intent"]
            assert not {"raw_pages_json","book","ack","terminal_observed_at","terminal_custody_snapshot_id","terminal_custody_revision"}&set(b)
            ar=c.execute(sa.select(claim).where(claim.c.action_key==p["action_key"])).mappings().one()
            tr=c.execute(sa.select(attempt).where(attempt.c.attempt_id==THIRD)).mappings().one()
            h=c.execute(sa.select(custody).where(custody.c.market=="KR",custody.c.account==FIXTURE_ACCOUNT,custody.c.symbol=="005930")).mappings().one()
            ev=c.execute(sa.select(app).where(app.c.client_order_key==p["client_key"],app.c.account_scope==FIXTURE_ACCOUNT)).mappings().one()
            assert (ar["target_qty"],ar["cumulative_filled_qty"],ar["remaining_target_qty"],ar["action_state"])==(5,5,0,"SATISFIED")
            assert (tr["attempt_state"],tr["cumulative_filled_qty"],h["holding"],h["orderable"],h["uncertain"])==("FILLED",2,0,0,False)
            assert (ev["applied_qty"],ev["applied_notional"])==(2,Decimal(52))
            print(json.dumps(dict(pid=os.getpid(),ppid=os.getppid(),dedicated_read_only=True,prior_retained=retained,
                third_prior_cutoff_rows=6,third_receipt_applied=True,third_book_digest_retained=True,
                third_raw_terminal_book_retained=False,third_raw_ack_response_retained=False,
                third_terminal_capture_clock_retained=False,third_terminal_capture_custody_retained=False,
                inspected_subset="exact native receipt/outcome/ACK/journal/claim/custody/application and exact typed binding/cancel sidecars; no external source",
                confirmed_stage_economics=5,fresh_holding=0,status="COLD_TYPED_TERMINAL_SOURCE_HOLD",
                reconstructed_from_digest=False,order_authorized=False,stage_authorized=False),sort_keys=True))
    finally:engine.dispose()

if __name__=="__main__":run()
