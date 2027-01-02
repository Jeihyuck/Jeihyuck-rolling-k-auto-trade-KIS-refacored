"""True cold read-only prospective raw source audit, no rehydrated route."""
import os,sys,json
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal
from hashlib import sha256
PG=os.getenv("CC_V4_ISOLATED_PG")=="1"
def restricted(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:raise RuntimeError("No external process/transport")
    if event in {"socket.connect","socket.connect_ex"}:
        if not (PG and isinstance(args[1],tuple) and args[1][:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated local PG permitted")
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost"}:raise RuntimeError("No external DNS")
sys.addaudithook(restricted)
import sqlalchemy as sa
from tp1_common_orderless_continuation import dump,digest,hash_text
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,verify_original_ack
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,native_kr_book_proof,verify_native_kr_book_proof
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import canonical_settlement_key,_evidence_id

THIRD="fixture-kr-tp1-ordinal3"
CLIENT="fixture-kr-tp1-ordinal3-client"
ODNO="0000000790"
ACCOUNT=sha256("practice:fake:01".encode()).hexdigest()
PHASES=("ADMISSION","ACK","PENDING","TERMINAL")
DOMAIN="KR_ORDINAL3_PROSPECTIVE_RAW_SOURCE_FIXTURE_V1"

def read():
    assert len(sys.argv)==2
    if PG:
        assert sys.argv[1]=="--pg"
        engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    else:
        p=Path(sys.argv[1]).resolve(strict=True);assert p.is_file() and p.name=="gateway.sqlite"
        engine=sa.create_engine("sqlite:///file:"+str(p)+"?mode=ro&uri=true")
    try:
        with engine.connect() as c:
            if PG:
                c.exec_driver_sql("SET TRANSACTION READ ONLY");assert c.exec_driver_sql("SHOW transaction_read_only").scalar_one()=="on"
            else:
                c.exec_driver_sql("PRAGMA query_only=ON");assert c.exec_driver_sql("PRAGMA query_only").scalar_one()==1
            md=sa.MetaData()
            def table(n):return sa.Table(n,md,autoload_with=c)
            source=table("cc_v4_fixture_kr_tp1_ordinal3_raw_source")
            rows=c.execute(sa.select(source)).mappings().all()
            assert len(rows)==4 and set(r["phase"] for r in rows)==set(PHASES) and all(r["attempt_id"]==THIRD for r in rows)
            by={r["phase"]:r for r in rows};body=[];prev=None;clock=None
            for phase in PHASES:
                r=by[phase];x=json.loads(r["body"]);when=datetime.fromisoformat(x["captured_at"])
                assert r["body"]==dump(x) and r["digest"]==digest(x) and x["domain"]==DOMAIN and x["phase"]==phase
                assert x["attempt_id"]==THIRD and x["client_key"]==CLIENT and x["account"]==ACCOUNT and x["prior_digest"]==prev
                assert x["fixture_only"] is True and x["order_authorized"] is False and (clock is None or clock<=when)
                prev=r["digest"];clock=when;body.append(x)
            admission,ack_source,pending,terminal=[x["payload"] for x in body]
            receipt=table("cc_v4_iso_fill_receipt");out=table("cc_v4_iso_advisory_reservation")
            ack=table("cc_v4_iso_ack");journal=table("cc_v4_iso_dispatch")
            claim=table("cc_v4_iso_claim");inventory=table("cc_v4_iso_custody");app=table("settlement_applications")
            ev_table=table("broker_settlement_evidence")
            rr=c.execute(sa.select(receipt).where(receipt.c.attempt_id==THIRD)).mappings().one()
            o=c.execute(sa.select(out).where(out.c.attempt_id==THIRD)).mappings().one()
            ar=c.execute(sa.select(ack).where(ack.c.attempt_id==THIRD)).mappings().one()
            j=c.execute(sa.select(journal).where(journal.c.attempt_id==THIRD)).mappings().one()
            binding=c.execute(sa.select(table("cc_v4_fixture_kr_tp1_ordinal3_binding"))).mappings().one()
            p=admission["native_proof"]
            assert rr["state"]=="APPLIED" and rr["account"]==ACCOUNT and rr["market"]=="KR" and rr["symbol"]=="005930"
            assert p==o["native_kr_proof"] and kr_proof_digest(p)==admission["native_proof_digest"]==o["native_kr_proof_digest"]
            assert admission["native_binding_digest"]==binding["digest"] and admission["root_target_digest"]==p["root_target_digest"]
            assert hash_text(admission["root_target_body"])==admission["root_target_digest"]
            assert admission["first_terminal_chain"]==p["prior_first_terminal_chain"] and admission["second_terminal_chain"]==p["prior_terminal_chain"]
            for name,key,n in (("cc_v4_fixture_kr_selective_cancel_source","prior_first_source_digest",4),
                              ("cc_v4_fixture_kr_tp1_ordinal2_cancel_source","prior_second_source_digest",6)):
                x=c.execute(sa.select(table(name))).mappings().one();b=json.loads(x["body"])
                assert digest(b)==x["digest"] and b["source_digest"]==admission[key]==digest(b["source"])
                assert len(json.loads(b["source"]["raw_pages_json"])["pages"][0]["rows"])==n
            receipt_body,i,obs,attempt,phys=_decode_sell_receipt(rr,rr["digest"])
            assert i.account_id==ACCOUNT and i.action_key==p["action_key"] and attempt==THIRD and obs.broker_order_no==ODNO
            saved=ack_source["raw_ack"];raw_ack=RetainedKRAck(saved["source"],saved["authoritative"],saved["intent"],
                saved["dispatch_token_digest"],datetime.fromisoformat(saved["received_at"]),saved["response"])
            verified=verify_original_ack(identity=i,symbol=phys["symbol"],attempt_id=THIRD,client_key=CLIENT,receipt=raw_ack)
            assert verified.intent==j["kr_native_intent"] and verified.dispatch_token_digest==j["token_digest"]
            assert verified.receipt_digest==ar["native_receipt_digest"]==ack_source["native_receipt_digest"]
            assert verified.proof_digest==ar["proof_digest"]==ack_source["native_proof_digest"] and verified.broker_order_no==ODNO
            assert datetime.fromisoformat(body[1]["captured_at"])>=raw_ack.received_at
            saved_book=pending["raw_book"]
            book=NativeKRSellBook(saved_book["account"],saved_book["epoch"],date.fromisoformat(saved_book["day"]),saved_book["source"],
                saved_book["verified"],saved_book["complete"],saved_book["query_id"],saved_book["pages"],tuple(saved_book["rows"]),saved_book["rows_sha256"])
            raw=book.rows[-1]
            assert book.rows_sha256==raw_rows_digest(book.rows) and len(book.rows)==7
            assert list(book.rows[:-1])==json.loads(p["cutoff"]["raw_pages_json"])["pages"][0]["rows"]
            assert raw["odno"]==ODNO and raw["ord_qty"]==raw["tot_ccld_qty"]=="2" and raw["tot_ccld_amt"]=="52"
            assert raw_rows_digest((raw,))==obs.evidence_digest
            assert native_kr_book_proof(identity=i,symbol=phys["symbol"],obs=obs,book=book,raw=None)==rr["native_kr_book_proof"]==pending["native_kr_book_proof"]
            assert verify_native_kr_book_proof(rr["native_kr_book_proof"],body=receipt_body)
            assert pending["receipt_digest"]==rr["digest"] and pending["receipt_body"]==receipt_body
            assert terminal["receipt_digest"]==rr["digest"] and terminal["native_book_proof_digest"]==rr["native_kr_book_proof"]["digest"]
            a=c.execute(sa.select(app).where(app.c.settlement_key==canonical_settlement_key(obs))).mappings().one()
            ev=c.execute(sa.select(ev_table).where(ev_table.c.evidence_id==_evidence_id(obs))).mappings().one()
            assert terminal["settlement_key"]==a["settlement_key"] and terminal["evidence_id"]==ev["evidence_id"]==a["last_evidence_id"]
            assert (a["applied_qty"],a["applied_notional"],terminal["stage_filled"],terminal["attempt_filled"])==(2,Decimal(52),5,2)
            assert terminal["snapshot"]==p["custody_snapshot_id"] and terminal["revision"]==p["custody_revision"]+1
            assert terminal["holding"]==terminal["orderable"]==0 and terminal["uncertain"] is True
            assert terminal["clock_semantics"]=="LOCAL_AFTER_ORIGINAL_FINALIZER_BEFORE_COMMIT_NOT_EXCHANGE_FILL"
            assert datetime.fromisoformat(body[3]["captured_at"])>datetime.fromisoformat(body[2]["captured_at"])
            h=c.execute(sa.select(inventory).where(inventory.c.market=="KR",inventory.c.account==ACCOUNT,inventory.c.symbol=="005930")).mappings().one()
            action=c.execute(sa.select(claim).where(claim.c.action_key==p["action_key"])).mappings().one()
            assert (action["target_qty"],action["cumulative_filled_qty"],action["remaining_target_qty"],h["holding"],h["orderable"])==(5,5,0,0,0)
            assert h["uncertain"] is False and h["revision"]>terminal["revision"] and h["snapshot_id"]!=terminal["snapshot"]
            print(json.dumps(dict(pid=os.getpid(),ppid=os.getppid(),dedicated_read_only=True,status="PROSPECTIVE_RAW_SOURCE_RETAINED_AUDIT_ONLY",
                actual_prospective_phases=list(PHASES),raw_admission_payload=True,raw_ack_response=True,raw_complete_book_rows=7,
                raw_book_and_ack_exact_native_proof=True,terminal_precommit_clock=True,terminal_custody_cap=True,
                confirmed_stage_economics=5,fresh_holding=0,reconstructed_from_missing_digest=False,
                independent_native_source_auth=False,order_authorized=False,stage_authorized=False),sort_keys=True))
    finally:engine.dispose()

if __name__=="__main__":read()
