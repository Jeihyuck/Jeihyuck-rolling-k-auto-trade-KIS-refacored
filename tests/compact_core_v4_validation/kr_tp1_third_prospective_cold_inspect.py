"""True cold read-only prospective raw source audit, no rehydrated route."""
import os,sys,json
from pathlib import Path
from datetime import date,datetime
from zoneinfo import ZoneInfo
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
from trader.settlement.core import canonical_settlement_key,_evidence_id,ExactKRCumulativeSellObservation
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from trader.compact_core_v4.recovery_sources import CustodyRow,balance_rows_digest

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
            receipt=table("cc_v4_iso_fill_receipt");out=table("cc_v4_iso_advisory_reservation");events=table("cc_v4_iso_decision_event")
            ack=table("cc_v4_iso_ack");journal=table("cc_v4_iso_dispatch")
            claim=table("cc_v4_iso_claim");attempts=table("cc_v4_iso_attempt");reservations=table("cc_v4_iso_reservation")
            inventory=table("cc_v4_iso_custody");poll=table("cc_v4_iso_balance_poll");app=table("settlement_applications")
            ev_table=table("broker_settlement_evidence");cancel=table("cc_v4_iso_cancel_proof");local_no_send=table("cc_v4_iso_local_no_send")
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
            assert all(x["action_key"]==i.action_key and x["symbol"]==phys["symbol"] and x["epoch"]==i.trading_epoch_id
                and x["trade_date"]==i.trade_date.isoformat() for x in body)
            event=c.execute(sa.select(events).where(events.c.identity==p["event_id"])).mappings().one()
            item=decode(event["payload"],event["digest"])
            assert event["state"]=="DONE" and event["digest"]==p["event_digest"]==o["digest"]==encode(item)[1]
            assert event_identity(item)==p["event_id"]==o["identity"]==admission["event_id"] and item.event.symbol==phys["symbol"]
            assert item.event.scope==Scope("KR","practice:fake:01",i.trade_date,i.trading_epoch_id)
            assert item.event.observed_at<=datetime.fromisoformat(body[0]["captured_at"])<=datetime.fromisoformat(p["quote_deadline"])
            saved=ack_source["raw_ack"];raw_ack=RetainedKRAck(saved["source"],saved["authoritative"],saved["intent"],
                saved["dispatch_token_digest"],datetime.fromisoformat(saved["received_at"]),saved["response"])
            verified=verify_original_ack(identity=i,symbol=phys["symbol"],attempt_id=THIRD,client_key=CLIENT,receipt=raw_ack)
            assert verified.intent==j["kr_native_intent"] and verified.dispatch_token_digest==j["token_digest"]
            assert verified.receipt_digest==ar["native_receipt_digest"]==ack_source["native_receipt_digest"]
            assert verified.proof_digest==ar["proof_digest"]==ack_source["native_proof_digest"] and verified.broker_order_no==ODNO
            assert verified.received_at==ar["native_received_at"]==ack_source["native_received_at"]
            assert (ar["market"],ar["account"],ar["symbol"],ar["client_key"],ar["side"],ar["trade_date"],ar["exchange"],ar["broker_order_no"])==(
                "KR",ACCOUNT,phys["symbol"],CLIENT,"SELL",i.trade_date,"KRX",ODNO)
            assert datetime.fromisoformat(body[1]["captured_at"])>=raw_ack.received_at
            saved_book=pending["raw_book"]
            book=NativeKRSellBook(saved_book["account"],saved_book["epoch"],date.fromisoformat(saved_book["day"]),saved_book["source"],
                saved_book["verified"],saved_book["complete"],saved_book["query_id"],saved_book["pages"],tuple(saved_book["rows"]),saved_book["rows_sha256"])
            raw=book.rows[-1]
            assert book.account_scope==ACCOUNT and book.trading_epoch_id==i.trading_epoch_id and book.original_date==i.trade_date,"COLD_RAW_BOOK_SCOPE_UNPROVEN"
            assert book.source=="kis_authenticated_order_book" and book.verified is book.complete is True and book.pages==1,"COLD_RAW_BOOK_COMPLETE_UNPROVEN"
            assert book.rows_sha256==raw_rows_digest(book.rows) and len(book.rows)==7
            assert all(type(row["odno"]) is str and row["odno"].isascii() and row["odno"].isdecimal() and len(row["odno"])==10 and int(row["odno"])>0 for row in book.rows)
            assert len({int(row["odno"]) for row in book.rows})==7
            assert list(book.rows[:-1])==json.loads(p["cutoff"]["raw_pages_json"])["pages"][0]["rows"]
            assert raw["odno"]==ODNO and raw["ord_qty"]==raw["tot_ccld_qty"]=="2" and raw["tot_ccld_amt"]=="52"
            assert raw["pdno"]==phys["symbol"] and raw["ord_dt"]==i.trade_date.strftime("%Y%m%d") and raw["market"]=="J"
            assert raw["sll_buy_dvsn_cd"]==raw["ord_dvsn_cd"]=="01" and raw["rmn_qty"]==raw["cncl_cfrm_qty"]==raw["rjct_qty"]=="0","COLD_RAW_NATIVE_ROW_UNPROVEN"
            assert Decimal(raw["avg_prvs"])==26
            assert not any(raw.get(k) for k in ("ccld_no","trade_id","exec_id","_diag_stub","_stub","synthetic","is_synthetic","_kis_disabled"))
            native_clock=datetime.strptime(raw["ord_dt"]+raw["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
            assert datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).replace(microsecond=0)<=native_clock<=raw_ack.received_at
            expected=ExactKRCumulativeSellObservation("practice","KR",i.account_id,i.trading_epoch_id,
                i.strategy_owner,i.lifecycle_id,CLIENT,i.trade_date,"KRX",ODNO,"SELL",2,2,"KIS_ORDER_CUMULATIVE_ACTUAL",
                raw_rows_digest((raw,)),"KRW",execution_price=Decimal(26),cumulative_notional=Decimal(52))
            assert type(obs) is ExactKRCumulativeSellObservation and obs==expected and obs.evidence_digest==raw_rows_digest((raw,))
            assert native_kr_book_proof(identity=i,symbol=phys["symbol"],obs=obs,book=book,raw=None)==rr["native_kr_book_proof"]==pending["native_kr_book_proof"]
            assert verify_native_kr_book_proof(rr["native_kr_book_proof"],body=receipt_body)
            assert pending["receipt_digest"]==rr["digest"] and pending["receipt_body"]==receipt_body
            assert terminal["receipt_digest"]==rr["digest"] and terminal["native_book_proof_digest"]==rr["native_kr_book_proof"]["digest"]
            a=c.execute(sa.select(app).where(app.c.settlement_key==canonical_settlement_key(obs))).mappings().one()
            ev=c.execute(sa.select(ev_table).where(ev_table.c.evidence_id==_evidence_id(obs))).mappings().one()
            assert terminal["settlement_key"]==a["settlement_key"] and terminal["evidence_id"]==ev["evidence_id"]==a["last_evidence_id"]
            scope_fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key",
                "broker_trade_date","exchange","side","currency")
            assert all(a[k]==getattr(obs,k) and ev[k]==getattr(obs,k) for k in scope_fields)
            assert (a["applied_qty"],a["applied_notional"],terminal["stage_filled"],terminal["attempt_filled"])==(2,Decimal(52),5,2)
            assert a["requested_qty"]==a["priced_qty"]==2 and a["price_status"]=="CONFIRMED" and a["settlement_status"]=="SETTLED"
            assert ev["settlement_key"]==a["settlement_key"] and ev["broker_order_no"]==ODNO and ev["confirmed_cumulative_qty"]==2
            assert ev["execution_price"]==obs.execution_price and ev["execution_qty"]==obs.execution_qty
            assert ev["evidence_type"]==obs.evidence_type and ev["evidence_digest"]==obs.evidence_digest
            assert terminal["snapshot"]==p["custody_snapshot_id"] and terminal["revision"]==p["custody_revision"]+1
            assert terminal["holding"]==terminal["orderable"]==0 and terminal["uncertain"] is True
            assert terminal["uncertain_reason"]=="FILL_REQUIRES_FRESH_CUSTODY"
            assert terminal["clock_semantics"]=="LOCAL_AFTER_ORIGINAL_FINALIZER_BEFORE_COMMIT_NOT_EXCHANGE_FILL"
            assert datetime.fromisoformat(body[3]["captured_at"])>datetime.fromisoformat(body[2]["captured_at"])
            h=c.execute(sa.select(inventory).where(inventory.c.market=="KR",inventory.c.account==ACCOUNT,inventory.c.symbol=="005930")).mappings().one()
            action=c.execute(sa.select(claim).where(claim.c.action_key==p["action_key"])).mappings().one()
            assert (action["target_qty"],action["cumulative_filled_qty"],action["remaining_target_qty"],h["holding"],h["orderable"])==(5,5,0,0,0)
            assert h["uncertain"] is False and h["revision"]>terminal["revision"] and h["snapshot_id"]!=terminal["snapshot"]
            ids=(p["prior_first_attempt"],p["prior_attempt"],THIRD)
            aa=c.execute(sa.select(attempts).where(attempts.c.action_key==i.action_key).order_by(attempts.c.attempt_no)).mappings().all()
            assert [(x["attempt_id"],x["attempt_state"],x["cumulative_filled_qty"],x["authoritative"]) for x in aa]==[
                (ids[0],"CANCELLED_PARTIAL_FILL",2,True),(ids[1],"CANCELLED_PARTIAL_FILL",1,True),(ids[2],"FILLED",2,True)]
            reserves=c.execute(sa.select(reservations).where(reservations.c.action_key==i.action_key)).mappings().all()
            assert len(reserves)==3 and {x["attempt_id"]:x["filled"] for x in reserves}==dict(zip(ids,(2,1,2)))
            assert all(x["terminal"] is True and x["account"]==ACCOUNT and x["symbol"]==phys["symbol"] for x in reserves)
            assert action["active_attempt_id"] is None
            assert not c.execute(sa.select(receipt).where(receipt.c.market=="KR",receipt.c.account==ACCOUNT,
                receipt.c.symbol==phys["symbol"],receipt.c.state=="PENDING").limit(1)).first()
            assert not c.execute(sa.select(local_no_send).where(local_no_send.c.attempt_id.in_(ids)).limit(1)).first()
            assert c.execute(sa.select(cancel.c.attempt_id).where(cancel.c.attempt_id.in_(ids))).scalars().all() and set(
                c.execute(sa.select(cancel.c.attempt_id).where(cancel.c.attempt_id.in_(ids))).scalars().all())==set(ids[:2])
            bp=h["account_source_proof"];s=Scope("KR","practice:fake:01",i.trade_date,i.trading_epoch_id)
            pr=c.execute(sa.select(poll).where(poll.c.account==ACCOUNT,poll.c.market=="KR")).mappings().one()
            observed=datetime.fromisoformat(bp["observed"])
            assert bp["snapshot"]==h["snapshot_id"] and bp["revision"]==h["revision"] and bp["holding"]==bp["orderable"]==0
            assert bp["account"]==ACCOUNT and bp["epoch"]==i.trading_epoch_id and bp["date"]==i.trade_date.isoformat()
            assert bp["market"]=="KR" and bp["symbol"]==phys["symbol"] and bp["owner"]=="PB1" and bp["lifecycle"]==i.lifecycle_id
            assert bp["rows_sha256"]==balance_rows_digest((CustodyRow(phys["symbol"],0,0),))
            assert observed>datetime.fromisoformat(body[3]["captured_at"])
            assert bp["source_digest"]==account_source_digest(s,bp["term"],bp["source_token"],bp["observed"],bp["rows_sha256"])
            assert pr["verified_token"]==bp["source_token"] and pr["verified_source_digest"]==bp["source_digest"]
            assert pr["failures"]==pr["next_ms"]==0 and pr["active_token"] is None
            print(json.dumps(dict(pid=os.getpid(),ppid=os.getppid(),dedicated_read_only=True,status="PROSPECTIVE_RAW_SOURCE_RETAINED_AUDIT_ONLY",
                actual_prospective_phases=list(PHASES),raw_admission_payload=True,raw_ack_response=True,raw_complete_book_rows=7,
                raw_book_and_ack_exact_native_proof=True,terminal_precommit_clock=True,terminal_custody_cap=True,
                confirmed_stage_economics=5,stored_final_holding=0,stored_account_generation_linked=True,independent_live_freshness=False,
                reconstructed_from_missing_digest=False,
                independent_native_source_auth=False,order_authorized=False,stage_authorized=False),sort_keys=True))
    finally:engine.dispose()

if __name__=="__main__":read()
