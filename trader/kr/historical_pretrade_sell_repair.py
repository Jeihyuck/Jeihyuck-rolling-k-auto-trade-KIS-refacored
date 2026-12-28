"""Explicit, provenance-bound repair for an old PB1 full-exit never sent.

No runtime mutation or broker POST. Preview queries the original day's complete
KIS CCLD book; apply requires an independently approved exact preview digest
and an off-session practice maintenance invocation. No status-only exclusions.
"""
from __future__ import annotations
from datetime import date, datetime, time
from decimal import Decimal
from hashlib import sha256
import json
import re
import tarfile
from pathlib import Path
from zoneinfo import ZoneInfo
from typing import Mapping, Any

KST = ZoneInfo("Asia/Seoul")
MARKER = "KR_PB1_HISTORICAL_PRETRADE_NOT_SENT_V1"
MAX_LOG_BYTES = 120_000_000


def _obj(v):
    if isinstance(v, Mapping): return dict(v)
    if isinstance(v, str):
        try:
            x = json.loads(v)
            return x if isinstance(x, dict) else {}
        except (TypeError, ValueError): pass
    return {}


def _digest(v):
    return sha256(json.dumps(v, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()).hexdigest()


def _num(v):
    if isinstance(v, bool): raise ValueError("boolean quantity")
    try:
        n = Decimal(str(v))
    except (ArithmeticError, ValueError, TypeError) as exc:
        raise ValueError("invalid numeric evidence") from exc
    if not n.is_finite() or n < 0: raise ValueError("invalid quantity")
    return n


def _ts(v):
    d = v if isinstance(v, datetime) else datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    if d.tzinfo is None or d.utcoffset() is None: raise ValueError("naive original time")
    return d


def _identity(row):
    return {k: str(row[k]) for k in ("order_id", "client_order_key", "env", "strategy", "code",
        "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id", "stage")} | {"qty": row["qty"]}


def _old_valid(row):
    try:
        ident = _identity(row); req = _obj(row.get("request_json")); key = ident["client_order_key"]
        day = _ts(row["created_at"]).astimezone(KST).date().isoformat()
        return (row.get("status") == "EXPIRED" and row.get("side") == "SELL"
            and ident["env"] == "practice" and ident["strategy"] == "pb1_pullback_close"
            and ident["stage"] == "FULL_EXIT" and ident["code"] != "122630"
            and re.fullmatch(r"[0-9]{6}", ident["code"]) is not None
            and all(row.get(k) for k in ("order_id","position_cycle_id","portfolio_epoch_id","trading_epoch_id"))
            and type(row["qty"]) is int and row["qty"] > 0
            and key.startswith(f"practice:pb1_pullback_close:{day}:{ident['code']}:EXIT:SELL:")
            and req.get("strategy_owner") == "PB1" and req.get("position_lifecycle_id") == ident["position_cycle_id"]
            and req.get("semantic_action") == "SELL:HARD_STOP:FULL_EXIT"
            and not any(row.get(k) for k in ("kis_odno","broker_order_id","submitted_at","acked_at","response_json")))
    except (KeyError, TypeError, ValueError, ArithmeticError): return False


def read_am_archive(path: Path, member: str, day: date):
    # No extraction, path traversal, links or unbounded decompression.
    prefix = f"./runtime/logs/kr/{day.isoformat()}/"
    if not member.startswith(prefix) or not re.fullmatch(
            r"(am|afternoon)/(am|afternoon)-[0-9T\-]+\.log", member[len(prefix):]):
        raise ValueError("ORIGINAL_ARCHIVE_MEMBER_SCOPE")
    with tarfile.open(path, "r:gz") as archive:
        matches = [m for m in archive.getmembers() if m.name == member]
        if len(matches) != 1 or not matches[0].isfile() or not 0 < matches[0].size <= MAX_LOG_BYTES:
            raise ValueError("ORIGINAL_ARCHIVE_MEMBER_UNPROVEN")
        stream = archive.extractfile(matches[0])
        if stream is None: raise ValueError("ORIGINAL_ARCHIVE_MEMBER_UNREADABLE")
        raw = stream.read(MAX_LOG_BYTES + 1)
        if len(raw) != matches[0].size: raise ValueError("ORIGINAL_ARCHIVE_MEMBER_INCOMPLETE")
    return raw.decode("utf-8"), sha256(raw).hexdigest()


def archive_pretrade_proof(row, text):
    """Only the complete positive local skip sequence for the exact client key."""
    if not _old_valid(row) or not isinstance(text, str) or len(text.encode()) > MAX_LOG_BYTES:
        raise ValueError("ORIGINAL_NO_SEND_CANDIDATE_UNPROVEN")
    key = row["client_order_key"]; code = row["code"]; qty = row["qty"]; cycle = row["position_cycle_id"]
    lines = text.splitlines()
    def token(name, value, line):
        return re.search(r"(?:^|\s)" + re.escape(name+"="+str(value)) + r"(?:\s|$)", line) is not None
    def same_code(line):
        return re.search(r"\bcode=(?:" + code + r"|[^\s]+\(" + code + r"\))(?:\s|$)", line) is not None
    starts = [i for i,l in enumerate(lines) if "[KR_SELL_BASELINE][READBACK_OK]" in l and token("key",key,l)
        and token("pre_qty",qty,l) and token("submitted_qty",qty,l)]
    if len(starts) != 1: raise ValueError("ORIGINAL_BASELINE_UNPROVEN")
    i = starts[0]
    end = next((j for j in range(i+1,min(len(lines),i+250)) if
        "[EXIT_PASS][HOLDING_DONE]" in lines[j] and same_code(lines[j])), None)
    if end is None or not token("submitted",0,lines[end]): raise ValueError("ORIGINAL_NO_SEND_COMPLETION_MISSING")
    segment = lines[i:end+1]
    def unique_index(marker, predicate):
        found = [j for j,l in enumerate(segment) if marker in l and predicate(l)]
        if len(found) != 1: raise ValueError("ORIGINAL_PRETRADE_SEQUENCE_UNPROVEN")
        return found[0]
    submit = unique_index("[EXIT][SUBMIT]", lambda l:same_code(l) and token("qty",qty,l))
    skip = unique_index("[PB1][PRETRADE][SKIP]", lambda l:same_code(l)
                        and token("reason","price_unavailable",l) and token("stage","FULL_EXIT",l))
    denied = unique_index("[EXIT][ORDER_SKIP]", lambda l:same_code(l) and "reasons=['pretrade_blocked']" in l)
    if not 0 < submit < skip < denied < len(segment)-1: raise ValueError("ORIGINAL_PRETRADE_SEQUENCE_ORDER")
    if any("[SELL_SUBMIT_START]" in l and token("client_key",key,l)
           or "[ORDER_INTENT_PRESERVED]" in l and token("key",key,l) for l in lines):
        raise ValueError("ORIGINAL_BROKER_SUBMIT_CONTRADICTION")
    retries = [(j,l) for j,l in enumerate(lines) if j>end and "[EXIT][PRE_SUBMIT][RETRY_KEY]" in l
               and same_code(l) and token("old_key",key,l) and token("prior_status","CREATED",l)]
    if len(retries)!=1: raise ValueError("ORIGINAL_RETRY_IDENTITY_UNPROVEN")
    retry_match=re.search(r"\bnew_key=(\S+)",retries[0][1])
    retry=retry_match.group(1) if retry_match else ""
    if not re.fullmatch(re.escape(key)+r":retry[0-9]+",retry):raise ValueError("ORIGINAL_RETRY_KEY_INVALID")
    sends=[l for l in lines[retries[0][0]+1:] if "[SELL_SUBMIT_START]" in l and same_code(l)
            and token("client_key",retry,l) and token("cycle",cycle,l)]
    if len(sends)!=1:raise ValueError("ORIGINAL_RETRY_SUBMIT_UNPROVEN")
    order=re.search(r"\border_id=(\S+)",sends[0])
    if not order:raise ValueError("ORIGINAL_RETRY_ORDER_ID_MISSING")
    return {"retry_key":retry,"retry_order_id":order.group(1),"log_sha256":sha256(text.encode()).hexdigest(),
            "positive_skip_sha256":_digest([lines[i],segment[submit],segment[skip],segment[denied],lines[end],retries[0][1],sends[0]])}


def _broker_proof(payload, row, retry):
    """Exactly one complete original-day same-symbol SELL, the known retry."""
    if (not isinstance(payload,dict) or payload.get("_sep29_complete") is not True
            or str(payload.get("rt_cd"))!="0" or not isinstance(payload.get("output1"),list)):
        raise ValueError("ORIGINAL_KIS_BOOK_INCOMPLETE")
    code=row["code"]; day=_ts(row["created_at"]).astimezone(KST).strftime("%Y%m%d")
    sells=[]
    for r in payload["output1"]:
        if not isinstance(r,dict):raise ValueError("ORIGINAL_KIS_BOOK_ROW_INVALID")
        symbol=str(r.get("pdno") or r.get("PDNO") or "").removeprefix("A")
        if not re.fullmatch(r"[0-9]{6}",symbol):raise ValueError("ORIGINAL_KIS_BOOK_SYMBOL_UNVERIFIED")
        if symbol!=code:continue
        if str(r.get("ord_dt") or "")!=day:raise ValueError("ORIGINAL_KIS_BOOK_DATE_MISMATCH")
        side=str(r.get("sll_buy_dvsn_cd") or "").strip()
        if side not in ("01","02"):raise ValueError("ORIGINAL_KIS_BOOK_SIDE_UNVERIFIED")
        if side=="01":sells.append(r)
    if len(sells)!=1:raise ValueError("ORIGINAL_KIS_ADDITIONAL_OR_MISSING_SELL")
    r=sells[0]; ids={str(retry[k]).strip() for k in ("kis_odno","broker_order_id") if retry.get(k)}
    odno=str(r.get("odno") or "").strip()
    if (len(ids)!=1 or odno not in ids or not re.fullmatch(r"[0-9]{10}",odno)
            or _num(r["ord_qty"])!=row["qty"] or _num(r["tot_ccld_qty"])!=row["qty"]
            or any(_num(r[k])!=0 for k in ("rmn_qty","rjct_qty","cncl_cfrm_qty"))
            or r.get("cncl_yn")!="N"):
        raise ValueError("ORIGINAL_KIS_RETRY_NOT_EXACT_TERMINAL")
    amount=_num(r["tot_ccld_amt"])
    if amount<=0 or amount!=_num(_obj(retry["response_json"])["confirmed_fill_notional"]):
        raise ValueError("ORIGINAL_KIS_RETRY_NOTIONAL_MISMATCH")
    return _digest([day,code,odno,row["qty"],str(amount),payload["_sep29_pages"]])


def durable_no_send_proof_matches(row):
    """Recognize only a durable, exact reviewed V1 proof, never EXPIRED alone."""
    try:
        response=_obj(row.get("response_json")); proof=response["historical_no_send_proof"]
        ident=_identity(row)
        if (row.get("status")!="ERROR" or response.get("rt_cd")!=MARKER
                or response.get("broker_submit") is not False or response.get("order_http_attempted") is not False
                or response.get("proof_sha256")!=_digest(proof) or proof.get("original")!=ident
                or not all(re.fullmatch(r"[0-9a-f]{64}",str(proof.get(k) or "")) for k in
                           ("log_sha256","positive_skip_sha256","original_kis_book_sha256"))
                or not proof.get("retry_order_id") or proof.get("retry_order_id")==ident["order_id"]
                or not isinstance(proof.get("current_cycle"),str) or proof["current_cycle"]==ident["position_cycle_id"]
                or any(row.get(k) for k in ("kis_odno","broker_order_id","submitted_at","acked_at"))):
            return False
        original=dict(row,status="EXPIRED",response_json=None)
        return _old_valid(original)
    except (KeyError,TypeError,ValueError,ArithmeticError):return False


def _local(conn, schema, *, order_id, archive_text, epoch, account, lock=False):
    """Re-prove the exact old row, retry economics, and closed/new cycles."""
    import sqlalchemy as sa
    o,f,p=schema.orders,schema.fills,schema.positions
    def one(stmt):
        if lock:stmt=stmt.with_for_update()
        result=conn.execute(stmt).mappings().all()
        if len(result)!=1:raise ValueError("LOCAL_ROW_NOT_UNIQUE")
        return dict(result[0])
    old=one(sa.select(o).where(o.c.order_id==order_id))
    # A restart may observe our one already-reviewed terminal marker.
    # Recover its exact original identity only for re-proving the archive,
    # current local evidence and original KIS book; never infer from ERROR.
    already_reviewed = None
    if durable_no_send_proof_matches(old):
        already_reviewed = _obj(old.get("response_json"))["historical_no_send_proof"]
        old = dict(old,status="EXPIRED",response_json=None)
    if not _old_valid(old) or str(old["trading_epoch_id"])!=epoch:
        raise ValueError("OLD_EXPIRED_SCOPE_UNPROVEN")
    trace=archive_pretrade_proof(old,archive_text)
    retry=one(sa.select(o).where(o.c.order_id==trace["retry_order_id"],o.c.client_order_key==trace["retry_key"]))
    if (any(retry.get(k)!=old.get(k) for k in ("env","strategy","code","side","qty","stage",
            "position_cycle_id","portfolio_epoch_id","trading_epoch_id"))
            or retry.get("status")!="FILLED" or not retry.get("submitted_at") or not retry.get("acked_at")
            or _ts(retry["created_at"])<=_ts(old["created_at"])
            or _ts(retry["created_at"]).astimezone(KST).date()!=_ts(old["created_at"]).astimezone(KST).date()
            or not retry.get("kis_odno") or str(retry["kis_odno"])!=str(retry.get("broker_order_id"))
            or _obj(retry.get("request_json")).get("strategy_owner")!="PB1"
            or _obj(retry.get("request_json")).get("position_lifecycle_id")!=old["position_cycle_id"]
            or _obj(retry.get("request_json")).get("semantic_action")!="SELL:HARD_STOP:FULL_EXIT"):
        raise ValueError("LOCAL_RETRY_IDENTITY_OR_ACK_UNPROVEN")
    if conn.execute(sa.select(f.c.order_id).where(f.c.order_id==old["order_id"]).limit(1)).first():
        raise ValueError("ORIGINAL_LOCAL_FILL_CONTRADICTION")
    # Pretrade failure preceded creation of the execution claim. Do not
    # clear any action/attempt, even if an inconsistent old claim appears.
    claims,attempts=schema.execution_claims,schema.execution_attempts
    if conn.execute(sa.select(attempts.c.attempt_id).select_from(
            attempts.join(claims,claims.c.action_key==attempts.c.action_key)).where(
            attempts.c.client_order_key==old["client_order_key"],claims.c.env=="practice",
            claims.c.market=="KR").limit(1)).first():
        raise ValueError("ORIGINAL_EXECUTION_CLAIM_CONTRADICTION")
    response=_obj(retry.get("response_json")); qty=old["qty"]
    exact_notional = _num(response.get("confirmed_fill_notional"))
    exact_price = _num(response.get("confirmed_fill_price"))
    # Only exact local economic parity qualifies for this narrow historical
    # no-send repair; any representation exception belongs to an independently
    # proven native SELL reconciliation path, not a status release.
    if (_num(response.get("confirmed_fill_qty"))!=qty or exact_notional<=0
            or exact_price<=0 or exact_price * qty != exact_notional):
        raise ValueError("RETRY_ECONOMICS_UNPROVEN")
    fills=conn.execute(sa.select(f).where(f.c.order_id==retry["order_id"])).mappings().all()
    if len(fills)!=1:
        raise ValueError("RETRY_FILL_NOT_UNIQUE")
    fill=fills[0]
    if (any(fill.get(k)!=old.get(k) for k in ("env","code","side","position_cycle_id","portfolio_epoch_id","trading_epoch_id"))
            or fill.get("kis_odno")!=retry["kis_odno"] or _num(fill.get("qty"))!=qty
            or _num(fill.get("price"))!=exact_price
            or _obj(fill.get("fill_meta_json")).get("evidence_kind")!="KIS_ORDER_CUMULATIVE_EXECUTION"):
        raise ValueError("RETRY_FILL_NOT_EXACT_NATIVE")
    common=(p.c.env==old["env"],p.c.strategy==old["strategy"],p.c.code==old["code"],
            p.c.trading_epoch_id==old["trading_epoch_id"])
    previous=one(sa.select(p).where(*common,p.c.position_cycle_id==old["position_cycle_id"],
                p.c.portfolio_epoch_id==old["portfolio_epoch_id"]))
    wm=_obj(_obj(_obj(previous.get("position_meta")).get("sell_execution_reconcile")).get(str(retry["order_id"])))
    if (previous.get("status")!="CLOSED" or previous.get("qty")!=0
            or previous.get("closed_reason")!="FULL_SELL"
            or any(_num(wm.get(k))!=qty for k in ("confirmed_cumulative_qty","qty_accounted","pnl_accounted_qty"))
            or _num(wm.get("fill_price"))!=exact_price
            or _num(wm.get("pnl_accounted_notional"))!=exact_notional
            or wm.get("realized_pnl_status")!="CONFIRMED"):
        raise ValueError("OLD_CYCLE_NOT_EXACTLY_SETTLED")
    current=one(sa.select(p).where(*common,p.c.status=="OPEN",p.c.qty>0))
    new_cycle=str(current.get("position_cycle_id") or "")
    if not new_cycle or new_cycle==old["position_cycle_id"]:raise ValueError("NEW_CYCLE_UNPROVEN")
    # Narrow supported shape: a distinct, fully filled PB1 re-entry with
    # unchanged positive custody. Other old orders remain conservatively fenced.
    new=one(sa.select(o).where(o.c.env==old["env"],o.c.code==old["code"],
        o.c.strategy==old["strategy"],o.c.trading_epoch_id==old["trading_epoch_id"],o.c.position_cycle_id==new_cycle,
        o.c.side=="BUY",o.c.status=="FILLED"))
    if (new.get("qty")!=current.get("qty") or new.get("portfolio_epoch_id")!=current.get("portfolio_epoch_id")
            or _ts(new["created_at"])<=_ts(retry["acked_at"])
            or _obj(new.get("request_json")).get("strategy_owner")!="PB1"
            or not new.get("kis_odno") or new.get("broker_order_id")!=new.get("kis_odno")
            or not new.get("acked_at")):
        raise ValueError("NEW_CYCLE_BUY_UNPROVEN")
    # Confirm the distinct new holding is backed by its own exact retained
    # native original BUY, not just a FILLED status or symbol-level quantity.
    from trader.kr.native_cumulative_amount import (
        KIND, exact_pair, native_buy_display_proven, legacy_buy_marker_bound,
    )
    new_fill=one(sa.select(f).where(f.c.order_id==new["order_id"]))
    native=_obj(_obj(new_fill.get("raw_json")).get("kis_response"))
    new_response=_obj(new.get("response_json"))
    meta=_obj(new_fill.get("fill_meta_json"))
    buy_day=_ts(new["created_at"]).astimezone(KST).strftime("%Y%m%d")
    broker_id=new["kis_odno"]
    native_key=f"KR_KIS_CUM:{sha256(str(account).encode()).hexdigest()}:{buy_day}:{broker_id}:{new['code']}:BUY"
    pair=exact_pair(native,new["qty"])
    if (pair is None or pair[0]!=new["qty"]
            or not isinstance(broker_id,str) or re.fullmatch(r"[0-9]{10}",broker_id) is None
            or any(new_fill.get(k)!=new.get(k) for k in (
                "env","code","side","position_cycle_id","portfolio_epoch_id","trading_epoch_id","kis_odno"))
            or _num(new_fill.get("qty"))!=new["qty"]
            or native.get("ord_dt")!=buy_day or native.get("odno")!=broker_id
            or native.get("pdno")!=new["code"] or native.get("sll_buy_dvsn_cd")!="02"
            or meta.get("evidence_kind")!=KIND or meta.get("fill_source")!="daily_ccld_order_cumulative"
            or new_fill.get("broker_fill_id")!=native_key or new_fill.get("trade_id")!=native_key
            or new_response.get("applied_broker_fill_ids")!=[native_key]
            or _num(new_response.get("confirmed_fill_qty"))!=pair[0]
            or _num(new_response.get("confirmed_fill_notional"))!=pair[1]
            or _num(new_response.get("confirmed_fill_price")) not in (
                pair[1]/Decimal(pair[0]), Decimal(str(float(pair[1]/Decimal(pair[0])))))
            or not native_buy_display_proven(native,new_fill,*pair)
            or not (new_response.get("broker_cumulative_evidence_type")==KIND
                or legacy_buy_marker_bound(new,native_key,*pair))):
        raise ValueError("NEW_CYCLE_BUY_NATIVE_ECONOMICS_UNPROVEN")
    # Bind the economics in the approval digest. A changed amount or lifecycle
    # cannot reuse the previously shown preview.
    return old,retry,dict(original=_identity(old),current_cycle=new_cycle,**trace,
        retry_notional=str(exact_notional), retry_price=str(exact_price),
        current_buy_order_id=str(new["order_id"]),current_buy_qty=pair[0],
        current_buy_notional=str(pair[1]),current_buy_evidence_sha256=_digest(native_key)),already_reviewed


def recover_historical_pretrade_sell(*, engine, kis, order_id, archive_path, member,
                                     approved_preview_sha256=None, now=None):
    """Read-only preview by default; exact single-row repair only if approved.

    Broker query is GET-only. No actual order, cancel, fill, claim, balance,
    position or strategy mutation occurs. No general status/cycle exception.
    """
    import sqlalchemy as sa
    from trader.account_state import get_account_key
    from trader.db.schema import schema_for_engine
    from trader.db.trading_epoch import active_trading_epoch_id
    from trader.kr.runtime_integrity_20260929 import _daily_ccld_all_pages_for_date
    if str(getattr(kis,"env","")).lower()!="practice":raise ValueError("PRACTICE_ONLY")
    schema=schema_for_engine(engine)
    account=get_account_key(env="practice",kis=kis)
    with engine.connect() as conn:
        epoch=active_trading_epoch_id(conn,env="practice",account_id=account,required=True)
        if not epoch:raise ValueError("ACTIVE_EPOCH_UNPROVEN")
        r=conn.execute(sa.select(schema.orders.c.created_at).where(schema.orders.c.order_id==order_id)).scalar_one()
    day=_ts(r).astimezone(KST).date()
    stamp=now or datetime.now(KST)
    if _ts(stamp).astimezone(KST).date()<=day:raise ValueError("HISTORICAL_DAY_REQUIRED")
    archive_text,_=read_am_archive(Path(archive_path),member,day)
    with engine.connect() as conn:
        old,retry,proof,already_reviewed=_local(conn,schema,order_id=order_id,archive_text=archive_text,epoch=str(epoch),account=account)
    payload=_daily_ccld_all_pages_for_date(kis,day)
    proof["original_kis_book_sha256"]=_broker_proof(payload,old,retry)
    preview_sha256=_digest(proof)
    if already_reviewed is not None and already_reviewed != proof:
        raise ValueError("REVIEWED_PROOF_CHANGED")
    def result(state, modified=False):
        return {"state":state,"preview_sha256":preview_sha256,
                "code":old["code"],"original_date":day.isoformat(),"qty":old["qty"],
                "actual_order_sent":False,"database_modified":modified}
    if approved_preview_sha256 is None:
        return result("EXACT_HISTORICAL_NO_SEND_ALREADY_REPAIRED" if already_reviewed is not None
                      else "PREVIEW_READY_NO_DB_CHANGE")
    if approved_preview_sha256!=preview_sha256:raise ValueError("APPROVED_PREVIEW_CHANGED")
    # The CLI also requires explicit off-session practice controls. Never
    # allow this reviewed recovery inside the active regular session.
    if _ts(stamp).astimezone(KST).time()<time(15,30):raise ValueError("POST_CLOSE_ONLY")
    response={"rt_cd":MARKER,"broker_submit":False,"order_http_attempted":False,
              "historical_no_send_proof":proof,"proof_sha256":preview_sha256}
    with engine.begin() as conn:
        current_epoch=active_trading_epoch_id(conn,env="practice",account_id=account,required=True)
        if str(current_epoch)!=str(epoch):raise ValueError("ACTIVE_EPOCH_CHANGED")
        old2,retry2,local2,reviewed2=_local(conn,schema,order_id=order_id,archive_text=archive_text,epoch=str(epoch),account=account,lock=True)
        if local2|{"original_kis_book_sha256":_broker_proof(payload,old2,retry2)}!=proof:
            raise ValueError("LOCAL_EVIDENCE_CHANGED")
        if reviewed2 is not None:
            if reviewed2 != proof:raise ValueError("REVIEWED_PROOF_CHANGED")
            # Idempotent across process restart or a concurrent successful
            # repair: leave every row, quantity and timestamp unchanged.
            return result("EXACT_HISTORICAL_NO_SEND_ALREADY_REPAIRED")
        if already_reviewed is not None:raise ValueError("REVIEWED_PROOF_DISAPPEARED")
        o=schema.orders
        update=conn.execute(o.update().where(o.c.order_id==old2["order_id"],o.c.client_order_key==old2["client_order_key"],
            o.c.status=="EXPIRED",o.c.env=="practice",o.c.strategy=="pb1_pullback_close",
            o.c.trading_epoch_id==old2["trading_epoch_id"],o.c.portfolio_epoch_id==old2["portfolio_epoch_id"],
            o.c.position_cycle_id==old2["position_cycle_id"],o.c.qty==old2["qty"],o.c.side=="SELL",
            o.c.kis_odno.is_(None),o.c.broker_order_id.is_(None),o.c.submitted_at.is_(None),
            o.c.acked_at.is_(None),o.c.response_json.is_(None)).values(status="ERROR",response_json=response,updated_at=sa.func.now()))
        if update.rowcount!=1:raise ValueError("EXACT_REPAIR_ROW_CHANGED")
        after=dict(conn.execute(sa.select(o).where(o.c.order_id==old2["order_id"])).mappings().one())
        if not durable_no_send_proof_matches(after):raise ValueError("DURABLE_PROOF_READBACK_FAILED")
    return result("EXACT_HISTORICAL_NO_SEND_REPAIRED", modified=True)
