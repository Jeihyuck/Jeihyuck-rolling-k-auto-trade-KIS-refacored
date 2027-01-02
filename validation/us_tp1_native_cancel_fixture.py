"""Original US KIS inquire-ccnl read-only fake full-page capture and exact fixture validation.

No actual HTTP or cancellation POST. Raw parsed pages captured inside original
requests.get callback before original provider filtering/normalization; the
actual original get_us_today_orders/get_today_orders path runs unchanged.
Fixture source/account attestation, not authenticated broker evidence.
"""
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo
from unittest.mock import patch
from copy import deepcopy
import json,os
import requests
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.data_provider import USDataProvider,normalize_us_order_status_row
from trader.us.utils.order_no import normalize_us_order_no

NY=ZoneInfo("America/New_York");KST=ZoneInfo("Asia/Seoul")
def dump(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
def dg(v):return sha256(dump(v).encode()).hexdigest()
def _sha(s):return type(s) is str and len(s)==64 and all(c in "0123456789abcdef" for c in s)
def _date(s):return s.trading_date.strftime("%Y%m%d")
def _scope(s):return [s.market,sha256(s.account.encode()).hexdigest(),s.epoch,s.trading_date.isoformat()]
def _check(c,label):
    if not c:raise ValueError("US_CANCEL_BOOK_FIXTURE:"+label)

def raw_order(scope,*,symbol,order_no,submitted_at,qty,filled,open_qty,price,status,
               original_order_no=None,side="SELL"):
    """Fake native row with exact source-local clocks (KIS US day/KST time)."""
    at=submitted_at.astimezone(KST)
    row=dict(odno=order_no,pdno=symbol,sll_buy_dvsn_cd="01" if side=="SELL" else "02",
         ord_qty=str(qty),ft_ccld_qty=str(filled),nccs_qty=str(open_qty),
         status=status,ord_dt=_date(scope),ord_tmd=at.strftime("%H%M%S"),
         dmst_ord_dt=at.strftime("%Y%m%d"),ovrs_excg_cd="NASD",
         ft_ccld_unpr3=str(price),ft_ord_unpr3=str(price))
    if original_order_no is not None:row.update(orgn_odno=original_order_no,rvse_cncl_dvsn_cd="02")
    return row

class Response:
    def __init__(self,data,cont):self.data=data;self.headers={"tr_cont":cont}
    def raise_for_status(self):pass
    def json(self):return deepcopy(self.data)

@dataclass(frozen=True)
class FakeBook:
    scope:object
    observed_at:datetime
    raw_pages_json:str
    raw_pages_digest:str
    query_id:str
    pages:int
    normalized:tuple

def read_fake_book(scope,*,now,pages):
    """Actual original KIS GET/normalizer fake callback; no external transport."""
    captured=[]
    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ,dict(KIS_HTTP_BLOCK="0",OFFLINE_MODE="0",US_OFFLINE_MODE="0",
            US_SHARED_KIS_LIMITER_ENABLED="0",US_KIS_ORDER_ALLOWED="0")))
        client=KisUSClient(env="practice")
        provider=USDataProvider(offline=False,env="practice");provider._client=client
        stack.enter_context(patch.object(client,"get_access_token",return_value="fixture-token"))
        def fake(url,*,headers,params,timeout):
            index=len(captured)
            _check(index<len(pages) and url.endswith("/inquire-ccnl") and headers["tr_id"]=="VTTS3035R"
                and headers["authorization"]=="Bearer fixture-token" and 0<timeout<=10
                and params["CANO"]=="00000000" and params["ACNT_PRDT_CD"]=="01"
                and params["PDNO"]==params["OVRS_EXCG_CD"]==params["ORD_DT"]==""
                and params["SLL_BUY_DVSN"]==params["CCLD_NCCS_DVSN"]=="00","native request scope")
            _check(index==0 and params["CTX_AREA_NK200"]==params["CTX_AREA_FK200"]==""
                or index>0 and headers.get("tr_cont")=="N" and
                (params["CTX_AREA_NK200"],params["CTX_AREA_FK200"])==(f"nk-{index}",f"fk-{index}"),
                "original continuation cursor")
            cont="D" if index+1==len(pages) else "M"
            payload=dict(rt_cd="0",output=deepcopy(pages[index]),
                ctx_area_nk200="" if cont=="D" else f"nk-{index+1}",ctx_area_fk200="" if cont=="D" else f"fk-{index+1}")
            # Retain exact parsed fake rows, headers needed for continuation
            # and account-scope parameters except the fixture token/keys.
            request=dict(url=url,tr_id=headers["tr_id"],tr_cont=headers.get("tr_cont",""),params=dict(params))
            captured.append(dict(request=request,response=payload,response_cont=cont,captured_at=now.isoformat()))
            return Response(payload,cont)
        stack.enter_context(patch.object(requests,"get",side_effect=fake))
        normalized=provider.get_today_orders(scope.trading_date.isoformat())
        query=deepcopy(client._last_us_fills_query_evidence)
    raw=dict(kind="US_NATIVE_CCNL_COMPLETE_FAKE_FIXTURE_V1",fixture_only=True,source_authenticated=False,
           scope=_scope(scope),observed_at=now.isoformat(),query=query,pages=captured)
    book=FakeBook(scope,now,dump(raw),dg(raw),query["query_id"],len(captured),tuple(normalized))
    _check(verify_book(book) is not None,"complete original book proof")
    return book

def verify_book(book):
    """Re-read exact raw pages + original normalizer; no HTTP, no invented cache."""
    try:
        raw=json.loads(book.raw_pages_json);query=raw["query"];pages=raw["pages"]
        if (type(book) is not FakeBook or dump(raw)!=book.raw_pages_json or dg(raw)!=book.raw_pages_digest
            or raw["kind"]!="US_NATIVE_CCNL_COMPLETE_FAKE_FIXTURE_V1" or raw["fixture_only"] is not True
            or raw["source_authenticated"] is not False or raw["scope"]!=_scope(book.scope)
            or raw["observed_at"]!=book.observed_at.isoformat()
            or query["query_id"]!=book.query_id or not query["query_id"]
            or query["complete"] is not True or any(query[x] is not True for x in ("all_symbols","all_sides","all_statuses","all_exchanges"))
            or query["us_trade_date"]!=book.scope.trading_date.isoformat()
            or query["pages"]!=len(pages) or len(pages)!=book.pages):return None
        if not 0<len(pages)==book.pages<=10:return None
        rows=[];cursor=("","");seen=set()
        for i,p in enumerate(pages):
            q=p["request"];params=q["params"];body=p["response"];cont=p["response_cont"]
            if (p["captured_at"]!=book.observed_at.isoformat() or not q["url"].endswith("/inquire-ccnl")
                or q["tr_id"]!="VTTS3035R" or q["tr_cont"]!=("N" if i else "")
                or params["CANO"]!="00000000" or params["ACNT_PRDT_CD"]!="01"
                or params["PDNO"]!= "" or params["OVRS_EXCG_CD"]!="" or params["ORD_DT"]!=""
                or params["SLL_BUY_DVSN"]!="00" or params["CCLD_NCCS_DVSN"]!="00"
                or params["ORD_STRT_DT"]!=query["broker_kst_start"] or params["ORD_END_DT"]!=query["broker_kst_end"]
                or (params["CTX_AREA_NK200"],params["CTX_AREA_FK200"])!=cursor
                or body["rt_cd"]!="0" or type(body["output"]) is not list or any(type(r) is not dict for r in body["output"])):
                return None
            cursor=(body["ctx_area_nk200"],body["ctx_area_fk200"])
            if i+1==len(pages):
                if cont!="D" or cursor!=("",""):return None
            elif cont!="M" or cursor==("","") or cursor in seen:return None
            if cont=="M":seen.add(cursor)
            rows.extend(body["output"])
        if len(rows)!=query["raw_rows"] or len(rows)!=query["filtered_rows"]:return None
        normalized=tuple(normalize_us_order_status_row(r) for r in rows)
        # Require all source rows retained in this fixture. No filtered-out
        # or collapsed ambiguous original row can be filled in from later data.
        return normalized if normalized==book.normalized else None
    except (ValueError,KeyError,TypeError,AttributeError,ArithmeticError):return None

def exact_original(book,*,symbol,broker_order_no,requested,filled,open_qty,price,submitted_at,status):
    try:
        rows=verify_book(book)
        if rows is None:return None
        matched=[r for r in rows if r.get("canonical_order_no")==normalize_us_order_no(broker_order_no)]
        if len(matched)!=1:return None
        r=matched[0]
        if (r["normalization_result"]!="normalized" or r["broker_operation"]!="ORDER" or r["symbol"]!=symbol
            or r["side"]!="SELL" or r["exchange"]!="NASD" or r["status"]!=status
            or r["requested_qty_present"] is not True or r["filled_qty_present"] is not True
            or r["remaining_qty_present"] is not True or r["broker_open_qty_present"] is not True
            or (r["requested_qty"],r["filled_qty"],r["broker_open_qty"])!=(requested,filled,open_qty)
            or r["us_trade_date"]!=book.scope.trading_date.isoformat()
            or datetime.fromisoformat(r["submitted_at_utc"])!=submitted_at
            or Decimal(r["raw"]["ft_ccld_unpr3"])!=price or Decimal(str(r["avg_price"]))!=price):return None
        return r
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None

def exact_terminal_cancel(book,*,symbol,broker_order_no,cancel_order_no,requested,filled,cancelled,price,submitted_at):
    try:
        parent=exact_original(book,symbol=symbol,broker_order_no=broker_order_no,requested=requested,filled=filled,
                      open_qty=0,price=price,submitted_at=submitted_at,status="CANCELLED")
        if parent is None or not 0<=filled<requested or cancelled!=requested-filled:return None
        rows=verify_book(book)
        children=[r for r in rows if r.get("broker_operation")=="CANCEL" and
                    normalize_us_order_no(r.get("original_order_no"))==normalize_us_order_no(broker_order_no)]
        if len(children)!=1:return None
        c=children[0]
        if (c["normalization_result"]!="normalized" or c["canonical_order_no"]!=normalize_us_order_no(cancel_order_no)
            or c["symbol"]!=symbol or c["side"]!="SELL" or c["exchange"]!="NASD" or c["status"]!="CANCELLED"
            or c["requested_qty_present"] is not True or c["filled_qty_present"] is not True
            or c["remaining_qty_present"] is not True or (c["requested_qty"],c["filled_qty"],c["broker_open_qty"])!=(cancelled,0,0)
            or c["us_trade_date"]!=book.scope.trading_date.isoformat()
            or not submitted_at<datetime.fromisoformat(c["submitted_at_utc"])<=book.observed_at):
            return None
        return dict(parent=parent,cancel=c)
    except (ValueError,KeyError,TypeError,AttributeError,ArithmeticError):return None
