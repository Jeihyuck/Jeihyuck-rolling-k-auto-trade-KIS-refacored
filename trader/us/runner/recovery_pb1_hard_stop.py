"""Exact native PB1 roster and pure hard-stop evidence; no order authority.

Only direct V3 SWING_CARRY contracts with exact current original BUY/fill/
claim provenance are assessed. Legacy/partial identity, missing quote, unknown
revision and TQQQ are not silently upgraded. TP, trailing, soft-stop counters,
trend/time and full protection coverage are explicitly NOT_ASSESSED.
"""
from __future__ import annotations
from collections import defaultdict
from copy import deepcopy
from decimal import Decimal
from datetime import date
import math

from trader.us.infinite.protection_evidence import _decimal, _qty, _number
from trader.us.pb1.protective_stop_threshold import hard_stop_reached


def native_standard_holdings(raw):
    """Whole authoritative raw balance; explicit holdings and sellable fields."""
    if (not isinstance(raw,dict) or raw.get("balance_complete") is not True
            or raw.get("balance_authoritative") is not True or str(raw.get("rt_cd"))!="0"
            or not isinstance(raw.get("output1"),list)):
        return None
    holdings={};unknown=[]
    for row in raw["output1"]:
        if not isinstance(row,dict):
            return None
        symbol=str(row.get("ovrs_pdno") or row.get("pdno") or row.get("symbol") or "").upper()
        if not symbol:
            return None
        if symbol=="TQQQ":
            continue
        try:
            def field(keys):
                values=[_decimal(row[k]) for k in keys if row.get(k) not in (None,"")]
                if not values or len(set(values))!=1:raise ValueError("field")
                return values[0]
            qty=_qty(field(("ovrs_cblc_qty","cblc_qty","hldg_qty","qty")))
            if qty==0:continue
            orderable=_qty(field(("ord_psbl_qty","sll_psbl_qty","orderable_qty")))
            avg=field(("pchs_avg_pric","pchs_avg_price","avg_price","avg_price_usd"))
            exchange={"NASD":"NASDAQ","NASDAQ":"NASDAQ","NYSE":"NYSE","NYS":"NYSE",
                      "AMEX":"AMEX","AMS":"AMEX"}.get(str(row.get("ovrs_excg_cd") or row.get("exchange") or "").upper())
            if not exchange or not 0<orderable<=qty or avg<=0:
                raise ValueError("native holding")
            if symbol in holdings:
                holdings.pop(symbol);unknown.append(symbol);continue
            if symbol in unknown:continue
            holdings[symbol]={"symbol":symbol,"exchange":exchange,"qty":qty,"orderable_qty":orderable,
                              "entry_price":float(avg),"avg_decimal":str(avg)}
        except (ValueError,TypeError,ArithmeticError):
            holdings.pop(symbol,None);unknown.append(symbol)
    return holdings,sorted(set(unknown))


def read_pb1_native_roster(engine, scope, trade_date):
    """Read all positive current epoch positions and exact native chain in 3 SELECTs."""
    if scope.get("env")!="practice" or scope.get("market")!="US" or not scope.get("account_id") or not scope.get("trading_epoch_id"):
        raise ValueError("scope")
    from sqlalchemy import text
    p={"epoch":scope["trading_epoch_id"],"day":date.fromisoformat(str(trade_date)),"account":scope["account_id"]}
    with engine.connect() as conn:
        if conn.dialect.name=="postgresql":
            conn=conn.execution_options(isolation_level="REPEATABLE READ")
        with conn.begin():
            if conn.dialect.name=="postgresql":
                conn.execute(text("SET TRANSACTION READ ONLY"))
            positions=conn.execute(text("""
                SELECT p.* FROM us_positions p JOIN trading_epochs e ON e.trading_epoch_id=p.trading_epoch_id
                WHERE p.trading_epoch_id=:epoch AND e.env='practice' AND e.status='ACTIVE'
                    AND p.as_of=:day AND p.qty>0 AND p.symbol<>'TQQQ'
                LIMIT 101
            """),p).mappings().all()
            rows=conn.execute(text("""
                SELECT f.symbol,f.position_cycle_id,f.portfolio_epoch_id,f.trade_date,f.side,f.qty,
                    f.price_usd,f.fill_idempotency_key AS fill_id,f.client_order_key AS fill_key,
                    f.account_id AS fill_account,f.order_no AS fill_no,f.meta AS fill_meta,
                    i.client_order_key AS intent_key,i.account_id AS intent_account,i.meta AS intent_meta,
                    i.trade_date AS intent_day,i.position_cycle_id AS intent_cycle,i.portfolio_epoch_id AS intent_portfolio,
                    o.client_order_key AS order_key,o.order_no AS order_no,o.trade_date AS order_day,
                    o.qty_requested,o.qty_filled,o.status AS order_status,o.env AS order_env,o.dry_run,
                    o.position_cycle_id AS order_cycle,o.portfolio_epoch_id AS order_portfolio,o.account_id AS order_account,
                    a.attempt_id,a.authoritative,a.attempt_state,a.cumulative_filled_qty,
                    c.action_key,c.env AS claim_env,c.market AS claim_market,c.account_id AS claim_account,
                    c.trading_epoch_id AS claim_epoch,c.strategy_owner AS claim_owner,c.lifecycle_id AS claim_lifecycle,
                    c.position_cycle_id AS claim_cycle,c.portfolio_epoch_id AS claim_portfolio,
                    c.trade_date AS claim_day,c.action_state
                FROM us_fills f
                JOIN us_positions p ON p.trading_epoch_id=f.trading_epoch_id AND p.symbol=f.symbol
                    AND p.position_cycle_id=f.position_cycle_id AND p.portfolio_epoch_id=f.portfolio_epoch_id
                    AND p.as_of=:day AND p.qty>0
                LEFT JOIN us_order_intents i ON i.client_order_key=f.client_order_key
                    AND i.trading_epoch_id=f.trading_epoch_id AND i.symbol=f.symbol AND i.side=f.side
                LEFT JOIN us_orders o ON o.client_order_key=f.client_order_key
                    AND o.trading_epoch_id=f.trading_epoch_id AND o.symbol=f.symbol AND o.side=f.side
                LEFT JOIN us_execution_attempts a ON a.client_order_key=f.client_order_key
                LEFT JOIN us_execution_claims c ON c.action_key=a.action_key
                WHERE f.trading_epoch_id=:epoch AND f.symbol<>'TQQQ'
                ORDER BY f.symbol,f.trade_date,f.filled_at,f.created_at,f.id LIMIT 2049
            """),p).mappings().all()
            pending=conn.execute(text("""
                SELECT DISTINCT o.symbol FROM us_orders o
                WHERE o.trading_epoch_id=:epoch AND o.symbol<>'TQQQ'
                    AND (o.status IS NULL OR o.status NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED'))
                UNION
                SELECT DISTINCT p.symbol FROM us_execution_claims c
                JOIN us_positions p ON p.position_cycle_id=c.lifecycle_id AND p.trading_epoch_id=c.trading_epoch_id
                WHERE c.trading_epoch_id=:epoch AND c.strategy_owner='US_STANDARD'
                    AND p.as_of=:day AND p.qty>0
                    AND (c.action_state IS NULL OR c.action_state NOT IN ('SATISFIED','ABANDONED','ABANDONED_PRE_SUBMIT'))
            """),p).scalars().all()
            if len(positions)>100 or len(rows)>2048:raise ValueError("truncated")
            return {"scope":dict(scope),"positions":[dict(x) for x in positions],
                    "fills":[dict(x) for x in rows],"pending":list(pending)}


def _prove_chain(position, rows, native, scope, raw_account):
    from hashlib import sha256
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract, US_SWING_V3_CONTRACT_VERSION
    account=scope["account_id"]; epoch=scope["trading_epoch_id"]
    cycle=position.get("position_cycle_id"); portfolio=position.get("portfolio_epoch_id")
    meta=position.get("meta")
    if (not isinstance(meta,dict) or not cycle or not portfolio
            or position.get("trading_epoch_id")!=epoch or position.get("account_id")!=account
            or sha256(raw_account.encode()).hexdigest()!=account
            or meta.get("strategy_owner")!="US_STANDARD" or meta.get("position_lifecycle_id")!=cycle
            or meta.get("lineage_identity_status") not in {"VERIFIED_ORIGINAL_KIS_BUY","VERIFIED_CURRENT_EPOCH_CONTINUITY"}
            or _qty(position["qty"])!=native["qty"] or _decimal(position["avg_cost"])!=_decimal(native["avg_decimal"])):
        raise ValueError("position identity")
    if any(meta.get(k) not in (None,"",v) for k,v in (("position_cycle_id",cycle),("portfolio_epoch_id",portfolio),
            ("trading_epoch_id",epoch),("broker_account_hash",account))):
        raise ValueError("metadata identity")
    if meta.get("account_id") not in (None,"",account,raw_account):
        raise ValueError("metadata account")
    contract=meta.get("entry_exit_contract")
    if not verify_us_entry_exit_contract(contract) or contract["version"]!=US_SWING_V3_CONTRACT_VERSION:
        raise ValueError("direct V3 required")
    digest=contract["sha256"]
    if meta.get("entry_exit_contract_sha256")!=digest:
        raise ValueError("position contract")
    ids=set();groups={};buy=sell=0
    if not rows:raise ValueError("native fills missing")
    for row in rows:
        key=row.get("fill_key");fid=row.get("fill_id");q=_qty(row["qty"]);side=row.get("side")
        fm=row.get("fill_meta");im=row.get("intent_meta")
        if (not key or not fid or fid in ids or q<=0 or _decimal(row["price_usd"])<=0 or side not in {"BUY","SELL"}
                or not isinstance(fm,dict) or not isinstance(im,dict)
                or fm.get("fill_evidence_type")!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or fm.get("is_synthetic") is True or fm.get("accounting_active") is False
                or row.get("intent_key")!=key or row.get("order_key")!=key
                or row.get("portfolio_epoch_id")!=portfolio or row.get("position_cycle_id")!=cycle
                or row.get("intent_cycle")!=cycle or row.get("intent_portfolio")!=portfolio
                or row.get("order_cycle")!=cycle or row.get("order_portfolio")!=portfolio
                or row.get("claim_lifecycle")!=cycle or row.get("claim_cycle")!=cycle or row.get("claim_portfolio")!=portfolio
                or row.get("claim_account")!=account or row.get("claim_epoch")!=epoch
                or row.get("claim_env")!="practice" or row.get("claim_market")!="US" or row.get("claim_owner")!="US_STANDARD"
                or row.get("order_env")!="practice" or row.get("dry_run") is not False
                or row.get("order_status")!="FILLED" or row.get("attempt_state")!="FILLED"
                or row.get("action_state")!="SATISFIED" or row.get("authoritative") is not True
                or _number(row["fill_no"])!=_number(row["order_no"])
                or row.get("intent_day")!=row.get("order_day") or row.get("claim_day")!=row.get("order_day")
                or str(row.get("trade_date"))<str(row.get("order_day"))
                or any(row.get(k) not in (None,"",account) for k in ("fill_account","intent_account","order_account"))):
            raise ValueError("native fill chain")
        if side=="BUY":
            for source in (fm,im):
                if not verify_us_entry_exit_contract(source.get("entry_exit_contract")) or source["entry_exit_contract"]["sha256"]!=digest:
                    raise ValueError("original contract")
            buy+=q
        else:sell+=q
        ids.add(fid)
        identity=(row["action_key"],row["attempt_id"],_number(row["order_no"]),row["order_day"],
                  _qty(row["qty_requested"]),_qty(row["qty_filled"]),_qty(row["cumulative_filled_qty"]),side)
        prev=groups.get(key,(identity,0))
        if not all(identity[:2]) or prev[0]!=identity:raise ValueError("ambiguous order")
        groups[key]=(identity,prev[1]+q)
    if (buy<=0 or buy-sell!=native["qty"] or any(g[4]<q or g[5]!=q or g[6]!=q for g,q in groups.values())
            or len({(g[2],g[3]) for g,_ in groups.values()})!=len(groups)):
        raise ValueError("native quantity")
    return {**deepcopy(position),**native,"account_id":raw_account,"broker_account_hash":account,
            "env":"practice","strategy_owner":"US_STANDARD","position_lifecycle_id":cycle,
            "entry_exit_contract":deepcopy(contract)}


def _prove_legacy_original(pos, native, *, scope, raw_account, legacy_reader):
    """Exact original V2 observation only; no fabricated canonical portfolio."""
    from hashlib import sha256
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract, US_ENTRY_EXIT_CONTRACT_VERSION
    from trader.us.runner.protection_coverage import _key, _LEGACY_OBSERVER_PREFIX
    if (legacy_reader is None or pos.get("portfolio_epoch_id") or pos.get("position_cycle_id")
            or sha256(raw_account.encode()).hexdigest()!=scope["account_id"]
            or _qty(pos.get("qty"))!=native["qty"]
            or _decimal(pos.get("avg_cost"))!=_decimal(native["avg_decimal"])):
        raise ValueError("native original quantity/account")
    # The injected live reader is the established read-only DB BUY/fill/life
    # bridge. Missing proof must remain unknown; a symbol alone is not identity.
    restored=legacy_reader(pos)
    if not isinstance(restored,dict):
        raise ValueError("legacy original proof")
    key=_key(restored)
    meta=restored.get("meta") or {}
    contract=meta.get("entry_exit_contract")
    if (key is None or not key[3].startswith(_LEGACY_OBSERVER_PREFIX)
            or key[1]!=scope["account_id"] or key[2]!=scope["trading_epoch_id"]
            or key[5]!=native["symbol"] or _qty(restored.get("qty"))!=native["qty"]
            or not verify_us_entry_exit_contract(contract)
            or contract.get("version")!=US_ENTRY_EXIT_CONTRACT_VERSION
            or meta.get("entry_exit_contract_sha256")!=contract.get("sha256")):
        raise ValueError("legacy frozen policy proof")
    return {**deepcopy(restored),**native,"account_id":raw_account,
            "broker_account_hash":scope["account_id"],"entry_exit_contract":deepcopy(contract),
            "_hard_observation_legacy_original":True}


def observe_pb1_hard_stop(*, proof, native_roster, scope, raw_account, quotes,
                         balance_observed_mono, now_mono, now_epoch, revision_reader,
                         monotonic=None, epoch_clock=None, legacy_reader=None, native_generation_pair=None, native_quote_reader=None):
    """Return hard-only per-lifecycle evidence and wake hints; never an intent."""
    from trader.us.entry_exit_contract import contract_exit_config
    from trader.us.stop_policy_revision import scope_for_position, validated_revision
    result={"scope":"PB1_HARD_STOP_ONLY","full_protection":"NOT_ASSESSED",
            "order_authorized":False,"wake_requested":False,"rows":[]}
    if (native_roster is None or proof.get("scope")!=scope
            or not 0<=now_mono-balance_observed_mono<=30):
        return {**result,"status":"UNKNOWN_INPUT"}
    holdings,unknown=native_roster
    unknown=list(unknown)
    result["roster_symbols"]=sorted(set(holdings)|set(unknown))
    result["roster_authoritative"]=True
    positions=defaultdict(list);fills=defaultdict(list)
    for pos in proof["positions"]:positions[pos.get("symbol")].append(pos)
    for fill in proof["fills"]:fills[(fill.get("symbol"),fill.get("position_cycle_id"))].append(fill)
    prepared=[]
    for symbol,holding in holdings.items():
        try:
            if len(positions[symbol])!=1:raise ValueError("missing or ambiguous DB position")
            pos=positions[symbol][0]
            if not pos.get("portfolio_epoch_id") and not pos.get("position_cycle_id"):
                prepared.append(_prove_legacy_original(pos,holding,scope=scope,
                    raw_account=raw_account,legacy_reader=legacy_reader))
            else:
                prepared.append(_prove_chain(pos,fills[(symbol,pos.get("position_cycle_id"))],holding,scope,raw_account))
        except (TypeError,ValueError,KeyError,ArithmeticError):
            unknown.append(symbol)
    # Do not clear absent DB holdings merely from an empty native roster.
    unknown.extend(set(positions)-set(holdings))
    result["roster_symbols"]=sorted(set(holdings)|set(unknown))
    try:
        revisions=revision_reader(prepared)
        if not isinstance(revisions,dict):raise ValueError("revision proof")
    except Exception:
        return {**result,"status":"UNKNOWN_INPUT","unknown_symbols":sorted(set(unknown)|set(holdings))}
    if native_quote_reader is not None:
        try:quotes,native_generation_pair=native_quote_reader()
        except Exception:quotes={};native_generation_pair=None
        if native_generation_pair is None:quotes={}
    for pos in prepared:
        symbol=pos["symbol"]
        try:
            revision=revisions.get(scope_for_position(pos))
            if revision is not None:
                pos["_verified_pb1_stop_revision"]=revision
                if not validated_revision(pos):raise ValueError("revision invalid")
            cfg=contract_exit_config(pos);hard=float(cfg["hard_stop"])
            evaluated_mono=monotonic() if monotonic is not None else now_mono
            evaluated_epoch=epoch_clock() if epoch_clock is not None else now_epoch
            q=quotes.get((symbol,pos["exchange"]))
            if native_generation_pair is not None:
                from trader.marketdata.us_native_trade_clock import proven_native_us_collector_quote
                if not proven_native_us_collector_quote(q,symbol=symbol,exchange=pos["exchange"],
                    expected_collector_generation=native_generation_pair[0],expected_connection_generation=native_generation_pair[1],now_epoch=evaluated_epoch):
                    raise ValueError("native quote proof")
            price=float(q["last"]);asof=float(q["received_at"])
            if (not 0<=evaluated_mono-balance_observed_mono<=30 or not q.get("collector_generation") or q.get("source")!="KIS_WEBSOCKET_COLLECTOR"
                    or not math.isfinite(price) or price<=0 or not 0<=evaluated_epoch-asof<=5
                    or q.get("stale") or q.get("suspect") or not 0<hard<1):
                raise ValueError("quote")
            pnl=(price-pos["entry_price"])/pos["entry_price"]
            signal=hard_stop_reached(pnl,hard)
            result["rows"].append({"symbol":symbol,"lifecycle":pos["position_lifecycle_id"],
                "evaluated_mono":evaluated_mono,"decision":"HARD_STOP_SIGNAL" if signal else "NO_HARD_STOP_SIGNAL",
                "proposed_qty":pos["orderable_qty"] if signal else 0,
                "order_state":("LEGACY_ORIGINAL_READONLY_ORDER_RECHECK_REQUIRED"
                     if pos.get("_hard_observation_legacy_original") else
                     "PENDING_OR_UNVERIFIED" if symbol in proof.get("pending",[]) else "NO_KNOWN_PENDING"),
                "order_authorized":False})
            result["wake_requested"] |= signal
        except (TypeError,ValueError,KeyError,ArithmeticError,AttributeError):
            unknown.append(symbol)
    result["unknown_symbols"]=sorted(set(unknown))
    result["status"]="UNKNOWN_INPUT" if unknown else "HARD_STOP_ONLY_EVALUATED" if result["rows"] else "NO_STANDARD_HOLDING_PROOF"
    return result
