"""Optional isolated KR V3 stage diagnostic.

This describes the EXISTING canonical stage reader's result, not a new
settlement, broker-history, original BUY, current custody or order proof.
Absent stages in a verified prefix are not evidence of no signal/no transport.
No caller in the decision/dispatch/receipt paths.
"""
from dataclasses import dataclass
from hashlib import sha256
import json

import sqlalchemy as sa
from trader.kr.us_standard_profit_parity import verified_contract
from .decision_events import Scope
from .kr_session_runtime import IsolatedKRSessionRuntime
from .kr_tp_stage_ledger import STAGES,RUNNER_STAGES,KRStageLedger,read_stage_ledger

_STAGES=STAGES+RUNNER_STAGES
_COMPLETE="V4_CANONICAL_LEDGER_REPORTED_COMPLETE"
_ABSENT="NO_COMPLETED_STAGE_IN_PREFIX"
_UNKNOWN="UNSETTLED_OR_UNPROVEN"


@dataclass(frozen=True)
class KRStageQuality:
    stage: str
    classification: str
    completed_qty: int | None = None


@dataclass(frozen=True)
class KRRunnerStageQuality:
    state: str
    ledger_status: str
    stages: tuple[KRStageQuality,...]
    order_authorized: bool = False


def _unknown(reason):
    return KRRunnerStageQuality("UNPROVEN",reason,tuple(KRStageQuality(s,_UNKNOWN) for s in _STAGES))


def _sha(v):
    return isinstance(v,str) and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def _render(ledger):
    if not isinstance(ledger,KRStageLedger):
        return _unknown("KR_STAGE_REPORT_RESULT_UNPROVEN")
    if ledger.status!="KR_NATIVE_STAGE_LEDGER_VERIFIED":
        # Exact preexisting reader reason: no partial certificate.
        return _unknown(ledger.status if isinstance(ledger.status,str) else "KR_STAGE_REPORT_RESULT_UNPROVEN")
    if (type(ledger.states) is not dict or not set(ledger.states)<=set(_STAGES)
            or not _sha(ledger.digest)):
        return _unknown("KR_STAGE_REPORT_RESULT_UNPROVEN")
    prefix=tuple(s for s in STAGES if s in ledger.states)
    if prefix!=STAGES[:len(prefix)] or (len(prefix)!=len(STAGES) and any(s in ledger.states for s in RUNNER_STAGES)):
        return _unknown("KR_STAGE_REPORT_RESULT_UNPROVEN")
    out=[]
    for stage in _STAGES:
        if stage not in ledger.states:
            out.append(KRStageQuality(stage,_ABSENT));continue
        x=ledger.states[stage]
        expected={"status","broker_fill_proven","target_qty","filled_qty"}
        if stage in RUNNER_STAGES:expected|={"cumulative_filled_qty","broker_odno"}
        if (type(x) is not dict or set(x)!=expected or x["status"]!="FILLED" or x["broker_fill_proven"] is not True
                or type(x["target_qty"]) is not int or x["target_qty"]<=0
                or type(x["filled_qty"]) is not int or x["filled_qty"]!=x["target_qty"]
                or stage in RUNNER_STAGES and (type(x["cumulative_filled_qty"]) is not int
                    or x["cumulative_filled_qty"]!=x["target_qty"] or not isinstance(x["broker_odno"],str) or not x["broker_odno"])):
            return _unknown("KR_STAGE_REPORT_RESULT_UNPROVEN")
        out.append(KRStageQuality(stage,_COMPLETE,x["target_qty"]))
    return KRRunnerStageQuality("EXISTING_CANONICAL_LEDGER_RESULT",ledger.status,tuple(out))


def inspect_kr_runner_stage_quality(runtime,*,symbol,cycle,native_lifecycle,portfolio_epoch,contract):
    """Explicit one-cycle optional read-only diagnostic, fixed five stages.

    Supplied valid contract self-hash is not authenticated original BUY or
    live policy. Existing reader verifies completed retained proof against
    supplied scope; empty prefix has no independently proven lifecycle or
    portfolio. No proof of arbitrary orphan records/history beyond the
    original reader, no hard elapsed/pool guarantee, no order authority.
    """
    unknown=_unknown("KR_STAGE_REPORT_SCOPE_UNPROVEN")
    if not isinstance(runtime,IsolatedKRSessionRuntime):
        return unknown
    try:
        scope=runtime._scope;g=runtime._gateway
        if (not isinstance(scope,Scope) or scope.market!="KR"
                or runtime._cash_gate.g is not g or runtime._sell.gateway is not g
                or runtime._inbox.engine is not g.engine or runtime.receipts.g is not g
                or runtime.receipts.scope!=scope or runtime.receipts.events is not runtime._inbox.events
                or runtime.receipts.outcomes is not runtime._sell.outcomes
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal() or symbol=="122630"
                or any(type(v) is not str or not v or len(v)>256 for v in (cycle,native_lifecycle,portfolio_epoch))
                or type(contract) is not dict):
            return unknown
        account=sha256(scope.account.encode()).hexdigest()
        text=json.dumps(contract,sort_keys=True,separators=(",",":"),allow_nan=False)
        if len(text.encode())>32768:return unknown
        contract=json.loads(text)
        if (not verified_contract(contract) or not _sha(contract.get("sha256"))
                or contract.get("account_sha256")!=account or contract.get("trading_epoch_id")!=scope.epoch
                or contract.get("position_cycle_id")!=cycle or contract.get("code")!=symbol
                or contract.get("strategy_owner")!="PB1" or contract.get("runner_version")!="US_V3"
                or contract.get("activation_mode")!="ACTIVE_PRACTICE"):
            return unknown
        with g.engine.connect() as conn:
            tx=conn.begin()
            try:
                if conn.dialect.name=="postgresql":
                    conn.execute(sa.text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                elif conn.dialect.name=="sqlite":
                    conn.exec_driver_sql("BEGIN")
                else:return unknown
                b=g.binding
                # Both physical symbol uniqueness and reverse cycle binding,
                # across all owners in this scoped account+epoch.
                rows=conn.execute(sa.select(b).where(b.c.market=="KR",b.c.account==account,b.c.epoch==scope.epoch,
                    sa.or_(b.c.symbol==symbol,b.c.lifecycle==cycle)).limit(2)).mappings().all()
                if len(rows)!=1 or any(rows[0][k]!=v for k,v in dict(
                    market="KR",account=account,epoch=scope.epoch,owner="PB1",lifecycle=cycle,symbol=symbol).items()):
                    return unknown
                ledger=read_stage_ledger(conn,g,scope=scope,symbol=symbol,cycle=cycle,native_lifecycle=native_lifecycle,
                    portfolio_epoch=portfolio_epoch,contract_sha=contract["sha256"],outcomes=runtime._sell.outcomes,
                    events=runtime._inbox.events,include_runner=True)
                return _render(ledger)
            finally:tx.rollback()
    except sa.exc.SQLAlchemyError:
        return _unknown("KR_STAGE_REPORT_STORAGE_UNAVAILABLE")
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):
        return unknown
