"""Isolated read-only completion optimization; no runtime, order, or stage authority.

The exact tested historical B native verifier remains unchanged. This module
replaces a redundant complete terminal audit in the selected scratch fixture,
not any prepare/arm/receipt check. Raw observations are writer-serialized
multi-statement comparisons, not independent source auth or arbitrary ABA proof.
"""
from dataclasses import dataclass
from copy import deepcopy
from datetime import datetime,timedelta
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.balance_custody_evidence import account_balance_current
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdFixture
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1FixtureRoute,tp1_identity,_check
from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondFixture,USOrdinal2FixtureSource
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from tp1_common_terminal2_raw_prefix import _tables,_normalized_columns,_fingerprint_rows
from tp1_common_orderless_continuation import digest
from tp1_common_locked_continuation import IncompleteInventory

@dataclass(frozen=True)
class CompletionRaw:
    fingerprint:str
    custody_json:str
    counts:tuple
    order_authorized:bool=False

class Terminal3CompletionRawContext:
    def __init__(self,c,authority,identity,attempt,snapshot,term):
        rt=authority.runtime;g=authority.g;route=authority.parent;reg=route.registry;second=authority.second
        _check(c.dialect.name=="postgresql" and c.engine is g.engine and c.in_transaction()
            and c.get_transaction() is not None and type(authority) is USStandardTP1ThirdFixture
            and rt._gateway is g and type(route) is USStandardTP1FixtureRoute and g._us_standard_tp1_fixture is route
            and route.third is authority and type(second) is USStandardTP1SecondFixture and route.second is second
            and type(second.source) is USOrdinal2FixtureSource and second.partial_mode is True
            and type(reg) is TypedNativeTargetRegistry and reg.runtime is rt and reg.g is g and reg.inbox is rt._inbox
            and second.source.source_table is authority.source and type(identity) is SemanticActionIdentity
            and identity==tp1_identity(rt._scope,identity.lifecycle_id)
            and reg.buy_identity.lifecycle_id==identity.lifecycle_id and reg.buy_identity.account_id==identity.account_id
            and reg.buy_identity.trading_epoch_id==identity.trading_epoch_id and reg.buy_identity.trade_date==identity.trade_date
            and type(reg.buy_symbol) is str and bool(reg.buy_symbol) and reg.buy_symbol!="TQQQ"
            and type(attempt) is str and bool(attempt) and type(snapshot) is str and snapshot.startswith("account-balance-")
            and type(term) is int and term>0,"exact terminal3 same writer fixture context")
        self.c=c;self.authority=authority;self.rt=rt;self.g=g;self.route=route;self.reg=reg;self.second=second
        self.identity=identity;self.attempt=attempt;self.snapshot=snapshot;self.term=term
        self.symbol=reg.buy_symbol;self.buy_identity=reg.buy_identity;self.buy_receipt=reg.original_receipt_digest
        self.scope=rt._scope;self.source=authority.source;self.source_contract=second.source
        self.cash=rt._cash_gate;self.inbox=rt._inbox;self.audit=authority.audit
        self.callbacks=(reg.verify_historical_buy,reg.verify_historical_target,second.source.read_root,second.source.read_leg)
        self.second_identity=(authority.second_attempt,authority.second_cancel)
        _check(self.audit.rt is rt and self.audit.reg is reg and self.audit.g is g and self.audit.source is self.source,
               "exact original terminal audit references")
        self.root=c.get_transaction();self.nested=c.get_nested_transaction()
        self.tables=self._table_shapes()
        _check(len(self.tables)==33 and len({t.name for t,_ in self.tables})==33
            and all(type(t) is sa.Table for t,_ in self.tables),"exact 33 original completion inventory tables")
        self.key_shapes=tuple(_normalized_columns(t) for t,_ in self.tables)

    def _table_shapes(self):
        # Same exact allowlisted original/history embedded row tables as
        # proven terminal2 helper, only selected third proof cap 0 -> 1.
        return tuple((t,1 if t is self.g.us_standard_tp1_third_proofs else cap)
                    for t,cap in _tables(self.rt,self.reg,self.source))

    def read(self):
        c=self.c;g=self.g;rt=self.rt;i=self.identity;route=self.route;reg=self.reg
        latest=self._table_shapes()
        _check(c.dialect.name=="postgresql" and c.engine is g.engine and c.in_transaction()
            and c.get_transaction() is self.root and c.get_nested_transaction() is self.nested
            and self.authority.parent is route and route.third is self.authority and self.authority.audit is self.audit
            and self.authority.runtime is rt and self.authority.g is g and self.authority.second is self.second
            and self.authority.source is self.source and rt._gateway is g and g._us_standard_tp1_fixture is route
            and rt._cash_gate is self.cash and rt._inbox is self.inbox and rt._scope==self.scope
            and route.registry is reg and route.second is self.second and self.second.source is self.source_contract
            and self.second.partial_mode is True and self.source_contract.source_table is self.source
            and reg.buy_identity==self.buy_identity and reg.original_receipt_digest==self.buy_receipt
            and self.audit.rt is rt and self.audit.reg is reg and self.audit.g is g and self.audit.source is self.source
            and (self.authority.second_attempt,self.authority.second_cancel)==self.second_identity
            and all(a is b for a,b in zip(self.callbacks,(reg.verify_historical_buy,reg.verify_historical_target,
                self.source_contract.read_root,self.source_contract.read_leg)))
            and reg.buy_symbol==self.symbol and reg.runtime is rt and reg.g is g and reg.inbox is self.inbox
            and len(latest)==len(self.tables) and all(x is y and a==b for (x,a),(y,b) in zip(latest,self.tables))
            and tuple(_normalized_columns(t) for t,_ in latest)==self.key_shapes,
            "exact unchanged terminal3 connection/context")
        account=dict(market="US",account=i.account_id);physical=dict(**account,symbol=self.symbol)
        # Exact original lock order; these calls are SELECT FOR UPDATE
        # on the actual isolated PG gateway. No DML.
        w=g._locked(c,g.writer,account,"term");inv=g._locked(c,g.custody,physical,"holding")
        _check(w is not None and inv is not None and w["epoch"]==i.trading_epoch_id and w["term"]==self.term
            and inv["snapshot_id"]==self.snapshot and inv["uncertain"] is False and (inv["holding"],inv["orderable"])==(1,1)
            and type(inv["account_source_proof"]) is dict,"current exact terminal3 writer/residual")
        b=g.binding;key=dict(**physical,epoch=i.trading_epoch_id)
        owned=c.execute(sa.select(b).where(g._where(b,key)).limit(2)).mappings().all()
        _check(len(owned)==1 and owned[0]["owner"]=="US_STANDARD" and owned[0]["lifecycle"]==i.lifecycle_id,
            "exact scoped residual owner")
        locks={g.writer:dict(w),g.custody:dict(inv),b:dict(owned[0])}
        hashes=[];counts=[]
        for (tab,bound),(cols,pk) in zip(latest,self.key_shapes):
            rows=[dict(r) for r in c.execute(sa.select(tab).limit(bound+1)).mappings().all()]
            _check(len(rows)<=bound,"bounded full raw completion table "+tab.name)
            if tab in locks:
                exact=locks[tab]
                _check([r for r in rows if all(r[k]==exact[k] for k in pk)]==[exact],"same locked completion row")
            if tab in (g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs,g.us_standard_tp1_third_proofs):
                _check(len(rows)==1,"one actual proof per ordinal")
                if tab is g.us_standard_tp1_third_proofs:_check(rows[0]["attempt_id"]==self.attempt,"exact own third proof")
            if tab is g.balance_poll_state:
                _check(sum(r["market"]=="US" and r["account"]==i.account_id for r in rows)==1,"one current source")
            hashes.append((tab.name,_fingerprint_rows(rows,cols,pk,tab.name)));counts.append((tab.name,len(rows)))
        # Only exact fields consumed by the original pure account freshness
        # gate. Full raw custody is already in the typed fingerprint.
        cut={k:deepcopy(inv[k]) for k in ("snapshot_id","symbol","revision","holding","orderable","account_source_proof")}
        return CompletionRaw(digest(dict(kind="TERMINAL3_RAW_COMPLETION_ONLY",scope=i.action_key,symbol=self.symbol,
                snapshot=self.snapshot,term=self.term,attempt=self.attempt,counts=counts,full_raw=hashes)),
            json.dumps(cut,sort_keys=True,separators=(",",":"),allow_nan=False),tuple(counts))

def completed_once(self,c,identity,attempt,snapshot):
    """Same complete historical/native/economic audit once; independent
    before and after raw full inventory, then pure fresh source clock.
    No order permission or stage mutation."""
    try:
        # Read exact immutable third proof once to obtain term, then capture
        # all source and current rows under original writer/custody locks.
        p=self.stored(c,identity,attempt)
        _check(p is not None,"exact actual terminal third")
        d=json.loads(p.body);g=self.g;rt=self.runtime
        raw=Terminal3CompletionRawContext(c,self,identity,attempt,snapshot,d["term"])
        before=raw.read()
        _check(self.stored(c,identity,attempt)==p,"same exact selected stored third after locked capture")
        root,buy,l1,l2,l3=self._active(c,p,"TERMINAL")
        _check(l3 is not None and sum(x.filled_qty for x in (l1,l2,l3))==root.target_qty==3,"exact cumulative target")
        rows=(dict(self._one(c,g.us_standard_tp1_proofs,dict(attempt_id=l1.attempt_id))),
              dict(self._one(c,g.us_standard_tp1_second_proofs,dict(attempt_id=l2.attempt_id))),
              dict(self._one(c,g.us_standard_tp1_third_proofs,dict(attempt_id=l3.attempt_id))))
        self.audit._anchor(c,root,buy)
        self.audit._inventory(c,root,buy,(l1,l2,l3),rows)
        source=self.audit._source_current(c,root,1,d["term"],l3.terminal_observed_at,rt._gate.clock,snapshot)
        after=raw.read()
        _check(before==after,"independent full terminal3 raw source changed")
        # Final only pure original account gate and exact terminal chronology,
        # after the last SQL and source callback. No reusable verdict.
        custody=json.loads(after.custody_json)
        observed=datetime.fromisoformat(custody["account_source_proof"]["observed"]);now=rt._gate.clock()
        _check(custody["account_source_proof"]["source_digest"]==source[0]
            and l3.terminal_observed_at<observed<=now<observed+timedelta(seconds=30)
            and account_balance_current(custody,rt._scope,identity,d["term"],lambda:now),
            "final exact terminal3 original account clock")
        return dict(status="DONE_CONFIRMED_AUDIT_ONLY",target=3,confirmed=3,remaining=0,holding=1,
                    sell_notional=sum(x.cumulative_notional for x in (l1,l2,l3)),stage_completed=False,order_authorized=False)
    except (IncompleteInventory,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):
        return None
