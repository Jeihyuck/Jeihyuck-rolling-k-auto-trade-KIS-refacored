"""Validation-only raw before/after anchor for exact terminal2 canceled US fixture.

No native proof, route, claim, permission or send. One original writer and
custody connection, full raw bounded inventory, independent fresh SELECTs.
Before/after multi-statement comparison is not an MVCC snapshot or proof of
out-of-band ABA, arbitrary Python callback integrity, or live source auth.
"""
from dataclasses import dataclass
import sqlalchemy as sa
from sqlalchemy.sql.elements import quoted_name
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from tp1_common_target_fixture_registry import key_for
from tp1_common_locked_continuation import _primitive,IncompleteInventory,need
from tp1_common_orderless_continuation import dump,digest,hash_text

TERMINAL2_RAW_MODE="ISOLATED_TERMINAL2_RAW_PREFIX_FINGERPRINT_NO_AUTHORITY"
RAW_TERMINAL2_FINGERPRINT_ONLY="RAW_TERMINAL2_FINGERPRINT_ONLY"
MAX_RAW_ROW_ASCII=1048576
MAX_RAW_TABLE_ASCII=8388608

@dataclass(frozen=True)
class Terminal2RawAudit:
    status:str
    fingerprint:str|None=None
    counts:tuple=()
    order_authorized:bool=False

def _tables(runtime,registry,source):
    g=runtime._gateway;cash=runtime._cash_gate
    # Closed fixture full rows, not production account-wide history scans.
    # Every original raw DB source used by terminal_second, typed BUY,
    # retained target, completion and current source; no arbitrary extras.
    return ((g.writer,4),(g.custody,128),(g.binding,128),(g.balance_poll_state,4),
        (g.actions,8),(g.attempts,8),(cash.cash,4),(cash.reserved,8),(g.reservations,8),
        (g.ack_bindings,8),(g.dispatch_journal,8),(runtime._buy.outcomes,8),
        (runtime._sell.outcomes,8),(runtime._inbox.lanes,32),(runtime._inbox.symbols,256),(runtime._inbox.events,256),(g.receipts,64),
        (g.cancel_proofs,8),(applications,16),(evidence,128),(cash.cash_refreshes,8),(cash.sell_cash_refreshes,8),
        (registry.native_enrollment,4),(registry.targets,4),(source,16),
        (g.us_standard_tp1_proofs,8),(g.us_standard_tp1_second_proofs,8),(g.us_standard_tp1_third_proofs,0),
        (g.local_no_send,8),(g.tqqq_cancel_proofs,8),(g.tqqq_exit_proofs,8),
        (g.us_runner_proofs,8),(g.us_runner_quote_refresh,8))

def _normalized_columns(table):
    cols=tuple(c.name for c in table.columns)
    pk=tuple(c.name for c in table.primary_key.columns)
    need(bool(pk) and len(set(map(str,cols)))==len(cols) and all(type(k) in (str,quoted_name) for k in cols+pk),
        "RAW_TERMINAL2_TABLE_KEYS_UNPROVEN")
    return tuple(map(str,cols)),tuple(map(str,pk))

def _fingerprint_rows(rows,columns,pk,table_name):
    seen=set();texts=[]
    for row in rows:
        need(all(type(k) in (str,quoted_name) for k in row),"RAW_TERMINAL2_COLUMN_UNPROVEN")
        normalized={str(k):v for k,v in row.items()}
        need(len(normalized)==len(row) and set(normalized)==set(columns),"RAW_TERMINAL2_COLUMN_UNPROVEN")
        key=tuple(normalized[k] for k in pk)
        need(all(x is not None for x in key) and key not in seen,"RAW_TERMINAL2_PK_UNPROVEN")
        seen.add(key)
        canonical=dump(_primitive(row))
        need(len(canonical)<=MAX_RAW_ROW_ASCII,"RAW_TERMINAL2_ROW_SIZE_UNPROVEN:"+table_name)
        texts.append(canonical)
    need(sum(map(len,texts))<=MAX_RAW_TABLE_ASCII,"RAW_TERMINAL2_TABLE_SIZE_UNPROVEN:"+table_name)
    # Exact old type-tagged canonical array format, preserving repeated
    # values and Unicode escaping; PK duplicate rejected above.
    return hash_text("["+",".join(sorted(texts))+"]")

@dataclass(frozen=True)
class Terminal2RawPrefixContext:
    c:object
    root_transaction:object
    nested_transaction:object
    runtime:object
    registry:object
    source_table:object
    gateway:object
    cash_gate:object
    route:object
    second:object
    source:object
    identity:SemanticActionIdentity
    buy_identity:SemanticActionIdentity
    original_receipt_digest:str
    scope:object
    symbol:str
    writer_term:int
    snapshot_id:str
    tables:tuple
    key_shapes:tuple

    @classmethod
    def bind(cls,c,*,runtime,registry,source_table,identity,symbol,writer_term,snapshot_id,mode):
        from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1FixtureRoute
        from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondFixture,USOrdinal2FixtureSource
        g=runtime._gateway;route=g._us_standard_tp1_fixture
        try:
            need(mode==TERMINAL2_RAW_MODE and c.dialect.name=="postgresql" and c.engine is g.engine and c.in_transaction()
                and c.get_transaction() is not None and type(registry) is TypedNativeTargetRegistry
                and registry.runtime is runtime and registry.g is g and registry.inbox is runtime._inbox
                and type(route) is USStandardTP1FixtureRoute and route.registry is registry and route.runtime is runtime
                and type(route.second) is USStandardTP1SecondFixture and route.second.partial_mode is True
                and type(route.second.source) is USOrdinal2FixtureSource and route.second.source.source_table is source_table,
                "RAW_TERMINAL2_CONTEXT_UNPROVEN")
            i=identity;b=registry.buy_identity
            key=key_for(runtime._scope,symbol,i.lifecycle_id)
            need(type(i) is SemanticActionIdentity and type(b) is SemanticActionIdentity
                and i.env==b.env=="practice" and i.market==b.market=="US" and i.strategy_owner==b.strategy_owner=="US_STANDARD"
                and i.action=="SELL:TAKE_PROFIT_TP1" and b.action=="ENTRY"
                and i.action_instance is None and b.action_instance is None and i.account_id==b.account_id==key["account"]
                and i.trading_epoch_id==b.trading_epoch_id==runtime._scope.epoch and i.trade_date==b.trade_date==runtime._scope.trading_date
                and i.lifecycle_id==b.lifecycle_id==key["cycle"] and registry.buy_symbol==symbol
                and type(writer_term) is int and writer_term>0 and type(snapshot_id) is str and bool(snapshot_id),
                "RAW_TERMINAL2_SCOPE_UNPROVEN")
            need(type(source_table) is sa.Table and source_table.name=="cc_v4_fixture_us_tp1_cancel_raw_source"
                and set(source_table.c.keys())=={"attempt","kind","body","digest"}
                and g.us_standard_tp1_third_proofs.name=="cc_v4_iso_us_standard_tp1_third_proof"
                and g.us_standard_tp1_third_proofs.metadata is g.metadata,
                "RAW_TERMINAL2_TABLE_IDENTITY_UNPROVEN")
            tables=_tables(runtime,registry,source_table)
            need(len({t.name for t,_ in tables})==len(tables) and all(type(t) is sa.Table for t,_ in tables),
                "RAW_TERMINAL2_TABLE_IDENTITY_UNPROVEN")
            return cls(c,c.get_transaction(),c.get_nested_transaction(),runtime,registry,source_table,g,
                runtime._cash_gate,route,route.second,route.second.source,i,b,registry.original_receipt_digest,runtime._scope,symbol,writer_term,snapshot_id,
                tables,tuple(_normalized_columns(t) for t,_ in tables))
        except (IncompleteInventory,ValueError,TypeError,KeyError,AttributeError) as exc:
            raise ValueError("exact raw terminal2 fixture context unproven") from exc

    def read(self):
        fail=lambda s:Terminal2RawAudit(s)
        try:
            c=self.c;g=self.gateway;i=self.identity
            latest=_tables(self.runtime,self.registry,self.source_table)
            need(c.dialect.name=="postgresql" and c.engine is g.engine and c.in_transaction() and c.get_transaction() is self.root_transaction
                and c.get_nested_transaction() is self.nested_transaction
                and self.runtime._gateway is g and self.runtime._cash_gate is self.cash_gate
                and g._us_standard_tp1_fixture is self.route and self.route.registry is self.registry
                and self.route.second is self.second and self.second.source is self.source
                and self.source.source_table is self.source_table and self.registry.buy_symbol==self.symbol
                and self.registry.buy_identity==self.buy_identity and self.registry.original_receipt_digest==self.original_receipt_digest
                and self.runtime._scope==self.scope
                and len(latest)==len(self.tables) and all(x is y and b==d for (x,b),(y,d) in zip(latest,self.tables))
                and tuple(_normalized_columns(t) for t,_ in latest)==self.key_shapes,"RAW_TERMINAL2_CONTEXT_UNPROVEN")
            account=dict(market="US",account=i.account_id);physical=dict(**account,symbol=self.symbol)
            w=g._locked(c,g.writer,account,"term");inv=g._locked(c,g.custody,physical,"holding")
            need(w is not None and inv is not None and w["epoch"]==i.trading_epoch_id and w["term"]==self.writer_term
                and inv["snapshot_id"]==self.snapshot_id and inv["uncertain"] is False
                and (inv["holding"],inv["orderable"])==(2,2),"RAW_TERMINAL2_CURRENT_WRITER_CUSTODY_UNPROVEN")
            b=g.binding;bk=dict(**physical,epoch=i.trading_epoch_id)
            owned=c.execute(sa.select(b).where(g._where(b,bk)).limit(2)).mappings().all()
            need(len(owned)==1 and owned[0]["owner"]=="US_STANDARD" and owned[0]["lifecycle"]==i.lifecycle_id,
                "RAW_TERMINAL2_CURRENT_OWNER_UNPROVEN")
            locked={g.writer:dict(w),g.custody:dict(inv),b:dict(owned[0])}
            fingerprints=[];counts=[]
            for (table,bound),(cols,pk) in zip(latest,self.key_shapes):
                rows=[dict(row) for row in c.execute(sa.select(table).limit(bound+1)).mappings().all()]
                if table is g.us_standard_tp1_third_proofs:
                    need(not rows,"RAW_TERMINAL2_THIRD_NOT_EMPTY")
                need(len(rows)<=bound,"RAW_TERMINAL2_TABLE_BOUND_EXCEEDED:"+table.name)
                if table in locked:
                    exact=locked[table];matches=[r for r in rows if all(r[k]==exact[k] for k in pk)]
                    need(matches==[exact],"RAW_TERMINAL2_LOCKED_ROW_CHANGED")
                if table is g.balance_poll_state:
                    need(sum(r["market"]=="US" and r["account"]==i.account_id for r in rows)==1,
                        "RAW_TERMINAL2_CURRENT_POLL_MISSING")
                counts.append((table.name,len(rows)))
                fingerprints.append((table.name,_fingerprint_rows(rows,cols,pk,table.name)))
            body=dict(kind=TERMINAL2_RAW_MODE,market="US",account=i.account_id,epoch=i.trading_epoch_id,
                cycle=i.lifecycle_id,symbol=self.symbol,action=i.action_key,term=self.writer_term,snapshot=self.snapshot_id,
                counts=counts,raw_full_rows=fingerprints)
            return Terminal2RawAudit(RAW_TERMINAL2_FINGERPRINT_ONLY,digest(body),tuple(counts))
        except IncompleteInventory as exc:return fail(str(exc))
        except (ValueError,TypeError,KeyError,IndexError,AttributeError,ArithmeticError,RuntimeError,sa.exc.SQLAlchemyError):
            return fail("RAW_TERMINAL2_SOURCE_UNPROVEN")
