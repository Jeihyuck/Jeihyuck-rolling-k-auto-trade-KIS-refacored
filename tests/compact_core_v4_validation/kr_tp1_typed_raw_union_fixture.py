"""Validation-only same-writer fresh typed row projection for bounded scratch
raw guard. No data/row cache, no native source/claim/order authority.
"""
from dataclasses import dataclass
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from tp1_common_exact_raw_fingerprint import _normalized_columns,_fingerprint_rows,_primitive
from tp1_common_orderless_continuation import dump
from kr_tp1_selective_fake_execution_fixture import need

# Explicit original fixture schema types and exact built-in edge cases.
# TypeDecorator/custom/unknown types cannot share a processor slot.
KNOWN=tuple({getattr(sa,n) for n in (
    "Integer","BigInteger","SmallInteger","Boolean","String","Text","Unicode","UnicodeText",
    "Numeric","Float","Date","DateTime","JSON","INTEGER","BIGINT","SMALLINT","BOOLEAN",
    "CHAR","VARCHAR","NCHAR","NVARCHAR","TEXT","NUMERIC","DECIMAL","FLOAT","REAL","DATE","DATETIME",
    "TIMESTAMP","DOUBLE","DOUBLE_PRECISION") if hasattr(sa,n)}|{JSONB})

def type_key(t,dialect):
    need(type(t) in KNOWN)
    key=t._static_cache_key
    need(type(key) is tuple and len(key)>0 and key[0] is type(t))
    hash(key) # exact immutable known type configuration
    return type(t),key,str(t.compile(dialect=dialect))

@dataclass(frozen=True)
class TableProjection:
    table:sa.Table
    bound:int
    columns:tuple
    primary_key:tuple
    slots:tuple

class FreshTypedUnion:
    """Immutable schema-only plan. Every read issues a FRESH complete SQL.
    Per-table limit is applied inside each independent subquery before UNION.
    All raw results processed using exact original per-slot SQLAlchemy type.
    """
    def __init__(self,engine,tables):
        need(engine.dialect.name in ("postgresql","sqlite") and type(tables) is tuple and 2<=len(tables)<=64)
        self.engine=engine;self.dialect=engine.dialect;self.tables=tables
        need(len({id(t) for t,_ in tables})==len(tables)==len({t.name for t,_ in tables}))
        groups={};bytable=[]
        for table,bound in tables:
            need(type(table) is sa.Table and type(bound) is int and 1<=bound<=512)
            cols,pk=_normalized_columns(table)
            counts={};mapping=[]
            for name in cols:
                typ=table.c[name].type;k=type_key(typ,self.dialect);n=counts.get(k,0);counts[k]=n+1
                if k not in groups:groups[k]=[]
                if n==len(groups[k]):groups[k].append(typ)
                need(n<len(groups[k]) and type_key(groups[k][n],self.dialect)==k)
                mapping.append((k,n))
            bytable.append((table,bound,cols,pk,tuple(mapping)))
        self.slot_types=tuple(typ for ts in groups.values() for typ in ts)
        self.slot_keys=tuple(type_key(t,self.dialect) for t in self.slot_types)
        allslots={(k,n):idx for idx,(k,n) in enumerate((k,n) for k,ts in groups.items() for n in range(len(ts)))}
        need(len(allslots)==len(self.slot_types) and 0<len(allslots)<=256)
        plans=[];branches=[]
        for idx,(table,bound,cols,pk,mapping) in enumerate(bytable):
            slots=tuple(allslots[k] for k in mapping)
            need(len(set(slots))==len(cols) and all(type_key(table.c[name].type,self.dialect)==self.slot_keys[slot] for name,slot in zip(cols,slots)))
            plans.append(TableProjection(table,bound,cols,pk,slots))
            limited=sa.select(*[table.c[name] for name in cols]).limit(bound+1).subquery("limited_"+str(idx))
            actual={slot:limited.c[name] for name,slot in zip(cols,slots)}
            values=[sa.literal(idx,type_=sa.Integer()).label("table_tag")]
            for n,typ in enumerate(self.slot_types):
                expr=actual[n] if n in actual else sa.cast(sa.null(),typ)
                values.append(expr.label("slot_"+str(n)))
            branches.append(sa.select(*values).select_from(limited))
        self.plans=tuple(plans);self.statement=sa.union_all(*branches)
        selected=tuple(self.statement.selected_columns)
        need(len(selected)==len(self.slot_types)+1 and type(selected[0].type) is sa.Integer
            and tuple(type_key(col.type,self.dialect) for col in selected[1:])==self.slot_keys)
        self.max_rows=sum(p.bound+1 for p in self.plans)

    def validate_schema(self,c,tables):
        need(c.engine is self.engine and c.in_transaction() and c.get_transaction() is not None
            and c.dialect is self.dialect and type(tables) is tuple and len(tables)==len(self.plans))
        for (table,bound),plan in zip(tables,self.plans):
            need(table is plan.table and bound==plan.bound and _normalized_columns(table)==(plan.columns,plan.primary_key)
                and all(type_key(table.c[name].type,self.dialect)==self.slot_keys[slot] for name,slot in zip(plan.columns,plan.slots)))

    def decode(self,rows,*,with_fingerprints=False):
        # Always include every expected table, even an empty one; tags and
        # unused placeholders exact, never derive table set from returned rows.
        out=[[] for _ in self.plans]
        need(len(rows)<=self.max_rows)
        for row in rows:
            values=tuple(row);need(len(values)==1+len(self.slot_types))
            tag=values[0];need(type(tag) is int and 0<=tag<len(self.plans))
            plan=self.plans[tag];used=set(plan.slots);raw=values[1:]
            need(all(v is None for n,v in enumerate(raw) if n not in used))
            data={name:raw[slot] for name,slot in zip(plan.columns,plan.slots)}
            need(len(data)==len(plan.columns));out[tag].append(data)
            need(len(out[tag])<=plan.bound) # bound+1 means unproven inventory
        result={};fingerprints={}
        for plan,group in zip(self.plans,out):
            fp=_fingerprint_rows(group,plan.columns,plan.primary_key,plan.table.name)
            result[plan.table.name]=group;fingerprints[plan.table.name]=fp
        return (result,fingerprints) if with_fingerprints else result

    def read(self,c,tables,*,with_fingerprints=False):
        self.validate_schema(c,tables)
        # One original fresh database statement, all rows bounded per table.
        # No previous results retained by the plan.
        return self.decode(c.execute(self.statement).all(),with_fingerprints=with_fingerprints)

def independent_original_rows(c,tables):
    out={}
    for table,bound in tables:
        cols,pk=_normalized_columns(table)
        rows=[dict(x) for x in c.execute(sa.select(table).limit(bound+1)).mappings().all()]
        need(len(rows)<=bound)
        _fingerprint_rows(rows,cols,pk,table.name);out[table.name]=rows
    return out

def assert_exact_parity(original,fused,tables):
    need(type(original) is type(fused) is dict and set(original)==set(fused)=={t.name for t,_ in tables})
    for table,bound in tables:
        cols,pk=_normalized_columns(table);a=original[table.name];b=fused[table.name]
        need(len(a)==len(b)<=bound and sorted(dump(_primitive(row)) for row in a)==sorted(dump(_primitive(row)) for row in b)
            and _fingerprint_rows(a,cols,pk,table.name)==_fingerprint_rows(b,cols,pk,table.name))
