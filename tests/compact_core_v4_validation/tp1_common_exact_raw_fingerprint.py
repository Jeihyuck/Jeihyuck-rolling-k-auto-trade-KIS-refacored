"""Exact pure validation-only raw row fingerprint shared by market fixtures.

Extracted without algorithm change from independently validated US helper
blob 0a80dd9bc73853b8c533384af512427f30874ae7 and original type-tagged
inventory blob 3390fe5cbf713ecdc74db10a5efa967033497c77. No DB query,
lock, source authentication, market decision, claim or order authority.
Market adapters own exact table identity/cap, bounded SELECT, same-writer
before/after and final source proof. This only canonicalizes supplied rows.
"""
from datetime import date,datetime
from decimal import Decimal
from math import isfinite
from sqlalchemy.sql.elements import quoted_name
from tp1_common_orderless_continuation import dump,hash_text

MAX_RAW_ROW_ASCII=1048576
MAX_RAW_TABLE_ASCII=8388608

class IncompleteInventory(ValueError):
    pass


def need(condition,status):
    if not condition:raise IncompleteInventory(status)


def _primitive(v):
    if v is None:return ["null"]
    if type(v) is bool:return ["bool",v]
    if type(v) is int:return ["int",str(v)]
    if type(v) in (str,quoted_name):return ["str",str(v)]
    if type(v) is float:
        need(isfinite(v),"INVENTORY_VALUE_NONFINITE_FLOAT")
        return ["float_IEEE_exact",v.hex()]
    if type(v) is Decimal:
        need(v.is_finite(),"INVENTORY_VALUE_NONFINITE_DECIMAL")
        return ["Decimal",str(v)]
    if type(v) is datetime:return ["datetime",v.isoformat()]
    if type(v) is date:return ["date",v.isoformat()]
    if type(v) is dict:
        normal={}
        for k,value in v.items():
            # SQLAlchemy Column.name/RowMapping keys are frequently exact
            # quoted_name string subclasses; use their literal label, never
            # generic str() on arbitrary key objects or numeric coercion.
            need(type(k) in (str,quoted_name),"INVENTORY_KEY_UNPROVEN:"+type(k).__name__)
            label=str(k)
            need(label not in normal,"INVENTORY_KEY_COLLISION")
            normal[label]=_primitive(value)
        return ["dict",normal]
    if type(v) in (list,tuple):return [type(v).__name__,[_primitive(x) for x in v]]
    # No repr, float-to-decimal coercion or hidden objects in the canonical
    # DB witness. Finite binary floats above retain their exact IEEE value.
    # Report only type, never raw field/content.
    raise IncompleteInventory("INVENTORY_VALUE_UNPROVEN:"+type(v).__name__)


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

