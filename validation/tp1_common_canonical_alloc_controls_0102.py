"""Validation-only exact digest and per-field copy parity controls."""
from datetime import date,datetime,timezone
from decimal import Decimal
from math import copysign
import sqlalchemy as sa
from sqlalchemy.sql.elements import quoted_name
import tp1_common_locked_continuation as common

def check_exact_canonical_allocation(unittest_case):
    check=unittest_case
    values={"unicode":"한글 🧪","quoted":quoted_name("schema value",True),"p0":0.0,"n0":-0.0,
            "decimal":Decimal("1.2300"),"exponent":Decimal("1E+4"),"date":date(2026,12,28),
            "clock":datetime(2026,12,28,15,1,tzinfo=timezone.utc),"list":[None,True,False,1],
            quoted_name("key",False):{"nested":("A","B")}}
    cases=([],[values],[{"x":2},{"x":1},{"x":2}],[values,{"unicode":"🐈"}],
        [{"float":-0.0},{"float":0.0},{"float":-0.0}],
        [{"n":Decimal("-0.00")},{"n":Decimal("0E+3")},{"n":Decimal("0.00")}])
    for rows in cases:
        with common.raw_allocation_mode(False):
            old=common._rows_digest(iter(rows))
            old_reversed=common._rows_digest(iter(reversed(rows)))
        with common.raw_allocation_mode(True):
            new=common._rows_digest(iter(rows))
            new_reversed=common._rows_digest(iter(reversed(rows)))
        check.assertEqual((old,old_reversed),(new,new_reversed))
        check.assertEqual(old,new_reversed)
    failures=([{"x":float("nan")}],[{"x":float("inf")}],[{"x":Decimal("NaN")}],
        [{42:"bad"}],[{"x":object()}],[{"x":float("inf")},{"x":object()}],
        [{"x":object()},{"x":float("inf")}])
    for rows in failures:
        errors=[]
        for mode in (False,True):
            with common.raw_allocation_mode(mode):
                with check.assertRaises(common.IncompleteInventory) as e:
                    common._rows_digest(iter(rows))
                errors.append((type(e.exception),str(e.exception)))
        check.assertEqual(errors[0],errors[1])
        check.assertFalse(common._raw_allocation_fast.get())
    # Original row extractor deepcopies each field independently, even
    # when two DB column values share a mutable object in this synthetic
    # control. Candidate may not share them with raw or callback views.
    class Probe:
        copies=0
        def __init__(self):
            self.marker=[]
        def __deepcopy__(self,memo):
            type(self).copies+=1
            out=Probe();out.marker=list(self.marker);return out
    table=sa.Table("fixture_allocation_copy_control",sa.MetaData(),
        sa.Column("id",sa.Integer,primary_key=True),sa.Column("a",sa.JSON),sa.Column("b",sa.JSON),
        sa.Column("quoted",sa.String),sa.Column("clock",sa.String),sa.Column("leaf",sa.String),
        sa.Column("decimal",sa.String),sa.Column("date",sa.String),sa.Column("signed",sa.String),
        sa.Column("object",sa.String))
    shared={"nested":[1,2]};probe=Probe()
    raw={table.c.id:1,table.c.a:shared,table.c.b:shared,
        table.c.quoted:quoted_name("value",True),table.c.clock:datetime(2026,12,28,tzinfo=timezone.utc),
        table.c.leaf:"text",table.c.decimal:Decimal("1.00"),table.c.date:date(2026,12,28),
        table.c.signed:-0.0,table.c.object:probe}
    extracted=[]
    for mode in (False,True):
        with common.raw_allocation_mode(mode):
            copied=common._extract(raw,table);extracted.append(copied)
            check.assertIsNot(copied["a"],shared);check.assertIsNot(copied["b"],shared)
            check.assertIsNot(copied["a"],copied["b"])
            check.assertIsNot(copied["object"],probe)
            copied["a"]["nested"].append(3);copied["object"].marker.append("change")
            check.assertEqual({"nested":[1,2]},shared);check.assertEqual({"nested":[1,2]},copied["b"])
            check.assertEqual([],probe.marker)
            check.assertEqual(-1.0,copysign(1.0,copied["signed"]))
            check.assertIsNone(common._extract(raw|{table.c.id:None},table))
    check.assertEqual(2,Probe.copies)
    check.assertEqual({k:v for k,v in extracted[0].items() if k!="object"},
        {k:v for k,v in extracted[1].items() if k!="object"})
    check.assertEqual(extracted[0]["object"].marker,extracted[1]["object"].marker)
    check.assertFalse(common._raw_allocation_fast.get())
    return dict(canonical_cases=len(cases),error_cases=len(failures),independent_nested_column_copies=True,
        unknown_copy_preserved=True,negative_zero_preserved=True,mode_restored=True)
