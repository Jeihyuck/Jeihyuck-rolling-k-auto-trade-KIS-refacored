"""Pure extracted helper compatibility tests, no native proof/DB authority."""
import unittest
from datetime import date,datetime,timezone
from decimal import Decimal
from types import SimpleNamespace
import sqlalchemy as sa
from sqlalchemy.sql.elements import quoted_name

from tp1_common_orderless_continuation import dump,hash_text
from tp1_common_exact_raw_fingerprint import (_primitive,_normalized_columns,_fingerprint_rows,IncompleteInventory)
from tp1_common_verified_kr_fixture_tuple import (_same_objects,audit_verified_kr_second_fixture_tuple,audit_verified_kr_third_fixture_tuple)

class ExactExtractedRawFingerprintTests(unittest.TestCase):
    def test_exact_canonical_types_and_raw_array_format(self):
        dt=datetime(2026,12,28,9,31,tzinfo=timezone.utc);day=date(2026,12,28)
        body={quoted_name("label",True):"테스트", "nil":None,"bool":True,"int":17,"float":-0.0,
            "decimal":Decimal("12.00"),"time":dt,"date":day,"nested":[1,("a",False)]}
        want=["dict",{"label":["str","테스트"],"nil":["null"],"bool":["bool",True],
            "int":["int","17"],"float":["float_IEEE_exact","-0x0.0p+0"],"decimal":["Decimal","12.00"],
            "time":["datetime","2026-12-28T09:31:00+00:00"],"date":["date","2026-12-28"],
            "nested":["list",[["int","1"],["tuple",[["str","a"],["bool",False]]]]]}]
        self.assertEqual(want,_primitive(body))
        cols=tuple(body);pk=("int",);want_hash=hash_text("["+dump(want)+"]")
        self.assertEqual(want_hash,_fingerprint_rows([body],tuple(map(str,cols)),pk,"fixture"))
        self.assertEqual(hash_text("[]"),_fingerprint_rows([],tuple(map(str,cols)),pk,"fixture"))

    def test_exact_table_columns_and_reordering_and_type_mutation(self):
        t=sa.Table("raw_fixture",sa.MetaData(),sa.Column(quoted_name("id",True),sa.Integer,primary_key=True),
            sa.Column("value",sa.String))
        cols,pk=_normalized_columns(t);self.assertEqual((("id","value"),("id",)),(cols,pk))
        r1={quoted_name("id",True):1,"value":-0.0};r2={"id":2,"value":Decimal("1.0")}
        first=_fingerprint_rows([r1,r2],cols,pk,t.name)
        self.assertEqual(first,_fingerprint_rows([r2,r1],cols,pk,t.name))
        self.assertNotEqual(first,_fingerprint_rows([r1|{"value":0.0},r2],cols,pk,t.name))
        self.assertNotEqual(first,_fingerprint_rows([r1,r2|{"value":Decimal("1.00")}],cols,pk,t.name))
        self.assertNotEqual(_primitive(1),_primitive(True))
        self.assertNotEqual(_primitive((1,)),_primitive([1]))

    def test_exact_deny_nonfinite_unknown_missing_and_duplicate(self):
        for v in (float("nan"),float("inf"),Decimal("NaN"),object(),{1:"v"}):
            with self.subTest(kind=type(v).__name__),self.assertRaises(IncompleteInventory):_primitive(v)
        cols=("id","v");pk=("id",)
        for rows in ([{"id":1,"v":0},{"id":1,"v":2}],[{"id":None,"v":0}],[{"id":1}],[{"id":1,"v":0,"extra":1}]):
            with self.subTest(size=len(rows)),self.assertRaises(IncompleteInventory):_fingerprint_rows(rows,cols,pk,"fixture")

    def test_verified_tuple_shape_and_identity_only_rejects_without_market_proof(self):
        x=[];y=[]
        self.assertTrue(_same_objects((x,),(x,)))
        self.assertFalse(_same_objects((x,),(y,)))
        self.assertFalse(_same_objects([x],(x,)))
        fake=SimpleNamespace(order_authorized=True)
        for fn,n in ((audit_verified_kr_second_fixture_tuple,6),(audit_verified_kr_third_fixture_tuple,8)):
            for values in ((),[fake]*n,(fake,)*n,tuple(range(n))):
                with self.subTest(fn=fn.__name__,shape=type(values).__name__):
                    result=fn(values)
                    self.assertTrue(result.status.endswith("FIXTURE_TUPLE_UNPROVEN"))
                    self.assertFalse(result.order_authorized)
                    self.assertFalse(result.stage_completed)
