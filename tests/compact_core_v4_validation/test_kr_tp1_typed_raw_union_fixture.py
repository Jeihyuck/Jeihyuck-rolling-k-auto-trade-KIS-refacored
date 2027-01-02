"""Standalone exact original raw type/value/fingerprint parity before use
in any guard. Actual native selected scratch lifecycle and SQL edge cases.
"""
from datetime import date,datetime,timezone,timedelta
from decimal import Decimal
from unittest.mock import patch
import json
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from test_kr_tp1_third_prior_apply_fixture import KRPriorApplyFaults
from kr_tp1_third_snapshot_fixture import tables
from kr_tp1_third_final_fixture import THIRD_SPEC
from kr_tp1_selected_cancel_fixture import one,FillCapture
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_typed_raw_union_fixture import FreshTypedUnion,independent_original_rows,assert_exact_parity
from tp1_common_exact_raw_fingerprint import _normalized_columns,_fingerprint_rows
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence

class KRRawUnionParity(KRPriorApplyFaults):
    def read_count(self,c,call):
        queries=[]
        def before(conn,cursor,statement,parameters,context,executemany):
            if conn is c:queries.append(statement.lstrip().split(None,1)[0].upper())
        sa.event.listen(self.engine,"before_cursor_execute",before)
        try:value=call()
        finally:sa.event.remove(self.engine,"before_cursor_execute",before)
        return value,queries

    def parity(self,c,plan,ts):
        old,q1=self.read_count(c,lambda:independent_original_rows(c,ts))
        got,q2=self.read_count(c,lambda:plan.read(c,ts,with_fingerprints=True));new,fps=got
        self.assertEqual(["SELECT"]*len(ts),q1)
        self.assertEqual(["SELECT"],q2)
        assert_exact_parity(old,new,ts)
        for tab,_ in ts:
            cols,pk=_normalized_columns(tab)
            self.assertEqual(fps[tab.name],_fingerprint_rows(old[tab.name],cols,pk,tab.name))
        return new,fps

    def test_actual_fresh_raw38_pending_provisional_and_terminal_exact_parity(self):
        rr,ack,book=self.pending_third();m=self.third;ts=tables(m)
        self.assertEqual(38,len(ts));plan=FreshTypedUnion(self.engine,ts)
        with self.engine.begin() as c:
            m.locked(c)
            _,before=self.parity(c,plan,ts)
            raw=one(c,self.g.receipts,digest=rr);_,_,obs,_,_=_decode_sell_receipt(raw,rr)
            key=canonical_settlement_key(obs);eid=_evidence_id(obs)
            self.assertIsNone(one(c,applications,settlement_key=key));self.assertIsNone(one(c,evidence,evidence_id=eid))
            # Fresh mutated raw snapshot is not omitted by the fused query;
            # independent old row read sees same exact changed fingerprint.
            tab=m.second.cancel_sidecar
            with c.begin_nested() as sp:
                c.execute(tab.update().where(tab.c.attempt_id==SPEC.attempt).values(digest="e"*64))
                _,changed=self.parity(c,plan,ts);self.assertNotEqual(before[tab.name],changed[tab.name]);sp.rollback()
            self.assertEqual(before,self.parity(c,plan,ts)[1])
        prior=m.second.prior;original=prior.verify_cancelled;seen=[]
        def observe(c,cap,src):
            if m.atomic_apply.get() is not None and not seen:
                # True original provisional INSERT1+1 and native same writer
                # context, before own economic DML. No cache/short-circuit.
                self.assertIs(m.atomic_apply.get()[0],c)
                self.assertIsNotNone(one(c,applications,settlement_key=key));self.assertIsNotNone(one(c,evidence,evidence_id=eid))
                _,fps=self.parity(c,plan,ts);seen.append(fps)
            return original(c,cap,src)
        with m.installed(),patch.object(prior,"verify_cancelled",new=observe):
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
        self.assertEqual(1,len(seen));self.assertNotEqual(before[applications.name],seen[0][applications.name])
        self.assertNotEqual(before[evidence.name],seen[0][evidence.name])
        h=self.custody();self.assertEqual((0,True),(h["holding"],h["uncertain"]))
        m.closed[THIRD_SPEC.stage]=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
        m.balance=self.fresh(0)
        self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
        with self.engine.begin() as c:
            m.locked(c);_,terminal=self.parity(c,plan,ts)
        self.assertNotEqual(seen[0][applications.name],terminal[applications.name])
        self.assertNotEqual(seen[0][self.g.receipts.name],terminal[self.g.receipts.name])
        self.assertNotEqual(before[self.g.custody.name],terminal[self.g.custody.name])
        print("KR_TP1_FRESH_RAW38_UNION_PARITY",json.dumps(dict(tables=38,old_selects=38,new_selects=1,
            slots=len(plan.slot_types),pending_provisional_terminal_exact_python_value_types_and_fingerprints=True,
            actual_prior_mutation_restore_visible=True,old_native_economic_apply_unchanged=True,real_orders=0,authority=False),sort_keys=True))

    def test_actual_typed_slots_edges_empty_limits_and_malformed_tag_guards(self):
        md=sa.MetaData()
        a=sa.Table("cc_v4_fixture_raw_union_edge_a",md,
            sa.Column("id",sa.String,primary_key=True),sa.Column("text",sa.Text),sa.Column("bounded",sa.String(7)),
            sa.Column("j",sa.JSON(none_as_null=False)),sa.Column("jn",sa.JSON(none_as_null=True)),
            sa.Column("n",sa.Numeric(18,6)),sa.Column("n0",sa.Numeric(20,0)),sa.Column("f",sa.Float),
            sa.Column("fd",sa.Float(asdecimal=True,decimal_return_scale=4)),
            sa.Column("when",sa.DateTime(timezone=True)),sa.Column("naive",sa.DateTime(timezone=False)),
            sa.Column("day",sa.Date),sa.Column("on",sa.Boolean),sa.Column("big",sa.BigInteger),
            *([sa.Column("jb",JSONB)] if self.engine.dialect.name=="postgresql" else []))
        b=sa.Table("cc_v4_fixture_raw_union_edge_b",md,sa.Column("id",sa.Integer,primary_key=True),
            sa.Column("n",sa.Numeric(18,6)),sa.Column("j",sa.JSON),sa.Column("text",sa.Text))
        empty=sa.Table("cc_v4_fixture_raw_union_edge_empty",md,sa.Column("id",sa.Integer,primary_key=True))
        md.create_all(self.engine)
        try:
            with self.engine.begin() as c:
                v=dict(id="a",text="한국장 \"quoted\"\n",bounded="한글",j={"number":1,"float":-0.0,"array":[True,None,""]},
                    jn=None,n=Decimal("12345678.000001"),n0=Decimal("9007199254740991"),f=-0.0,fd=1.234567,
                    when=datetime(2026,12,24,10,0,0,123456,tzinfo=timezone(timedelta(hours=9))),
                    naive=datetime(2026,12,24,10,0,0,654321),day=date(2026,12,24),on=True,big=9007199254740991)
                if self.engine.dialect.name=="postgresql":v["jb"]={"nested":[1,None,False]}
                c.execute(a.insert().values(**v))
                c.execute(a.insert().values(**(v|dict(id="b",j=sa.null(),jn=sa.JSON.NULL,n=Decimal("-0.000001"),f=0.0,on=False))))
                c.execute(b.insert().values(id=1,n=Decimal("0.000001"),j=sa.JSON.NULL,text=None))
                ts=((a,8),(b,8),(empty,8));plan=FreshTypedUnion(self.engine,ts)
                got,_=self.parity(c,plan,ts);self.assertEqual([] ,got[empty.name])
                self.assertEqual((2,1,0),tuple(len(got[t.name]) for t,_ in ts))
                # Original raw Python result processors distinguish types /
                # precision / clock semantics, and parity compares type-tag
                # exact primitive body, not numeric equality alone.
                self.assertIsInstance(got[a.name][0]["n"],Decimal)
                self.assertIsInstance(got[a.name][0]["day"],date)
                rows=c.execute(plan.statement).all();first=tuple(rows[0])
                with self.assertRaises(ValueError):plan.decode([(999,)+first[1:]])
                eidx=2;used=set(plan.plans[eidx].slots);unused=next(n for n in range(len(plan.slot_types)) if n not in used)
                fake=[None]*(1+len(plan.slot_types));fake[0]=eidx;fake[1+plan.plans[eidx].slots[0]]=1;fake[1+unused]="not-null"
                with self.assertRaises(ValueError):plan.decode([tuple(fake)])
                with self.assertRaises(ValueError):plan.decode([first,first])
                too_small=((a,1),(b,8),(empty,8));limited=FreshTypedUnion(self.engine,too_small)
                with self.assertRaises(ValueError):limited.read(c,too_small)
                with self.assertRaises(ValueError):FreshTypedUnion(self.engine,((a,8),(a,8)))
                with self.assertRaises(ValueError):plan.read(c,((b,8),(a,8),(empty,8)))
                unsupported=sa.Table("cc_v4_fixture_raw_union_unsupported",sa.MetaData(),
                    sa.Column("id",sa.Integer,primary_key=True),sa.Column("bytes",sa.LargeBinary))
                with self.assertRaises(ValueError):FreshTypedUnion(self.engine,((a,8),(unsupported,8)))
            print("KR_TP1_FRESH_RAW_UNION_EDGE_PARITY",json.dumps(dict(engine=self.engine.dialect.name,
                slots=len(plan.slot_types),distinct_type_groups=len(set(plan.slot_keys)),empty_group_retained=True,
                overflow_duplicate_unknown_nonnull_unused_wrong_schema_unsupported_denied=True,
                actual_json_null_sql_null_date_datetime_decimal_float_boolean_text_big_integer_parity=True,
                jsonb_distinct_type_test=self.engine.dialect.name=="postgresql",authority=False),sort_keys=True))
        finally:md.drop_all(self.engine)
