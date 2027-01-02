"""Exact original/candidate extracted PostgreSQL proof expressions, no writer authority."""
from pathlib import Path
from types import SimpleNamespace
from decimal import Decimal
from textwrap import dedent
import hashlib,ipaddress,json,os
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB,REAL

def blob(p):
    b=Path(p).read_bytes()
    return hashlib.sha1(b"blob "+str(len(b)).encode()+b"\0"+b).hexdigest()
def expression(path,conn,table,amount,qty,price):
    original=Path(path).read_text()
    start=original.index("            raw_proof_expr = self._schema.fills.c.raw_json")
    stop=original.index("            if conn.dialect.name == \"postgresql\":\n                # Use PostgreSQL-specific upsert",start)
    exact=dedent(original[start:stop])
    state={"self":SimpleNamespace(_schema=SimpleNamespace(fills=table)),"conn":conn,"sa":sa,
        "new_exact_amount":amount,"qty":qty,"price":price}
    exec(compile(exact,str(path)+":exact-original-native-proof","exec"),state)
    return sa.select(state["old_notional_text"],state["old_broker_notional"],
        state["cumulative_notional_nondecreasing"],state["cumulative_same_notional"]).select_from(table)

def outcome(c,q):
    sp=c.begin_nested()
    try:
        row=c.execute(q).one()
        return ("VALUE",tuple(str(x) if isinstance(x,Decimal) else x for x in row))
    except sa.exc.DBAPIError as e:
        return ("SQLSTATE",getattr(e.orig,"pgcode",None) or getattr(e.orig,"sqlstate",None))
    finally:sp.rollback()

def test_exact_pg_jsonb_extract_parity():
    assert sa.__version__=="2.0.46"
    original=Path(os.environ["ORIGINAL_REPOS"]);candidate=Path(os.environ["CANDIDATE_REPOS"])
    assert blob(original)=="4194fc7b59eba19894773162fafbbb13c371c3e7"
    assert blob(candidate)=="d3443ecc5f7dccb3016d4fcf679311154ac7c75b"
    assert os.environ.get("DA_JSONB_PRIVATE_PG")=="1"
    db=sa.create_engine("postgresql+psycopg2://postgres:fixture-only@127.0.0.1:5432/da_jsonb_compat_isolated")
    with db.connect() as c:
        c.exec_driver_sql("SET TRANSACTION READ ONLY")
        r=c.exec_driver_sql("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port(),current_setting('server_version_num'),current_setting('transaction_read_only'),to_regclass('public.proof_text')").one()
        peer=ipaddress.ip_interface(r[2]).ip
        assert r[0]=="da_jsonb_compat_isolated" and r[1]=="postgres" and r[3]==5432 and peer.version==4 and (peer.is_private or peer.is_loopback)
        assert 160000<=int(r[4])<170000 and r[5]=="on" and r[6] is None
    m=sa.MetaData()
    tables=[sa.Table(name,m,sa.Column("id",sa.Integer,primary_key=True),sa.Column("raw_json",typ),
        sa.Column("qty",sa.Integer,nullable=False),sa.Column("price",REAL,nullable=False)) for name,typ in (
        ("proof_text",sa.Text),("proof_json",sa.JSON),("proof_jsonb",JSONB))]
    m.create_all(db)
    cases=[
      ("nested", '{"kis_response":{"tot_ccld_amt":"1083700"}}',12,90308.3359375,Decimal("1083700")),
      ("top", '{"tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("nested_precedence", '{"kis_response":{"tot_ccld_amt":"281"},"tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("nested_null_fallback", '{"kis_response":{"tot_ccld_amt":null},"tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("nested_missing_fallback", '{"kis_response":{},"tot_ccld_amt":282}',3,94,Decimal("282")),
      ("missing", '{}',12,90308.3359375,Decimal("1083700")),
      ("sql_null", None,3,94,Decimal("282")),
      ("json_null", 'null',3,94,Decimal("282")),
      ("scalar", '"wrong-shape"',3,94,Decimal("282")),
      ("number_scalar", '282',3,94,Decimal("282")),
      ("array_root", '[{"tot_ccld_amt":"282"}]',3,94,Decimal("282")),
      ("array_nested", '{"kis_response":[{"tot_ccld_amt":"282"}],"tot_ccld_amt":"283"}',3,94,Decimal("282")),
      ("nested_scalar", '{"kis_response":"bad","tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("nested_null_object", '{"kis_response":null,"tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("object_amount", '{"kis_response":{"tot_ccld_amt":{"x":1}},"tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("array_amount", '{"tot_ccld_amt":[282]}',3,94,Decimal("282")),
      ("bool_amount", '{"tot_ccld_amt":true}',3,94,Decimal("282")),
      ("empty_amount", '{"tot_ccld_amt":""}',3,94,Decimal("282")),
      ("null_string", '{"tot_ccld_amt":"null"}',3,94,Decimal("282")),
      ("malformed_amount", '{"tot_ccld_amt":"x"}',3,94,Decimal("282")),
      ("negative", '{"tot_ccld_amt":"-1"}',3,94,Decimal("282")),
      ("fractional_bound_low", '{"tot_ccld_amt":"282.009"}',3,94,Decimal("282")),
      ("fractional_bound_high", '{"tot_ccld_amt":"282.011"}',3,94,Decimal("282")),
      ("numeric_round", '{"tot_ccld_amt":"282.000000009"}',3,94,Decimal("282")),
      ("numeric_overflow", '{"tot_ccld_amt":"1000000000000000000000000000000000"}',3,94,Decimal("282")),
      ("scientific", '{"tot_ccld_amt":"2.82e2"}',3,94,Decimal("282")),
      ("duplicate_json", '{"tot_ccld_amt":"281","tot_ccld_amt":"282"}',3,94,Decimal("282")),
      ("top_zero", '{"tot_ccld_amt":0}',3,94,Decimal("282")),
      ("malformed_raw", '{not-json',3,94,Decimal("282")),
      ("empty_raw", '',3,94,Decimal("282")),
      ("fallback_no_exact", '{"other":5}',12,90308.3359375,None),
    ]
    all_results=[]
    with db.begin() as c:
        for table in tables:
            for index,(name,raw,qty,price,new_amount) in enumerate(cases,1):
                sp=c.begin_nested()
                try:
                    if raw is None:
                        val=sa.null()
                    elif table.name=="proof_text":
                        val=sa.literal(raw)
                    else:val=sa.cast(sa.literal(raw),table.c.raw_json.type)
                    c.execute(sa.insert(table).values(id=index,raw_json=val,qty=qty,price=price))
                except sa.exc.DBAPIError as e:
                    sp.rollback()
                    assert table.name!="proof_text" and name in ("malformed_raw","empty_raw")
                    all_results.append(dict(table=table.name,case=name,insert_sqlstate=getattr(e.orig,"pgcode",None)));continue
                else:sp.commit()
                old=outcome(c,expression(original,c,table,new_amount,qty,price).where(table.c.id==index))
                new=outcome(c,expression(candidate,c,table,new_amount,qty,price).where(table.c.id==index))
                print("DA_JSONB_EXPR_PAIR "+json.dumps(dict(table=table.name,case=name,old=old,new=new),sort_keys=True,default=str))
                assert old==new,(table.name,name,old,new)
                assert old[0]=="VALUE" or old[1] in ("22P02","22003"),(table.name,name,old)
                if name in ("nested","top","nested_precedence","nested_null_fallback","nested_missing_fallback","nested_scalar","nested_null_object","array_nested"):
                    expect={"nested":"1083700","top":"282","nested_precedence":"281","nested_null_fallback":"282",
                        "nested_missing_fallback":"282","nested_scalar":"282","nested_null_object":"282","array_nested":"283"}[name]
                    assert old[0]=="VALUE" and old[1][0]==expect,(table.name,name,old)
                if name in ("sql_null","json_null","missing","scalar","number_scalar","array_root","fallback_no_exact"):
                    assert old[0]=="VALUE" and old[1][0] is None,(table.name,name,old)
                all_results.append(dict(table=table.name,case=name,result=old))
    assert len(all_results)==len(cases)*len(tables)
    print("DA_JSONB_EXPR_SUMMARY "+json.dumps(dict(cases=len(cases),tables=len(tables),comparisons=sum("result" in x for x in all_results),
        insert_denials=sum("insert_sqlstate" in x for x in all_results),production=False,source_auth=False),sort_keys=True))
    db.dispose()
