"""Validation-only exact PG JSON journal predicate differential.
No runtime replacement or source authority. Synthetic structural rows in private PG.
"""
from hashlib import sha256
from math import ceil
from time import perf_counter_ns
import json,os,re
import sqlalchemy as sa
from test_reservation_gateway import ReservationGatewayContract

FIELDS=("market","account_scope","symbol","client_key","position_cycle_id","attempt_id","action_key","side")
# Native PostgreSQL JSON, not a global JSONB cast. CASE preserves null/type
# and scope order; any PostgreSQL lexical extraction error stays explicit.
BAD_SHAPE=" OR ".join(f"json_typeof(body->'{k}') IS DISTINCT FROM 'string' OR COALESCE(body->>'{k}','') = ''" for k in FIELDS)
SQL="""WITH raw_journal AS (
 SELECT attempt_id,action_key,status,kr_native_intent AS body
 FROM cc_v4_iso_dispatch
)
SELECT EXISTS (SELECT 1 FROM raw_journal WHERE CASE
 WHEN attempt_id COLLATE "C" = :attempt OR action_key COLLATE "C" = :action THEN TRUE
 WHEN body IS NULL OR json_typeof(body)='null' THEN status COLLATE "C" IN ('POSSIBLE_SEND','FAKE_ACK_LOST')
 WHEN json_typeof(body) IS DISTINCT FROM 'object' THEN TRUE
 WHEN """+BAD_SHAPE+""" THEN TRUE
 WHEN (body->>'market') COLLATE "C" <> 'KR' OR (body->>'account_scope') COLLATE "C" <> :account THEN FALSE
 WHEN (body->>'side') COLLATE "C" NOT IN ('BUY','SELL') THEN TRUE
 WHEN (body->>'attempt_id') COLLATE "C" IS DISTINCT FROM attempt_id COLLATE "C"
   OR (body->>'action_key') COLLATE "C" IS DISTINCT FROM action_key COLLATE "C" THEN TRUE
 WHEN (body->>'side') COLLATE "C" = 'BUY' AND (
   json_typeof(body->'event_id') IS DISTINCT FROM 'string'
   OR char_length(body->>'event_id') IS DISTINCT FROM 64
   OR (body->>'event_id') COLLATE "C" ~ '[^0-9a-f]') THEN TRUE
 WHEN (body->>'symbol') COLLATE "C" = :symbol
   OR (body->>'client_key') COLLATE "C" = :client
   OR (body->>'position_cycle_id') COLLATE "C" = :cycle
   OR (json_typeof(body->'event_id')='string' AND (body->>'event_id') COLLATE "C" = :event) THEN TRUE
 ELSE FALSE END)
"""

def conflict(row,p):
    # Exact current validation continuation journal loop (plus outer anchor).
    outer,action,state,body=row
    if outer==p["attempt"] or action==p["action"]:return True
    if body is None:return state in ("POSSIBLE_SEND","FAKE_ACK_LOST")
    if type(body) is not dict or not all(type(body.get(k)) is str and body[k] for k in FIELDS):return True
    if body["market"]!="KR" or body["account_scope"]!=p["account"]:return False
    if body["side"] not in ("BUY","SELL") or (body["attempt_id"],body["action_key"])!=(outer,action):return True
    if body["side"]=="BUY" and not (type(body.get("event_id")) is str and re.fullmatch("[0-9a-f]{64}",body["event_id"])):return True
    return body["symbol"]==p["symbol"] or body["client_key"]==p["client"] or body["position_cycle_id"]==p["cycle"] or body.get("event_id")==p["event"]

def old_read(c,j,p):
    return any(conflict(row,p) for row in c.execute(sa.select(j.c.attempt_id,j.c.action_key,j.c.status,j.c.kr_native_intent)))

def sql_read(c,p):return c.execute(sa.text(SQL),p).scalar_one()

def valid_body(p,outer,action,**changes):
    return dict(market="KR",account_scope=p["account"],symbol="006000",client_key="unrelated-client",
        position_cycle_id="unrelated-cycle",attempt_id=outer,action_key=action,side="BUY",event_id="f"*64)|changes

class JournalPredicateDifferential(ReservationGatewayContract):
    def setUp(self):
        if os.environ.get("CC_V4_ISOLATED_PG")!="1":self.skipTest("exact private PG")
        super().setUp()
        self.p=dict(account=self.account,symbol="005930",client="wanted-client",cycle="newA",event="1"*64,
            attempt="wanted-attempt",action="a"*64)
    def row_values(self,label,state="POSSIBLE_SEND",*,outer=None,action=None):
        return dict(attempt_id=outer or "prior-"+label,action_key=action or sha256(("action:"+label).encode()).hexdigest(),
            token_digest="2"*64,writer_term=1,snapshot_id="snap",status=state)
    def insert_raw(self,c,row,raw):
        c.execute(sa.text("""INSERT INTO cc_v4_iso_dispatch
            (attempt_id,action_key,token_digest,writer_term,snapshot_id,status,kr_native_intent)
            VALUES (:attempt_id,:action_key,:token_digest,:writer_term,:snapshot_id,:status,cast(:raw as json))"""),row|{"raw":raw})
    def one(self,c,label,*,state="POSSIBLE_SEND",outer=None,action=None,mutator=None,body_spec="valid",expected=None,lexical=False):
        j=self.g.dispatch_journal;p=self.p
        row=self.row_values(label,state,outer=outer,action=action)
        c.execute(j.delete())
        body=valid_body(p,row["attempt_id"],row["action_key"])
        if mutator is not None:body=mutator(body)
        if body_spec=="sql_null":c.execute(j.insert().values(**row,kr_native_intent=sa.null()))
        elif body_spec=="json_null":c.execute(j.insert().values(**row,kr_native_intent=None))
        elif body_spec=="raw":
            try:
                with c.begin_nested():self.insert_raw(c,row,body)
            except sa.exc.DBAPIError as ex:
                if not lexical:raise
                self.lexical.append((label,None,"INSERT_REJECTED",getattr(ex.orig,"pgcode",None)));return
        else:c.execute(j.insert().values(**row,kr_native_intent=body))
        try:
            with c.begin_nested():
                dbrow=c.execute(sa.select(j.c.attempt_id,j.c.action_key,j.c.status,j.c.kr_native_intent)).one()
                old=conflict(dbrow,p)
        except (ValueError,UnicodeError,sa.exc.DBAPIError) as ex:
            if not lexical:raise
            # No original Python accepted-row claim if PG or its decoder
            # refuses the original stored JSON before the predicate.
            self.lexical.append((label,None,"OLD_DECODE_ERROR",type(ex).__name__));return
        if expected is not None:self.assertIs(expected,old,label)
        try:
            # Diagnostic only: don't poison entire disposable transaction on
            # PostgreSQL JSON lexical incompatibility. No runtime fallback.
            with c.begin_nested():new=sql_read(c,p)
        except sa.exc.DBAPIError as ex:
            code=getattr(ex.orig,"pgcode",None) or getattr(ex.orig,"sqlstate",None)
            if not lexical:raise
            self.lexical.append((label,old,"SQL_ERROR",code));return
        self.assertIs(old,new,label)
        if lexical:self.lexical.append((label,old,"PARITY",None))
        else:self.regular+=1
    def test_exact_json_predicate(self):
        self.regular=0;self.lexical=[];j=self.g.dispatch_journal;p=self.p
        with self.engine.begin() as c:
            writer=self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term");self.assertEqual(1,writer["term"])
            self.one(c,"healthy-buy",expected=False)
            self.one(c,"healthy-sell",mutator=lambda b:b|{"side":"SELL","event_id":None},expected=False)
            self.one(c,"outer-id",outer=p["attempt"],expected=True)
            self.one(c,"outer-action",action=p["action"],expected=True)
            for status in ("POSSIBLE_SEND","FAKE_ACK_LOST","ACK_BOUND","LOCAL_NO_SEND","OTHER"):
                for kind in ("sql_null","json_null"):
                    self.one(c,kind+"-"+status,state=status,body_spec=kind,expected=status in ("POSSIBLE_SEND","FAKE_ACK_LOST"))
            for i,v in enumerate(("",False,True,0,1,1.2,[],[{}],{})):
                self.one(c,"scalar-"+str(i),mutator=lambda b,v=v:v,expected=True)
            for field in FIELDS:
                for foreign in (False,True):
                    for i,v in enumerate((None,False,True,0,1,1.2,[],{},"")):
                        def mutate(b,field=field,foreign=foreign,v=v):
                            if foreign:b["market"]="US"
                            b[field]=v;return b
                        self.one(c,f"bad-{field}-{foreign}-{i}",mutator=mutate,expected=True)
                    def missing(b,field=field,foreign=foreign):
                        if foreign:b["market"]="US"
                        b.pop(field);return b
                    self.one(c,f"missing-{field}-{foreign}",mutator=missing,expected=True)
            for label,changes,expected in (
                ("foreign-side",{"market":"US","side":"UNKNOWN"},False),
                ("foreign-account",{"account_scope":"other","side":"UNKNOWN"},False),
                ("foreign-mismatch",{"market":"US","attempt_id":"other","event_id":False},False),
                ("fullwidth-market",{"market":"ＫＲ","side":"UNKNOWN"},False),
                ("whitespace-scope",{"market":" ","side":"UNKNOWN"},False),
                ("current-bad-side",{"side":"UNKNOWN"},True),
                ("current-inner-attempt",{"attempt_id":"other"},True),
                ("current-inner-action",{"action_key":"other"},True),
                ("target-physical",{"symbol":p["symbol"]},True),
                ("target-client",{"client_key":p["client"]},True),
                ("target-cycle",{"position_cycle_id":p["cycle"]},True),
                ("target-event",{"event_id":p["event"]},True),
            ):self.one(c,label,mutator=lambda b,ch=changes:b|ch,expected=expected)
            events=(None,False,True,0,1,int(p["event"]),[],{},"","f"*63,"f"*65,"F"*64,"f"*63+"\n","é"*64,
                    p["event"],"f"*64)
            for side in ("BUY","SELL"):
                for i,event in enumerate(events):
                    self.one(c,f"event-{side}-{i}",mutator=lambda b,side=side,event=event:b|{"side":side,"event_id":event},
                        expected=(side=="BUY" and not (type(event) is str and re.fullmatch("[0-9a-f]{64}",event))) or event==p["event"])
                self.one(c,"event-missing-"+side,mutator=lambda b,side=side:{k:v for k,v in (b|{"side":side}).items() if k!="event_id"},expected=side=="BUY")
            # PostgreSQL stored JSON lexical forms, including duplicate keys
            # and escaped Unicode that Python can parse but PG text extraction
            # may reject; record errors separately, never quietly waive.
            for label,rawfn,expected in (
                ("duplicate-last-healthy",lambda b:json.dumps(b)[:-1]+',"symbol":"'+p["symbol"]+'","symbol":"006000"}',False),
                ("duplicate-last-target",lambda b:json.dumps(b)[:-1]+',"symbol":"006000","symbol":"'+p["symbol"]+'"}',True),
                ("ignored-extra-nul",lambda b:json.dumps(b|{"extra":"x\x00y"}),False),
                ("ignored-extra-surrogate",lambda b:json.dumps(b|{"extra":"\ud800"}),False),
                ("ignored-extra-huge-number",lambda b:json.dumps(b)[:-1]+',"ignored":1e1000000}',False),
                ("required-client-nul",lambda b:json.dumps(b|{"client_key":"x\x00y"}),False),
                ("required-foreign-nul",lambda b:json.dumps(b|{"market":"US","client_key":"x\x00y"}),False),
                ("valid-surrogate-pair",lambda b:json.dumps(b|{"extra":"😀"}),False),
            ):self.one(c,label,mutator=rawfn,body_spec="raw",expected=expected,lexical=True)
            c.execute(j.delete())
        self.assertGreater(self.regular,200);self.assertEqual(8,len(self.lexical))
        print("KR_JOURNAL_JSON_DIFFERENTIAL "+json.dumps(dict(regular=self.regular,lexical=self.lexical,
            sql_errors=sum(x[2]=="SQL_ERROR" for x in self.lexical),source_auth=False,runtime_change=False,actual_orders=0),sort_keys=True))
    def test_synthetic_scan_plan(self):
        j=self.g.dispatch_journal;p=self.p;marks=[]
        def stats(v):
            v=sorted(v);return dict(mean=sum(v)/len(v),p95=v[ceil(len(v)*.95)-1],maximum=v[-1])
        with self.engine.begin() as c:
            self.assertEqual(1,self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term")["term"])
            for n in (0,100,1000,5000):
                c.execute(j.delete())
                rows=[]
                for i in range(n):
                    row=self.row_values("synthetic-"+str(i),state="FAKE_ACK_LOST")
                    body=valid_body(p,row["attempt_id"],row["action_key"],client_key="unrelated-"+str(i),position_cycle_id="other-"+str(i))
                    rows.append(row|{"kr_native_intent":body})
                if rows:c.execute(j.insert(),rows)
                c.execute(sa.text("ANALYZE cc_v4_iso_dispatch"))
                self.assertFalse(old_read(c,j,p));self.assertFalse(sql_read(c,p))
                olds=[];news=[]
                for i in range(10):
                    for which in (("old","sql") if i%2==0 else ("sql","old")):
                        start=perf_counter_ns()
                        got=old_read(c,j,p) if which=="old" else sql_read(c,p)
                        elapsed=(perf_counter_ns()-start)/1e6;self.assertFalse(got)
                        (olds if which=="old" else news).append(elapsed)
                plan=c.execute(sa.text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+SQL),p).scalar_one()
                def walk(v):
                    if isinstance(v,dict):
                        yield (v.get("Node Type"),v.get("Actual Rows"),v.get("Rows Removed by Filter"))
                        for ch in v.get("Plans",[]):yield from walk(ch)
                marks.append(dict(rows=n,old=stats(olds),sql=stats(news),plan=list(walk(plan[0]["Plan"]))))
            c.execute(j.delete())
        print("KR_JOURNAL_SYNTHETIC_SCAN "+json.dumps(dict(cases=marks,synthetic_structural_rows=True,
            actual_history=False,source_auth=False,runtime_change=False,actual_orders=0),sort_keys=True))
