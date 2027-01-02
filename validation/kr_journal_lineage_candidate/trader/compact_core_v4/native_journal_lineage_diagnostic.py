"""Validation-only same-row typed KR native original journal lineage.
This certifies a fixture writer's exact immutable frozen intent representation,
not broker authentication or new order authority. Unknown is explicit debt.
"""
from dataclasses import dataclass
from hashlib import sha256
import json,re
import sqlalchemy as sa
from .decision_events import Scope
from trader.execution_state import SemanticActionIdentity

VERSION="KR_NATIVE_JOURNAL_LINEAGE_V1"
UNKNOWN="KR_JOURNAL_LINEAGE_UNKNOWN"
FIELDS=("lineage_version","lineage_canonical","lineage_sha256","lineage_market","lineage_account",
    "lineage_epoch","lineage_trade_date","lineage_owner","lineage_lifecycle","lineage_symbol","lineage_client",
    "lineage_event","lineage_side","lineage_qty")

def columns():
    # Additive validation metadata only, no production migration.
    return (sa.Column("lineage_version",sa.String),sa.Column("lineage_canonical",sa.Text),
        sa.Column("lineage_sha256",sa.String(64)),sa.Column("lineage_market",sa.String),
        sa.Column("lineage_account",sa.String(64)),sa.Column("lineage_epoch",sa.String),
        sa.Column("lineage_trade_date",sa.String),sa.Column("lineage_owner",sa.String),
        sa.Column("lineage_lifecycle",sa.String),sa.Column("lineage_symbol",sa.String),
        sa.Column("lineage_client",sa.String),sa.Column("lineage_event",sa.String(64)),
        sa.Column("lineage_side",sa.String),sa.Column("lineage_qty",sa.Integer))

def _hex(x):return type(x) is str and re.fullmatch("[0-9a-f]{64}",x) is not None
def _safe_text(value):
    if type(value) is not str or "\x00" in value:return False
    try:value.encode("utf-8","strict");return True
    except UnicodeError:return False

@dataclass(frozen=True)
class _IntentCapture:
    canonical:bytes
    digest:str
    def payload(self):return json.loads(self.canonical.decode("ascii"))

def capture_intent(value):
    # Exact native frozen intent is a flat plain object of str/int only.
    # No caller mutable aliases survive; Unicode lexical failures remain
    # unsupported UNKNOWN rather than new order-authority semantics.
    if type(value) is not dict:return None
    try:
        private=value.copy()
        if not private or any(not _safe_text(k) or not (type(v) is int or _safe_text(v)) for k,v in private.items()):return None
        raw=json.dumps(private,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode("ascii")
        if not 0<len(raw)<=65536:return None
        if json.loads(raw.decode("ascii"))!=private:return None
        return _IntentCapture(raw,sha256(raw).hexdigest())
    except (ValueError,TypeError,RuntimeError,RecursionError,UnicodeError,OverflowError):return None

def projection(capture,*,scope,identity,symbol,attempt,client,qty,writer_term,side):
    """Only called by the original already verified native arm writer."""
    unknown=dict(lineage_version=UNKNOWN)
    if (type(capture) is not _IntentCapture or type(scope) is not Scope or type(identity) is not SemanticActionIdentity
            or not _safe_text(scope.account) or scope.market!="KR"
            or identity.market!="KR" or identity.env!="practice" or identity.account_id!=sha256(scope.account.encode()).hexdigest()
            or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
            or identity.strategy_owner not in ("PB1","KR_INFINITE") or side not in ("BUY","SELL")
            or type(writer_term) is not int or writer_term<1 or type(qty) is not int or qty<=0
            or not all(_safe_text(v) and v for v in (scope.epoch,identity.lifecycle_id,symbol,attempt,client))
            or not _hex(identity.action_key) or not _hex(identity.account_id)):return unknown
    body=capture.payload()
    expected=dict(env="practice",market="KR",account_scope=identity.account_id,trading_epoch_id=scope.epoch,
        trade_date=scope.trading_date.isoformat(),strategy_owner=identity.strategy_owner,position_cycle_id=identity.lifecycle_id,
        symbol=symbol,attempt_id=attempt,client_key=client,action_key=identity.action_key,side=side,requested_qty=qty)
    if any(type(body.get(k)) is not type(v) or body[k]!=v for k,v in expected.items()):return unknown
    if side=="BUY":
        event=body.get("event_id")
        if not _hex(event):return unknown
    else:
        if "event_id" in body:return unknown
        event=None
    return dict(lineage_version=VERSION,lineage_canonical=capture.canonical.decode("ascii"),lineage_sha256=capture.digest,
        lineage_market="KR",lineage_account=identity.account_id,lineage_epoch=scope.epoch,
        lineage_trade_date=scope.trading_date.isoformat(),lineage_owner=identity.strategy_owner,
        lineage_lifecycle=identity.lifecycle_id,lineage_symbol=symbol,lineage_client=client,lineage_event=event,
        lineage_side=side,lineage_qty=qty)

# Only for explicitly selected disposable PG schema with verified immutable
# writer projection. No general fallback or authentication claim.
def debt_selects(j,*,account,symbol,client,cycle,event,attempt,action):
    version=sa.literal_column("'"+VERSION+"'")
    target=(j.c.lineage_version==version,j.c.lineage_market=="KR",j.c.lineage_account==account)
    return (
        sa.select(j.c.attempt_id).where(j.c.attempt_id==attempt).limit(1),
        sa.select(j.c.attempt_id).where(j.c.action_key==action).limit(1),
        sa.select(j.c.attempt_id).where(j.c.lineage_version.is_distinct_from(version)).limit(1),
        sa.select(j.c.attempt_id).where(*target,j.c.lineage_symbol==symbol).limit(1),
        sa.select(j.c.attempt_id).where(*target,j.c.lineage_client==client).limit(1),
        sa.select(j.c.attempt_id).where(*target,j.c.lineage_lifecycle==cycle).limit(1),
        sa.select(j.c.attempt_id).where(*target,j.c.lineage_event==event).limit(1),
    )
def debt_exists(c,j,**keys):
    union=sa.union_all(*debt_selects(j,**keys)).subquery()
    return c.execute(sa.select(sa.select(sa.literal(1)).select_from(union).exists())).scalar_one()

class _JournalLineageFixture:
    """Disposable PG invariant for validation ONLY, not migration/release."""
    def __init__(self,gateway):
        if (gateway.engine.dialect.name!="postgresql" or gateway.engine.url.host!="127.0.0.1"
                or gateway.engine.url.database!="cc_v4_isolated"):raise ValueError("private PG fixture required")
        self.g=gateway;self.installed=False
    def install(self):
        if self.installed:raise ValueError("fixture already installed")
        j=self.g.dispatch_journal
        if j.name!="cc_v4_iso_dispatch" or any(k not in j.c for k in FIELDS):raise ValueError("exact isolated schema")
        table=j.name;raw="CAST(kr_native_intent AS jsonb)"
        mapping={"market":"lineage_market","account_scope":"lineage_account","trading_epoch_id":"lineage_epoch",
            "trade_date":"lineage_trade_date","strategy_owner":"lineage_owner","position_cycle_id":"lineage_lifecycle",
            "symbol":"lineage_symbol","client_key":"lineage_client","side":"lineage_side",
            "attempt_id":"attempt_id","action_key":"action_key"}
        compare=[]
        for key,col in mapping.items():
            compare.extend((f"jsonb_typeof(({raw})->'{key}')='string'",
                f"(({raw})->>'{key}') COLLATE \"C\"={col} COLLATE \"C\"", f"{col}<>''"))
        required=" AND ".join(compare)
        typed=f"""CASE WHEN lineage_version='{VERSION}' THEN (
            lineage_canonical IS NOT NULL AND length(lineage_canonical)>0
            AND lineage_sha256=encode(sha256(convert_to(lineage_canonical,'UTF8')),'hex')
            AND ({raw})=CAST(lineage_canonical AS jsonb)
            AND jsonb_typeof({raw})='object'
            AND jsonb_typeof(({raw})->'env')='string' AND ({raw})->>'env'='practice'
            AND {required}
            AND lineage_market='KR' AND lineage_owner IN ('PB1','KR_INFINITE') AND lineage_side IN ('BUY','SELL')
            AND length(lineage_account)=64 AND lineage_account COLLATE "C" !~ '[^0-9a-f]'
            AND length(action_key)=64 AND action_key COLLATE "C" !~ '[^0-9a-f]'
            AND length(lineage_symbol)=6 AND lineage_symbol COLLATE "C" !~ '[^0-9]'
            AND writer_term>0 AND lineage_qty>0
            AND jsonb_typeof(({raw})->'requested_qty')='number'
            AND ({raw})->>'requested_qty'=lineage_qty::text
            AND ((lineage_side='SELL' AND lineage_event IS NULL AND NOT (({raw}) ? 'event_id'))
              OR (lineage_side='BUY' AND lineage_event IS NOT NULL AND length(lineage_event)=64
                 AND lineage_event COLLATE "C" !~ '[^0-9a-f]' AND jsonb_typeof(({raw})->'event_id')='string'
                 AND ({raw})->>'event_id'=lineage_event))
            ) IS TRUE ELSE TRUE END"""
        fields=("attempt_id","token_digest","action_key","writer_term","snapshot_id","kr_native_intent::text")+FIELDS
        new=",".join("NEW."+k for k in fields);old=",".join("OLD."+k for k in fields)
        # Exact disposable schema DDL. No new lock order or source I/O inside
        # native arm. Legacy malformed raw is never cast by the typed CASE.
        with self.g.engine.begin() as c:
            name,user,v=c.execute(sa.text("SELECT current_database(),current_user,current_setting('server_version_num')")).one()
            if (name,user)!=( "cc_v4_isolated","postgres") or not v.startswith("16"):raise ValueError("not exact private PG16")
            c.execute(sa.text(f"ALTER TABLE {table} ADD CONSTRAINT cc_v4_journal_lineage_exact CHECK ({typed})"))
            c.execute(sa.text(f"""CREATE FUNCTION cc_v4_journal_lineage_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable journal lineage' USING ERRCODE='23000'; END IF;
                    IF ROW({new}) IS DISTINCT FROM ROW({old}) THEN
                        RAISE EXCEPTION 'immutable journal lineage' USING ERRCODE='23000';
                    END IF;
                    RETURN NEW;
                END $$"""))
            c.execute(sa.text(f"CREATE TRIGGER cc_v4_journal_lineage_immutable BEFORE UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION cc_v4_journal_lineage_immutable()"))
            c.execute(sa.text(f"CREATE INDEX ix_cc_v4_journal_lineage_unknown ON {table}(attempt_id) WHERE lineage_version IS DISTINCT FROM '{VERSION}'"))
            c.execute(sa.text(f"CREATE INDEX ix_cc_v4_journal_lineage_action ON {table}(action_key)"))
            for k in ("symbol","client","lifecycle","event"):
                c.execute(sa.text(f"CREATE INDEX ix_cc_v4_journal_lineage_{k} ON {table}(lineage_market,lineage_account,lineage_{k}) WHERE lineage_version='{VERSION}'"))
        self.installed=True
    def debt(self,c,j,**keys):
        # Exact isolated cooperating fixture, no product/auth or DDL race
        # guarantee. Unsupported/uninstalled/foreign call never permits.
        if not self.installed or c.engine is not self.g.engine or not c.in_transaction() or j is not self.g.dispatch_journal:return True
        return debt_exists(c,j,**keys)
