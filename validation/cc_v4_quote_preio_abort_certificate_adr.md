# ADR — Proven local pre-transport quote abort, diagnostic only

**Status: NO-START before exact isolated prototype; independent High conditional design review PASS (2027-01-01).**
No retirement, retry, reservation release, new BUY or SELL authority, operating
schema, historical reconstruction, or changes to existing pending orders.
Keep current balance-only no-transport behavior unchanged.

## Actual problem and separate predecessor

DA #697 current original `206e2604104f1d5dd9d1e824fb200cf9ad9238f2` has
`release_us_profit_capture_pre_http_abort`: a prior durable abort certificate,
exact authoritative abandoned attempt, no broker order/fill, scoped inactive
claim and atomic stage/intent closure are independently required. Its
`BROKER_SUBMIT_PRE_IO_FAILED` state is **not** a certificate by itself.
Original seeded PostgreSQL fixture
`test_v3_atomic_pre_http_tp_stage_and_intent_under_same_pg_commit` passed
at exact current source (zero native transport, includes rollback, foreign,
missing proof, possible ACK/open order and nonauthoritative controls).

V4 actual approved `d232515e7375610fc4e94e9bcbdd788dbb818827` baseline
`0633832c2e89911fd2269abc2594adcb72d9a934`,
[run 53151327112](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53151327112),
all four jobs pass. Current KR TP1 and US native runner partial 5/10/15 seeded
holdings, two active symbols per case, genuine isolated native fake WS owner,
exact reservation and actual one-use arm: all24 cases. Actual live local
expiry and generation fence target zero fake requests; lost local permit
zero; explicitly ambiguous after-send exception target one fake request.
All retain the same original target POSSIBLE_SEND/UNRESOLVED and durable
reservation/claim/journal/outcome/receipt absence, runtime/pool reopen and
new WS generation2. Later fresh same-cycle protective path remains blocked
(US independently evaluated hard sell qty10; INSUFFICIENT_UNRESERVED_CUSTODY;
KR full holding10, native hard path KR_NATIVE_UNRESOLVED_SELL with returned
blocked quantity zero). Healthy sibling actual reserve/arm/fake1, exact ACK,
partial/full cumulative APPLIED once and replay, economics10×93 USD or
10×94 KRW, zero custody, no duplicate. This is not full operating load,
OS process restart, real broker receipt, or proof of historical abort.

## Current source boundary

- `trader/compact_core_v4/preio_fence.py`: arm persists UNRESOLVED and
  POSSIBLE_SEND before exposing private one-use permit (128–174); actual
  dispatch consumes exact in-memory identity (204–210), then obtains existing
  writer→custody→reservation→active action/attempt locks and exact journal
  (211–216). Current balance-only proof method (182–201) is intentionally
  separate. Explicit KR quote deadline (224) or native generation/deadline
  (225–227) can deny before fake transport (230). A durable POSSIBLE_SEND
  alone cannot prove a known no-transport branch was reached. Generic
  verified_fresh_quote=False, _check=None, malformed links, unknown owner,
  missing proof, clock issues, invalid token and exceptions remain ambiguous.
- `trader/compact_core_v4/native_quote_generation_fence.py`: actual
  `linked_item` exact event/outcome/identity/deadline digest and
  `linked_current` separate current local native generation/ACK and clock
  proof. Its False can mean several different failures, not an abort reason.
  Current local fence is not an independently persisted full historical
  physical WS ownership record. Mere newer quote sequence or absence of a
  row is not proof that a particular owner retired.
- `trader/compact_core_v4/local_no_send.py`: exact KR CREATED/no-journal
  primitive and separate proven-balance journal paths cannot clear these
  ambiguous quote cases. #784/#804 original unarmed quote expiry/re-evaluation
  unchanged. US native runner expiry may fail within _check before journal
  proof. It stays unknown unless a later independently verified exact path
  can prove all necessary facts without weakening the normal fence.

## Isolated proposal: Stage A certificate only

1. Capture solely inside actual currently issued permit consumption by
   exact same process-local issuer, at a specific **normal pre-transport
   denial branch** reached before any call to transport. Do not catch
   arbitrary exceptions to create a certificate. Exact previous same token,
   scope and writer term, active attempt and native event binding must be
   revalidated in the existing transaction. Never accept caller assertions,
   lost/replayed permit, historical POSSIBLE_SEND, recovery/restart synthetic
   reconstruction, generic _check failure, or any after-send/transport error.
2. Retain original lock ordering and actual final safety gates unchanged.
   Existing writer/custody/reservation/action/attempt and journal locks
   prove exact active zero-fill, nonauthoritative state, same physical scope,
   quantities/client/action/attempt ID, writer term, snapshot, exact journal
   token digest/status and original linked event/digest. Reject any same
   attempt, action, client, opposite-side or physical contradictory
   ACK/receipt/cancel/no-send/economic proof. Exact absence requires existing
   scoped writer transaction and bounded anchored reads. No inferred absence
   from primary row alone, no extra network or broker source request.
3. First proof candidate is a **valid original quote deadline, actually
   expired** only after full exact _check and journal proof. Compare aware
   nonregressing actual current session clock to exact immutable deadline
   and original native event source/observed times; bind scope, source,
   generation, original event and canonical native quote identity. The private
   permit must carry immutable exact successful arm-time linked event ID/body
   digest/deadline and local owner/generation binding. Revalidate exact same
   proof under locked dispatch before marker; a rehashed changed link/quote
   or refreshed event cannot certify. KR permit deadline must equal exact
   signed linked digest deadline; malformed or nonmonotonic sampling denies.
   Require exact original native owner/generation binding at evidence
   capture; distinguish current durable writer from sampled native owner.
   If exact actual owner/token provenance cannot be obtained from current
   source without a new trust primitive, mark unproven, no certificate.
   Never hold gate/owner lock over SQL/transport or invert existing locks.
   Generation-denial path may be admitted only with exact independent
   typed reason and actual original owner identity (not generic
   linked_current=False or missing current row). No automatic generation
   or US Runner _check-failure classification. Current d232 coordinator
   quarantine is not durable retirement and does not retain a typed reason;
   first prototype must therefore keep generation failures unqualified unless
   a separately reviewed exact local typed reason is obtained.
4. A new **append-only proof-only isolated schema** (no operating migration
   or activation), same transaction and immutable body/hash bound to the
   exact original POSSIBLE_SEND journal/permit and native reason. Unique
   attempt key and exact cross-checks, no upsert or overwrite, exact current
   witness before commit. Preserve POSSIBLE_SEND/UNRESOLVED, reservations,
   original receipts/action/event/quantity/cash/ownership unchanged.
   Duplicate retry reads prior proof only if exact identity matches; no
   creation from another process. A proof write/transaction error rolls
   back, preserving current conservative pending evidence; diagnostics
   never manufacture order authority. No consumer or new transport callback.
5. Existing balance-only journal marker/proof, original DA historical
   recovery, dedicated KODEX/TQQQ and ordinary still-current successful
   dispatch are untouched. Do not claim marker alone clears a stage or
   improves whole trading latency. At this stage, no rearm/release/retirement
   even when local zero transport is observed. Later retirement with atomic
   linked stage/reservation/attempt update and fresh independently proven
   native custody/strategy/protection would require separate review,
   source evidence, and approval.

## Mandatory isolated before/after tests before any further stage

- Exact immutable initial no-transport branch with actual original native
  market quote, still-proven permit and real PG locked current scope.
  Original marker absent, new certificate exactly once; originals remain
  conservative pending and no fake request. Stale/foreign/corrupt quote
  or journal, missing owner, supersession, missing/duplicate links,
  any receipt/cancel/economic/client conflict, claim/term changes fail
  closed; no replay-generated marker.
- Forced error after certificate INSERT before commit, original state and
  absence of certificate after rollback. Replay from reopened runtime
  must not create proof. Lost before I/O, prior existing POSSIBLE_SEND,
  before/after transport exception, real fake callback received then lost
  response remain unknown. No force or guessed no-send.
- Existing successfully armed native KR/US flows unaffected; targeted
  5/10/15 seeded-roster cases plus healthy sibling native quote/evaluation,
  fake request and exact partial/full economics; count all errors and
  report any timing/lock effects. Do not reuse balance no-send as quote
  authority or alter protective priority. Test current source and old exact
  source in same isolated fixture, original PG/SQLite guarded suite; no
  favorable reruns or threshold relaxation.
- Explicitly disclose any restricted market/stage/owner/clock source scope
  or unproven generation/runner expiry. Target no new order before any
  separate approved retirement/rearm. No operation, PR or formal acceptance
  credit from the ADR or marker prototype.

No current operating producer/authority, no historical proof migration.
