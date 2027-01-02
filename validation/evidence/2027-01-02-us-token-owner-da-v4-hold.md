# US credential-owner token cache: independent validation evidence, 2027-01-02
**HOLD — safety source defect reproduced, isolated correction validated; strict source performance failed, no integrated/authenticated operating acceptance.** No product PR, merge, deploy, operating DB, real credentials, real KIS HTTP or real orders.

## Exact original bases and defect
DA `206e2604104f1d5dd9d1e824fb200cf9ad9238f2`, V4 approved `d232515e7375610fc4e94e9bcbdd788dbb818827`. Original six token functions AST identical. Exact baseline `d3d60dabe690cd287449de3626dc6e03fc3c1a3c` [run 53225714677](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53225714677), 2/2 PASS. Each 7 cases/21 fake native GETs/2 fake token endpoint issuances. Flat process-global token/expiry and environment-only file cause same synthetic local account's changed app pair to reuse earlier bearer, combined with newer headers, in same or fresh interpreter. The fake broker deliberately rejects mismatched pairs; actual KIS token-binding behavior is NOT established. Same credential reuse and separate clean B control work. ADR `82b91e07e8a6faf275209e291cd001ee3663ba2c`.

## Isolated source qualification
Artifacts only, no product file edits in validation branches. DA final source `f9740be27bb03a21e734b219f1288e7af525c82e` blob `b1d880bdd3c44eef954e56af5fb0e0863f6a30b5`; V4 `062e3a24ea497389d224463379255e795832810a` blob `5995ec38e6c729df9a4ba6ad0aad9d7727d758a5`. D static PASS. Earlier f986/7ee, 44c41/c131 variants retained, FIFO/size/privacy corrections. Versioned HMAC scoped exact env/base URL/app pair; immutable per-owner token entry, legacy unkeyed file retained/ignored; exact owner/version/expiry, ASCII printable nonspace, bounded 64KiB file, regular/no follow/nonblocking/UID/no group-other checks, atomic 0600 replace; existing env-wide flock and 65s budget, exact same-owner fallback only. Captured owner for token and header, current owner rechecks. Invalid Unicode/control denied, new cache exceptions sanitized; actual fake logs had no raw token/credential/path fingerprint markers.

Initial controls workflow failed placeholder env key (DA53226972347/V453226976889); corrected DA `327e69e35e6d346b2ec041e3720ed29d75227b23` run53227012021 and V4 `594b8091561a18a65361fb3ec2218dfaf3ab6747` run53227016860 PASS each 24 source cases/72 GET/18 fake issuance, six adverse (same owner file fallback only), four malformed owners, malformed/symlink/FIFO/oversize/unsafe files, expiry, mutation, budgets and dynamic offline; independent D static PASS. Deterministic real flock holder/waiter DA `d4184943282d3cd4961dfeadc8cd24e0b476dfac` run53227323595 and V4 `895021b66d6574ee3bb9715598143d980869b486` run53227330143 PASS each 12 GET/3 issuance. Same owner waiter true EAGAIN ~50ms then reuse; distinct owner waiter true EAGAIN then own issuance after holder file. No auth.

## Complete isolated lifecycle and core stock
DA initial2bec run53227285341 FAILED relative migration path/import harness (retained). Corrected `037e3403926bf1fc18dce684a5fb10700759bcd9` run53227495079 PASS, 7/7 per arm, D PASS. Six original actual PG fixture lifecycles one holding+candidate: GD BUY8@382.69 → hard SELL8@305.54 → AMGN BUY2@96.26; native fake POST3/token1/balance GET12/cash GET3, linked original partial/full/replay, actual sibling protection and receipt progress before held BUY release, same three satisfied claims and final AMGN2/cash100000/no duplicate. Synthetic Stage4/process-ready and account identity, no full simultaneous 5/10/15+8 or real auth. One distinct-owner route control old one token/mismatch3/incomplete -> fixed two tokens/mismatch0/complete local source. Five retained sequential old-all/fixed wall mean/P95 ms: whole320.645→318.819 /330.719→324.208; seed66.907→67.735 /68.660→71.155; SELL51.176→53.909 /53.528→54.654; SELL+receipts95.912→99.175 /100.673→100.727; held BUY144.727→146.034 /149.230→148.624. Descriptive, not balanced speed gate; mixed priority regression.

V4 exact `73aeae7a28282c1e380a2d3222fef03d7c60bf01` run53227591030 PASS 3/3. Actual source15/15 each arm/27 fake GET, old local synthetic account new app pair misbound3 with source unknown -> fixed new scoped issuance and matched3; original A return reuse0, only expected token1→2. Actual RR pre/post local writer and independent term rotation old denied/new term local scope only. Typed OriginalBalance.authoritative=false/verified=false, all eight core ledger/poll tables zero. Core stock PG758 (739 active+19 guarded skips) and SQLite758 (730+28) success. This legacy source client is not a currently authenticated V4 core producer/consumer; the actual compact-core lifecycle tests do not exercise authentic token source.

## Raw unchanged legacy stock and fixture adaptations
DA `ce5d924dea0a20075f4ebe82556e32f37b5b4f31` run53227861761, V4 `faafd0f92e772d0c5f459283d6058fecb008f570` run53227870537 both FAIL; raw original old43/43, candidate38/43 (zero skips). Exact same five: tokenP read timeout/inconclusive, token rate-limit budget, official fill scope, nonretry contract error, textual KR numeric/US ISO cache assertion. Four old tests use no-owner flat/private API or no-arg token monkeypatches and correctly fail owner proof; one textual contract outdated. Prior raw results retained, not relabeled. Parent-authorized adaptation exactly these five functions + helper in private detached fixture artifacts, actual synthetic tokenP POST and owner headers, original <.2s elapsed deadline and all fills scope/error/one GET criteria unchanged, KR unchanged; D independent static PASS. Actual DA `6b8dfde270b73f94c3437dbdf195567f7432d886` run53228407318 and V4 `2aa354e764e02b126dbd4c120fb7769629214289` run53228410405 both PASS 43/43 no failures/skips (4 warnings each). No stock waiver or source/performance change.

## Strict same-input source workload exact results
`407c2189d0853aab497936930a3aa9f1fd505c51` [run53227949631](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53227949631) actual functional 2/2; DA artifacts18437605322/V418436736834. 5/10/15 holdings+8 candidate source inputs, balanced randomized 2 warmup+20 measured pairs/load/tree, original native balance3 venues, quote and eight original fixture completed minute pages. Exact same request/raw/result digest for every pair. Each tree 66 pairs, 7656 fake native GETs total,132 cold fake token issues (one each arm/pair), zero warm issues. Actual source-only wall/process CPU; **all 24 mean/P95 nonregression metric cells FAIL**, max preserved. No selective performance rerun.
|Tree|Holdings|Phase|Metric|Old mean/P95/max ms|Fixed mean/P95/max ms|Gate|
|---|---:|---|---|---|---|---|
|DA|5|cold|wall_ms|7.690/8.475/9.188|10.306/15.446/18.357|FAIL|
|DA|5|cold|cpu_ms|7.691/8.475/9.189|10.306/15.447/18.358|FAIL|
|DA|5|warm|wall_ms|6.680/6.750/6.861|8.627/9.631/9.715|FAIL|
|DA|5|warm|cpu_ms|6.680/6.751/6.862|8.627/9.631/9.715|FAIL|
|DA|10|cold|wall_ms|8.138/9.294/9.427|10.082/10.393/10.478|FAIL|
|DA|10|cold|cpu_ms|8.138/9.295/9.428|10.083/10.394/10.478|FAIL|
|DA|10|warm|wall_ms|7.033/7.285/7.366|9.199/10.431/10.814|FAIL|
|DA|10|warm|cpu_ms|7.032/7.285/7.367|9.200/10.432/10.814|FAIL|
|DA|15|cold|wall_ms|8.645/10.397/10.488|10.812/11.242/11.279|FAIL|
|DA|15|cold|cpu_ms|8.645/10.397/10.489|10.813/11.242/11.280|FAIL|
|DA|15|warm|wall_ms|7.400/7.491/7.582|9.984/11.498/11.683|FAIL|
|DA|15|warm|cpu_ms|7.400/7.491/7.575|9.983/11.499/11.683|FAIL|
|V4|5|cold|wall_ms|5.849/6.762/6.855|7.610/7.351/17.048|FAIL|
|V4|5|cold|cpu_ms|5.849/6.763/6.856|7.611/7.351/17.049|FAIL|
|V4|5|warm|wall_ms|5.328/5.355/7.507|6.658/7.644/7.679|FAIL|
|V4|5|warm|cpu_ms|5.328/5.356/7.508|6.659/7.645/7.681|FAIL|
|V4|10|cold|wall_ms|6.133/7.218/7.280|7.622/7.792/7.801|FAIL|
|V4|10|cold|cpu_ms|6.134/7.219/7.280|7.622/7.793/7.801|FAIL|
|V4|10|warm|wall_ms|5.459/5.568/5.660|7.200/8.224/8.240|FAIL|
|V4|10|warm|cpu_ms|5.459/5.569/5.661|7.201/8.225/8.241|FAIL|
|V4|15|cold|wall_ms|6.521/7.773/7.811|8.180/8.383/8.448|FAIL|
|V4|15|cold|cpu_ms|6.522/7.773/7.812|8.179/8.384/8.449|FAIL|
|V4|15|warm|wall_ms|5.739/5.889/5.941|7.897/9.080/10.368|FAIL|
|V4|15|warm|cpu_ms|5.740/5.890/5.942|7.898/9.081/10.370|FAIL|

## Explicit limits
- No broker authentication, order/recovery/settlement authority, real rate limiter/network behavior, or operating source scope asserted. Scope is local synthetic app-pair namespace only. Actual _get/_post later endpoint reads and generic source response caches unchanged, no arbitrary attribute ABA/request destination proof. Dynamic offline mutation during old lock/file path not a new guarantee.
- Inherited env lock path open may hang on a malformed lock FIFO, distinct from newly bounded scoped-file read. No broad filesystem or production migration/cleanup.
- Per-owner memory/file cardinality is unbounded in number of distinct configured app-pair identities; expected few, no automatic cleanup/deletion/LRU, no global bounded-cardinality claim. Individual owner/header/cache read size bounded. Legacy cold start may issue and encounter existing token 65s rate-limit budget.
- Source timing overhead measured ~2ms per synthetic batch, not whole tick. DA actual one-holding/candidate priority mixed. V4 real producer authentication remains NO-START. Strict same-load whole/priority not established. HOLD both.

## Separate CPU attribution only 7c7b4
Exact `7c7b4bbfb42ab1223b6728614c580fbd71a4869a` run53228546239 SUCCESS2/2, D static PASS. Pin same worker/source, one instrumented sample per tree/arm/load/phase (no gate rerun). Warm 5/10/15: header counts24/29/34, owner key/HMAC48/58/68, capture96/116/136, require72/87/102, ASCII header validation600/725/850. Cold candidate key52/62/72, capture103/123/143, require79/94/109, validation646/771/896. DA warm cProfile inclusive validation18.894/22.971/27.145ms, key7.799/9.433/11.212, hmac.new+hexdigest0.551/0.645/0.780; total header22.397/27.137/32.080 vs old0.213/0.245/0.286. V4 warm validation19.400/23.678/27.634, key8.037/9.634/11.313, HMAC0.565/0.671/0.776; total header23.053/28.033/32.688 vs old0.214/0.270/0.324. Nested inclusive times non-additive; per-character Python generator timing amplified by cProfile, not actual unprofiled speed. Repeated primitive validation is measured cost; HMAC tiny. A possible stateless exact ASCII predicate improvement (no state or weaker validation) needs separate approval, full checks and strict gates; current HOLD unchanged.

## Final stateless ASCII predicate independent candidate: also HOLD
Root authorized only one exact stateless change after profile, no per-client/digest cache and no other change. DA `17dd739f79e7421720a2e63361fe81f37ca66ba7` blob `bd96ee150b8f6fd25c3153f9a620e64d01e41e02`, V4 `2124a2202eaa147fba5b9d284bf8ea95dd2e6f83` blob `c8afd9587649ff561599347c95ea48be3d5394ae`. Replace Python generator on exact plain str type/length by entire ASCII, printable and no literal space; exact 33..126, no whitespace/control. Independent High static PASS. Prior candidate performance failures intact.

Combined validation DA `bfb40a148b252d6541cd78ec0c1bbdddc19cf316` actual3/3 workflows success (domain+owner53228905448, real flock53228903259, adapted43 stock53228903265). V4 `398513e041ad366329524e9c3f99d243dc2ea3e6` actual4 workflows6 jobs all SUCCESS (domain+owner53228910742, flock53228910700, adapted43 stock53228910741, actual local source+PG/SQLite53228910730 3/3). D static PASS. Each domain1,114,112 singleton Unicode code points including surrogates and all128 ASCII, mixed length/type30, actual captured field120, token entry30, no HTTP/no printed credential. Actual 24 owner/72 fake GET/18 token fake issues, adverse controls unchanged; deterministic actual file lock EAGAIN and same-owner reuse, distinct owner own issue; adapted43/43 no skips. V4 actual15/15 each local synthetic source27 GET, no auth or economy, PG758 (739 active+19 guarded skips), SQLite758 (730+28). No authenticated V4 producer.

Exact combined source+DA lifecycle head `f13635344529313d4a01ae7accd1161a9f483826`, DA/V4 strict source run53228835673 **FAIL 2/2 jobs — all 24 cells fail combined mean+P95 criteria** although all66 raw same-input functional pairs each correct, previous balanced workload preserved. Raw artifacts DA18437022063/V418437106873. Direction absolute ~0.6–1.4ms overhead over same-run old; do not compare absolute across earlier different runner. All means regress, tails mixed. Raw wall/CPU preserved:
|Tree|Holdings|Phase|Metric|Old mean/P95/max ms|Fixed mean/P95/max ms|Gate|
|---|---:|---|---|---|---|---|
|DA|5|cold|wall_ms|5.481/6.369/9.331|6.212/6.777/12.917|FAIL|
|DA|5|cold|cpu_ms|5.480/6.362/9.331|6.211/6.764/12.918|FAIL|
|DA|5|warm|wall_ms|4.704/4.672/7.720|5.311/6.044/6.124|FAIL|
|DA|5|warm|cpu_ms|4.705/4.673/7.721|5.312/6.044/6.125|FAIL|
|DA|10|cold|wall_ms|5.451/6.531/6.609|6.083/6.297/7.379|FAIL|
|DA|10|cold|cpu_ms|5.451/6.532/6.609|6.083/6.297/7.380|FAIL|
|DA|10|warm|wall_ms|4.848/4.850/6.290|5.630/6.718/6.801|FAIL|
|DA|10|warm|cpu_ms|4.849/4.851/6.290|5.630/6.718/6.801|FAIL|
|DA|15|cold|wall_ms|5.973/7.274/7.419|6.545/6.735/6.777|FAIL|
|DA|15|cold|cpu_ms|5.972/7.274/7.419|6.546/6.735/6.777|FAIL|
|DA|15|warm|wall_ms|4.982/5.059/5.065|5.972/7.180/7.338|FAIL|
|DA|15|warm|cpu_ms|4.983/5.060/5.066|5.973/7.181/7.338|FAIL|
|V4|5|cold|wall_ms|6.843/10.134/10.302|8.224/12.012/17.425|FAIL|
|V4|5|cold|cpu_ms|6.834/10.128/10.303|8.223/11.997/17.427|FAIL|
|V4|5|warm|wall_ms|6.099/9.110/9.683|6.870/7.960/10.674|FAIL|
|V4|5|warm|cpu_ms|6.089/9.111/9.683|6.869/7.961/10.677|FAIL|
|V4|10|cold|wall_ms|6.534/7.811/7.826|7.417/7.684/7.931|FAIL|
|V4|10|cold|cpu_ms|6.535/7.812/7.827|7.414/7.685/7.932|FAIL|
|V4|10|warm|wall_ms|5.678/5.729/5.786|6.818/7.990/8.089|FAIL|
|V4|10|warm|cpu_ms|5.679/5.730/5.786|6.818/7.991/8.091|FAIL|
|V4|15|cold|wall_ms|7.054/8.601/8.738|8.006/8.380/8.563|FAIL|
|V4|15|cold|cpu_ms|7.054/8.602/8.739|8.007/8.381/8.564|FAIL|
|V4|15|warm|wall_ms|5.964/6.066/6.090|7.338/8.774/9.126|FAIL|
|V4|15|warm|cpu_ms|5.964/6.067/6.091|7.338/8.775/9.127|FAIL|

Exact DA native lifecycle run53228835643 SUCCESS7/7 each original/new, D PASS; same six actual PG fixture lifecycle plus distinct-credential control: original signed GD BUY8 partial/full/replay, hard SELL8+rollback/receipt before AMGN candidate BUY2 released, duplicate0, three SATISFIED/FILLED, final AMGN2, actual fake native token1/balance12/cash3/posts3 same; distinct credentials old mismatch3/token1 -> new matched0 mismatch/token2. Five retained descriptive mean/P95=max ms whole389.004→388.450 /393.181→397.611; seed77.657→77.169 /81.167→79.084; SELL62.450→62.501 /63.352→65.875; SELL+receipt119.083→119.019 /119.783→122.933; held BUY178.051→179.149 /180.790→188.972. Priority tails mixed/worse, one holding+candidate only, no whole-simulation clock or authenticated source. All gates not met. **Final HOLD no more token optimization/profiling/reruns, no product PR, merge/deploy/ops.** Parent directs distinct next integration blocker.
