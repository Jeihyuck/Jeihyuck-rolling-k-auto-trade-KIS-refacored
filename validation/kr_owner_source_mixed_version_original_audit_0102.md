# Original held driver independent durable WS owner and native source audit (validation-only)

Exact original held `23f069b9394dca2d09f2a7a877154c0269263fd4` untouched.

- `isolated_us_session_driver.py:100-114` `_native_active` / `_owned_balance_active` only local current gate, local driver/coordinator token and same bridge; `:352-374` startup relies on those and coordinator local claim; `:388-413` joins worker threads before normal retirement.
- `ws_reconnect_coordinator.py:44-69` local-only driver exact bridge token; normal driver joins before actual physical close. `durable_ws_owner.py:119-131` separate original owner+credential read; `:160-187` existing exact owner/credential retire requires caller explicit verified disconnect, not independently attested driver join.
- `isolated_ws_supervisor.py:45-46` actual FixtureNativeSocket returns None after genuine close, `:137-150` old supervisor returns NO_FRAME without local quarantine; ordinary own `:180-200` stop quarantines before physical close and durable retire. Separate physically verified old management close+retire can leave local driver live and new registry owner acquire; mixed local state differs from durable source proof. Same runtime rebind forbids replacement while old gate current (`native_quote_generation_fence.py:24-31`), so independent actual second runtime needed; old sources remain local.
- `owned_native_minute_entry.py:100-104,186-245,252-292` only local ownership before/after source, offer, pending/claim and actual policy callback. Original source callback is caller-attested fixture, never broker auth. `owned_native_balance_cadence.py:67-105,128-143` only local owner around actual callback/hints; durable balance physical read arbiter is distinct from durable WS source owner.
- `native_quote_runtime_bridge.py:148-167` original stale bridge claim checks local gate, then normal durable claim and retires as stale when native generation differs. No economic inference; potential mixed-version new native advisory terminalization separate from source guard.

Initial exact [run 53280222917](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53280222917) workflow `0a443de0fbc3978f9419fc1b336df9830016fb32`: **0/16**, all exact same fixture-only AttributeError at independent new native ACK helper `k.wire.ack` (module test_native_quote_runtime_bridge has no ack). All raw cases retained. Actual source/owner assertions before this boundary do not establish complete mixed lifecycle. Exact original OwnedDriverTest.wire_start imports wire=test_isolated_ws_supervisor; correction uses same `wire.wire.ack(key)`, no runtime/proof/source/expectation change.

- 165000993143 actual-original-owner-source (5, minute_inflight): failure
- 165000993389 actual-original-owner-source (10, startup): failure
- 165000993403 actual-original-owner-source (15, balance_inflight): failure
- 165000993439 actual-original-owner-source (10, balance_inflight): failure
- 165000993441 actual-original-owner-source (10, stop_pending): failure
- 165000993442 actual-original-owner-source (5, startup): failure
- 165000993509 actual-original-owner-source (15, minute_inflight): failure
- 165000993529 actual-original-owner-source (5, balance_inflight): failure
- 165000993539 actual-original-owner-source (5, stop_pending): failure
- 165000993560 actual-original-owner-source (5, stale_protection_claim): failure
- 165000993565 actual-original-owner-source (5, normal): failure
- 165000993567 actual-original-owner-source (10, minute_inflight): failure
- 165000993569 actual-original-owner-source (15, startup): failure
- 165000993579 actual-original-owner-source (10, normal): failure
- 165000993679 actual-original-owner-source (15, stop_pending): failure
- 165000993692 actual-original-owner-source (15, normal): failure
