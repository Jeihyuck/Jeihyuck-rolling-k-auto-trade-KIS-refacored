"""Exact collector miss evidence and existing REST fallback; no real KIS access."""
import os
import time
import unittest
from unittest.mock import Mock, patch

from trader.marketdata import us_ws_collector as collector
from trader.marketdata.kis_ws_price import KisWebSocketPriceService
from trader.us.data_provider import USDataProvider


class USCollectorPairMissEvidence(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {
            "US_WS_COLLECTOR_ENABLED": "1", "KIS_WS_PRICE_TEST_ENABLE": "1",
            "KIS_WS_PRICE_ENABLED": "1", "US_PREP_SCAN_NO_WS": "0",
            "US_KIS_HTTP_ENABLED": "1", "KIS_EXPLICIT_OFFLINE": "0",
            "DIAG_KIS_CALLS_ENABLED": "1", "MINERVINI_ONLY": "0",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.identity = patch.object(collector, "_account_identity", return_value="test-scope")
        self.identity.start()
        self.addCleanup(self.identity.stop)
        self.service = KisWebSocketPriceService()
        self.service._ensure_started = Mock()  # no network/socket/approval
        self.ipc_calls = []
        def read(env, payload, *, timeout_sec):
            self.ipc_calls.append((payload, timeout_sec))
            return collector._reply(
                dict(payload, identity="test-scope", env=env),
                env=env, generation="g", service=self.service)
        self.ipc = patch.object(collector, "_send_request", side_effect=read)
        self.ipc.start()
        self.addCleanup(self.ipc.stop)

    def quote(self, symbol="REGN", exchange="NASDAQ", age=5):
        diagnostics = {}
        row = collector.get_quote(symbol, exchange, env="practice",
                                  max_age_sec=age, diagnostics=diagnostics)
        return row, diagnostics["reason"]

    def test_reconnect_ack_and_first_trade_are_independent(self):
        self.assertEqual((None, "COLLECTOR_DISCONNECTED"), self.quote())
        self.service._connected.set()
        self.assertEqual((None, "SUBSCRIBE_PENDING"), self.quote())
        sub = (self.service.US_TR_ID, "DNASREGN")
        # A different symbol's ACK cannot make REGN ready.
        self.service._broker_subscriptions_acked.add((self.service.US_TR_ID, "DNYSPG"))
        self.assertEqual((None, "SUBSCRIBE_PENDING"), self.quote())
        self.service._broker_subscriptions_acked.add(sub)
        self.assertEqual((None, "NO_FIRST_QUOTE"), self.quote())
        self.service.put_quote(market="US", symbol="REGN", exchange="NASDAQ",
                               last=1047, received_at=time.time() - 6)
        self.assertEqual((None, "QUOTE_STALE"), self.quote())
        self.service.put_quote(market="US", symbol="REGN", exchange="NASDAQ",
                               last=1048, received_at=time.time() - 1)
        row, state = self.quote()
        self.assertEqual(("OK", 1048, "g"), (state, row["last"], row["collector_generation"]))
        self.service._invalidate_connection()
        self.assertEqual((None, "COLLECTOR_DISCONNECTED"), self.quote())
        self.assertEqual(7, len(self.ipc_calls))  # exactly one reply per observation

    def test_known_wrong_exchange_fails_closed_in_both_single_and_batch(self):
        self.service._connected.set()
        self.service.put_quote(market="US", symbol="REGN", exchange="NYSE",
                               last=100, received_at=time.time())
        self.assertEqual((None, "EXCHANGE_MISMATCH"), self.quote())
        self.assertEqual({}, collector.get_quotes_many([("REGN", "NASDAQ")], env="practice"))
        # Alias is normalized to the same actual subscription exchange.
        self.service.put_quote(market="US", symbol="REGN", exchange="NASDAQ",
                               last=101, received_at=time.time())
        self.assertEqual("OK", self.quote(exchange="NASD")[1])

    def test_provider_uses_safe_fallback_reason_without_extra_ipc_or_rest(self):
        self.service._connected.set()
        sub = (self.service.US_TR_ID, "DNASREGN")
        self.service._broker_subscriptions_acked.add(sub)
        self.service.put_quote(market="US", symbol="REGN", exchange="NASDAQ",
                               last=100, received_at=time.time() - 6)
        provider = USDataProvider(offline=True, env="practice")
        # Only controlled fixture client, not actual online credentials.
        provider._offline = False
        client = Mock()
        client.get_us_price.return_value = {
            "output": {"last":"101"}, "_quote_quality":"FRESH", "_quote_source":"KIS_LIVE",
        }
        provider._get_client = Mock(return_value=client)
        with self.assertLogs("trader.us.data_provider", level="INFO") as captured:
            result = provider.get_current_price("REGN","NASDAQ",max_quote_age_sec=5)
        self.assertEqual("101", result["last"])
        self.assertEqual("KIS_LIVE", result["source"])
        self.assertTrue(any("reason=QUOTE_STALE" in line for line in captured.output))
        client.get_us_price.assert_called_once_with("REGN", "NASDAQ")
        self.assertEqual(1, len(self.ipc_calls))
        self.service.put_quote(market="US", symbol="REGN", exchange="NASDAQ",
                               last=102, received_at=time.time())
        result = provider.get_current_price("REGN","NASDAQ",max_quote_age_sec=5)
        self.assertEqual("102.0", result["last"])
        self.assertEqual("KIS_WEBSOCKET_COLLECTOR", result["source"])
        self.assertEqual(1, client.get_us_price.call_count)
        self.assertEqual(2, len(self.ipc_calls))

    def test_no_reply_malformed_reason_and_old_generation_deny_price(self):
        with patch.object(collector,"_send_request",return_value=None):
            self.assertEqual((None,"COLLECTOR_UNAVAILABLE"),self.quote())
        with patch.object(collector,"_send_request",return_value={"status":"MISS","reason":"raw untrusted error"}):
            self.assertEqual((None,"COLLECTOR_REPLY_UNVERIFIED"),self.quote())
        with patch.object(collector,"_send_request",return_value={
                "status":"OK", "quote":{"last":1,"received_at":time.time()}}):
            self.assertEqual((None,"GENERATION_UNVERIFIED"),self.quote())
        with patch.object(collector,"_send_request",return_value={
                "status":"OK", "generation":"g", "quote":{"last":float("nan"),"received_at":time.time()}}):
            self.assertEqual((None,"QUOTE_INVALID"),self.quote())
