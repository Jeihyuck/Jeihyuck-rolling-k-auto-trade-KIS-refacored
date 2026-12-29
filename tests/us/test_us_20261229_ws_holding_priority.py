"""Verified KIS balance promotes held quote subscriptions without order authority."""
import copy
import os
import unittest
from unittest.mock import MagicMock, Mock, patch

from trader.marketdata import us_ws_collector as collector
from trader.marketdata.kis_ws_price import KisWebSocketPriceService
from trader.us.data_provider import USDataProvider

_REAL_SEND_REQUEST = collector._send_request


def balance(*pairs):
    rows = [{"ovrs_pdno": s, "ovrs_excg_cd": e, "ovrs_cblc_qty": "2",
             "ord_psbl_qty": "2", "pchs_avg_pric": "100"} for s, e in pairs]
    original = {e: {"rt_cd": "0", "output1": [r for r in rows if r["ovrs_excg_cd"] == e]}
                for e in ("NASD", "NYSE", "AMEX")}
    return {"rt_cd": "0", "output1": rows, "output2": {},
            "queried_exchanges": list(original),
            "exchange_result_counts": {e: len(r["output1"]) for e, r in original.items()},
            "raw_by_exchange": original, "failed_exchanges": {}, "balance_conflicts": [],
            "balance_complete": True, "balance_authoritative": True}


class USHoldingPriority(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {
            "US_WS_COLLECTOR_ENABLED": "1", "KIS_WS_PRICE_TEST_ENABLE": "1",
            "KIS_WS_PRICE_ENABLED": "1", "US_PREP_SCAN_NO_WS": "0",
            "US_KIS_HTTP_ENABLED": "1", "KIS_EXPLICIT_OFFLINE": "0",
            "DIAG_KIS_CALLS_ENABLED": "1", "MINERVINI_ONLY": "0",
        })
        env.start(); self.addCleanup(env.stop)
        identity = patch.object(collector, "_account_identity", return_value="test-scope")
        identity.start(); self.addCleanup(identity.stop)
        self.service = KisWebSocketPriceService()
        self.service._ensure_started = Mock()
        self.service.subscribe_us("OLD", "NASDAQ")
        self.service.subscribe_us("PG", "NYSE")
        self.service.subscribe_us("CANDIDATE", "NASDAQ")
        self.service._ensure_started.reset_mock()
        self.ipc_calls = []
        def send(env, payload, *, timeout_sec):
            self.ipc_calls.append((payload, timeout_sec))
            return collector._reply(dict(payload, identity="test-scope", env=env),
                                    env=env, generation="g", service=self.service)
        p = patch.object(collector, "_send_request", side_effect=send)
        p.start(); self.addCleanup(p.stop)
        self.provider = USDataProvider(offline=True, env="practice")
        self.provider._offline = False  # only the controlled fixture below
        self.client = Mock()
        self.provider._get_client = Mock(return_value=self.client)

    def get(self, raw):
        self.client.get_us_balance.return_value = raw
        return self.provider.get_balance(force_refresh=True)

    def desired(self):
        return list(self.service._desired.keys())

    def test_first_verified_balance_and_postfill_membership_promote_without_reconnect(self):
        self.service._connected.set()
        self.service._connection_generation = "original-generation"
        self.service._broker_subscriptions_acked.add((self.service.US_TR_ID, "DNYSPG"))
        self.service.put_quote(market="US", symbol="PG", exchange="NYSE", last=100)
        pg = self.service._quotes[("US","PG")]
        before = self.get(balance(("OLD","NASD"),("PG","NYSE")))
        self.assertEqual([("US","OLD"),("US","PG"),("US","CANDIDATE")], self.desired())
        self.assertEqual(2, before["normalized_position_count"])
        self.assertEqual(1, len(self.ipc_calls))
        # Newly bought REGN plus already-quoted PG can use the same collector.
        raw = balance(("OLD","NASD"),("PG","NYSE"),("REGN","NASD"))
        result = self.get(raw)
        self.assertEqual(["OLD","PG","REGN"], result["position_symbols"])
        self.assertEqual([("US","OLD"),("US","PG"),("US","REGN"),("US","CANDIDATE")], self.desired())
        self.assertIs(pg,self.service._quotes[("US","PG")])
        self.assertEqual("original-generation",self.service._connection_generation)
        self.assertIn((self.service.US_TR_ID,"DNYSPG"), self.service._broker_subscriptions_acked)
        self.assertEqual(2, len(self.ipc_calls))
        self.assertTrue(all(timeout <= .15 for _,timeout in self.ipc_calls))
        # Same complete snapshot in the same instance does not repeat the hint.
        self.get(raw)
        self.assertEqual(2, len(self.ipc_calls))
        self.assertEqual(3, self.client.get_us_balance.call_count)
        self.service._ensure_started.assert_called_once()  # only new REGN

    def test_priority_affects_unsent_slots_only(self):
        self.get(balance(("REGN","NASD"),("PG","NYSE")))
        # Ticker PG already subscribed on the broker; do not re-issue it.
        sent={("US","PG"),("US","OLD")}
        pending=self.service._next_pending_subscription(
            dict(self.service._desired),sent,max_subscriptions=4,now_mono=100.0)
        self.assertEqual((("US","REGN"),(self.service.US_TR_ID,"DNASREGN")),pending)
        self.assertEqual({("US","PG"),("US","OLD")},sent)
        self.assertFalse(self.service._pending_unsubscribes)
        self.assertTrue(("US","CANDIDATE") in self.service._desired)

    def test_partial_unverified_unknown_venue_and_offline_never_promote(self):
        good=balance(("REGN","NASD"))
        cases=[]
        for field,value in (
            ("balance_complete",False),("balance_authoritative",False),
            ("failed_exchanges",{"NYSE":"failed"}),("balance_conflicts",["REGN"]),
            ("raw_by_exchange",{}),("exchange_result_counts",{"NASD":0}),
        ):
            broken=copy.deepcopy(good);broken[field]=value;cases.append(broken)
        noflag=copy.deepcopy(good);noflag.pop("balance_complete");cases.append(noflag)
        unknown=copy.deepcopy(good);unknown["output1"][0]["ovrs_excg_cd"]="UNKNOWN";cases.append(unknown)
        for raw in cases:
            self.get(raw)
        self.assertEqual([],self.ipc_calls)
        self.assertNotIn(("US","REGN"),self.service._desired)
        with patch.dict(os.environ,{"US_PREP_SCAN_NO_WS":"1"}):
            self.get(good)
        self.assertEqual([],self.ipc_calls)
        self.provider._offline=True
        self.get(good)
        self.assertEqual([],self.ipc_calls)

    def test_large_holding_set_bounded_and_exchange_conflict_not_rebound(self):
        rows=[("S"+str(i),"NASD") for i in range(20)]
        self.get(balance(*rows))
        self.assertEqual(20,len(self.ipc_calls[0][0]["pairs"]))
        self.assertEqual(1,len(self.ipc_calls))
        self.get(balance(*[("S"+str(i),"NASD") for i in range(41)]))
        self.assertEqual(1,len(self.ipc_calls))
        # Original PG desired wire identity was NYSE, never silently rebound.
        self.get(balance(("PG","NASD")))
        self.assertEqual((self.service.US_TR_ID,"DNYSPG"),self.service._desired[("US","PG")])
        self.assertFalse(self.provider._ws_holding_priority[2])

    def test_known_etf_order_venue_does_not_replace_existing_quote_venue(self):
        self.service.subscribe_us("SPY","AMEX")
        self.get(balance(("SPY","NYSE")))
        self.assertEqual((self.service.US_TR_ID,"DAMSSPY"),self.service._desired[("US","SPY")])
        self.assertEqual([{"symbol":"SPY","exchange":"AMEX"}],self.ipc_calls[0][0]["pairs"])
        self.assertTrue(self.provider._ws_holding_priority[2])

    def test_priority_ipc_total_socket_budget_does_not_refresh_on_partial_reply(self):
        path = Mock()
        path.exists.return_value = True
        wrapper = MagicMock()
        conn = wrapper.__enter__.return_value
        conn.recv.side_effect = [b'{', b'']
        with patch.object(collector, "socket_path", return_value=path), \
                patch.object(collector.socket, "socket", return_value=wrapper), \
                patch.object(collector.time, "monotonic", side_effect=[0.0, .01, .05, .09, .13]):
            with self.assertRaises(TimeoutError):
                _REAL_SEND_REQUEST("practice", {"cmd":"PRIORITIZE_HOLDINGS",
                    "pairs":[{"symbol":"REGN","exchange":"NASD"}]}, timeout_sec=.12)
        conn.recv.assert_called_once()
        budgets=[call.args[0] for call in conn.settimeout.call_args_list]
        self.assertEqual(3,len(budgets))
        self.assertTrue(budgets[0] > budgets[1] > budgets[2] > 0)

    def test_missing_collector_and_explicit_account_denial_do_not_break_balance(self):
        good=balance(("REGN","NASD"))
        # A socket failure remains a harmless best effort, not balance failure.
        with patch.object(collector,"_send_request",side_effect=OSError("fixture")):
            result=self.get(good)
        self.assertEqual(["REGN"],result["position_symbols"])
        denied=collector._reply({"cmd":"PRIORITIZE_HOLDINGS","identity":"wrong","env":"practice",
                                 "pairs":[{"symbol":"REGN","exchange":"NASD"}]},
                                 env="practice",generation="g",service=self.service)
        self.assertEqual({"status":"DENIED"},denied)
        self.assertNotIn(("US","REGN"),self.service._desired)
