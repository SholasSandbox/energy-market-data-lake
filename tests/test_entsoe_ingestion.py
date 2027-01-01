import importlib
import os
import sys
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

ingest = importlib.import_module("lambda.ingest_elexon")


def document(field):
    return f"""<Publication_MarketDocument xmlns="urn:test">
      <TimeSeries><Period>
        <timeInterval><start>2026-12-20T00:00Z</start></timeInterval>
        <resolution>PT15M</resolution>
        <Point><position>1</position><{field}>0</{field}></Point>
      </Period></TimeSeries></Publication_MarketDocument>""".encode()


LOAD = document("quantity")
PRICE = document("price.amount")


class EntsoeIngestion(unittest.TestCase):
    def setUp(self):
        self.s3 = Mock()
        self.enterContext(patch.dict(sys.modules, boto3=Mock(client=Mock(return_value=self.s3))))
        self.enterContext(patch.dict(os.environ, ENTSOE_ZONES="FR,NL", ENTSOG_POINT_DIRECTIONS=""))
        self.enterContext(patch.object(ingest, "S3_BUCKET", "test-bucket"))
        self.enterContext(patch.object(ingest, "ENTSOE_TOKEN", "fake-secret"))
        self.fetch = self.enterContext(patch.object(ingest, "fetch_url", return_value=b"{}"))

    def invoke(self):
        return ingest.handler({"date": "2026-12-20"}, None)

    def test_missing_token_is_visible_and_keeps_elexon(self):
        with patch.object(ingest, "ENTSOE_TOKEN", ""), self.assertLogs(level="WARNING"):
            result = self.invoke()
        self.assertEqual(result["status"], "partial")
        self.assertIn("ENTSOE_TOKEN", result["warnings"][0])
        self.assertEqual(len(result["s3_keys"]), 2)
        self.assertEqual(self.fetch.call_count, 2)

    def test_disabled_zones_are_intentional(self):
        with patch.dict(os.environ, ENTSOE_ZONES=""):
            self.assertEqual(self.invoke()["status"], "ok")
        self.assertEqual(self.fetch.call_count, 2)

    def test_failed_load_does_not_block_price_or_next_zone(self):
        self.fetch.side_effect = [b"{}", b"{}", TimeoutError("secret=fake-secret"), PRICE, LOAD, PRICE]
        with self.assertLogs(level="WARNING") as logs:
            result = self.invoke()
        self.assertNotIn("fake-secret", str(logs.output) + str(result))
        self.assertIn("FR 2026-12-20 actual_load", result["warnings"][0])
        keys = [c.kwargs["Key"] for c in self.s3.put_object.call_args_list]
        self.assertEqual(keys[2:], [
            f"raw/source=entsoe/dataset={dataset}/zone={zone}/date=2026-12-20/payload.xml"
            for dataset, zone in [("day_ahead_prices", "fr"), ("actual_load", "nl"),
                                  ("day_ahead_prices", "nl")]
        ])

    def test_rejects_acknowledgements_wrong_fields_and_invalid_xml_before_write(self):
        self.fetch.side_effect = [b"{}", b"{}", b"<Acknowledgement_MarketDocument/>",
                                  LOAD, b"broken", PRICE]
        with self.assertLogs(level="WARNING"):
            result = self.invoke()
        self.assertEqual(len(result["warnings"]), 3)
        self.assertEqual(self.s3.put_object.call_count, 3)
        self.assertEqual(self.s3.put_object.call_args.kwargs["Body"], PRICE)

    def test_rate_limit_stops_remaining_requests(self):
        self.fetch.side_effect = [b"{}", b"{}", HTTPError("url", 429, "limited", {}, None)]
        with self.assertLogs(level="WARNING"):
            result = self.invoke()
        self.assertEqual(self.fetch.call_count, 3)
        self.assertIn("HTTP 429", result["warnings"][0])
