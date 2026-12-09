import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from ingest import lambda_function as ingest
from scripts.generate_batch import build_windows

ROOT = Path(__file__).resolve().parents[1]


class IngestionContractTests(unittest.TestCase):
    def test_request_contract_uses_documented_scope(self):
        contract = ingest._request_contract(
            {
                "batch_id": "pilot-2024-01-v1",
                "window_id": "2024-01",
                "start_time": "2024-01-01T00:00:00.000Z",
                "end_time": "2024-01-31T23:59:59.999Z",
                "event_type": "earthquake",
                "min_magnitude": 4.5,
                "page_size": 100,
            }
        )
        self.assertEqual(contract["start_time"], "2024-01-01T00:00:00.000Z")
        self.assertEqual(contract["end_time"], "2024-01-31T23:59:59.999Z")
        self.assertEqual(contract["min_magnitude"], 4.5)

    def test_fingerprint_is_stable_across_key_order(self):
        self.assertEqual(
            ingest._fingerprint({"a": 1, "b": 2}),
            ingest._fingerprint({"b": 2, "a": 1}),
        )

    def test_split_is_disjoint_at_millisecond_boundary(self):
        start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end = datetime(2024, 1, 1, 0, 0, 0, 3_000, tzinfo=timezone.utc)
        with patch.object(ingest, "MAX_QUERY_RESULTS", 2), patch.object(
            ingest, "_count", side_effect=[2, 2]
        ):
            segments = ingest._split_segments("earthquake", 4.5, start, end, 4)
        self.assertEqual(len(segments), 2)
        self.assertEqual(
            ingest._to_epoch_ms(segments[1][0])
            - ingest._to_epoch_ms(segments[0][1]),
            1,
        )

    def test_invalid_identifier_is_rejected(self):
        with self.assertRaises(ValueError):
            ingest._validate_id("batch_id", "../unsafe")

    def test_query_page_uses_one_based_offset_and_time_order(self):
        body = json.dumps(
            {"type": "FeatureCollection", "features": [{"id": "test-event"}]}
        ).encode()
        start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        end = datetime(2024, 1, 31, 23, 59, 59, 999000, tzinfo=timezone.utc)
        with patch.object(ingest, "_http_get", return_value=body) as request:
            _, features = ingest._query_page(
                "earthquake", 4.5, start, end, limit=100, offset=1
            )
        self.assertEqual(features[0]["id"], "test-event")
        params = request.call_args.args[1]
        self.assertEqual(params["offset"], 1)
        self.assertEqual(params["orderby"], "time-asc")
        self.assertEqual(params["format"], "geojson")


class BatchGenerationTests(unittest.TestCase):
    def test_backfill_has_120_complete_months(self):
        windows = build_windows(2015, 2024)
        self.assertEqual(len(windows), 120)
        self.assertEqual(windows[0]["window_id"], "2015-01")
        self.assertEqual(windows[-1]["end_time"], "2024-12-31T23:59:59.999Z")
        self.assertEqual(
            next(w for w in windows if w["window_id"] == "2024-02")["end_time"],
            "2024-02-29T23:59:59.999Z",
        )


class WorkflowTests(unittest.TestCase):
    def test_asl_has_required_gates(self):
        definition = json.loads(
            (ROOT / "workflow" / "state_machine.asl.json").read_text()
        )
        ingest_map = definition["States"]["IngestWindows"]
        self.assertEqual(ingest_map["Type"], "Map")
        self.assertEqual(ingest_map["MaxConcurrency"], 1)
        self.assertEqual(
            definition["States"]["RunGlueETL"]["Resource"],
            "arn:aws:states:::glue:startJobRun.sync",
        )
        self.assertEqual(definition["StartAt"], "PrepareCrawlerTarget")
        self.assertEqual(
            definition["States"]["ValidateCrawlerTarget"]["Default"],
            "CrawlerTargetMismatch",
        )
        self.assertEqual(
            definition["States"]["CheckLastCrawl"]["Choices"][0]["Next"],
            "CheckCrawlFreshness",
        )
        self.assertEqual(
            definition["States"]["CheckCrawlerPollLimit"]["Choices"][0][
                "Next"
            ],
            "CrawlerTimedOut",
        )
        freshness_rule = definition["States"]["CheckCrawlFreshness"]["Choices"][0][
            "And"
        ][1]
        self.assertIn("TimestampGreaterThanPath", freshness_rule)
        self.assertEqual(
            definition["States"]["PipelineSucceeded"]["Type"], "Succeed"
        )

    def test_pilot_config_is_valid_json(self):
        pilot = json.loads((ROOT / "config" / "pilot-2024-01.json").read_text())
        self.assertEqual(len(pilot["windows"]), 1)
        self.assertEqual(pilot["min_magnitude"], 4.5)


if __name__ == "__main__":
    unittest.main()
