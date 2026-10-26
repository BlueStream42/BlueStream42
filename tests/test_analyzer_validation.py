"""Isolated Spark validation tests: no Kafka or running pipeline required."""

import json
import unittest

from pyspark.sql import SparkSession

from bluestream42.analyzer import validate_messages


class AnalyzerValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("analyzer-validation-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_validation_cases(self):
        valid = {
            "time": "2026-10-26T03:44:05+00:00",
            "remote_addr": "127.0.0.1",
            "remote_user": "-",
            "request": "GET /pipeline-live-check-001 HTTP/1.1",
            "status": 404,
            "body_bytes_sent": 153,
            "http_user_agent": "",
            "http_x_forwarded_for": "",
        }
        cases: dict[str, tuple[str, str | None]] = {
            "valid": (json.dumps(valid), None),
        }

        def add(name, updates, error):
            cases[name] = (json.dumps(valid | updates), error)

        cases["malformed"] = ("{bad json", "malformed_json_or_wrong_type")
        for payload in ("null", "{}", "[]", "42", '"text"'):
            cases[f"non_record:{payload}"] = (payload, "missing_or_null:time")
        for field in valid:
            missing = {key: value for key, value in valid.items() if key != field}
            cases[f"missing:{field}"] = (json.dumps(missing), f"missing_or_null:{field}")
            add(f"null:{field}", {field: None}, f"missing_or_null:{field}")
        for value in ("bad", "2026-02-30T00:00:00Z", "2026-10-26T03:44:05"):
            add(f"time:{value}", {"time": value}, "invalid_timestamp")
        for field in ("remote_addr", "request"):
            add(f"blank:{field}", {field: " "}, f"empty:{field}")
        for value in (99, 600):
            add(f"status:{value}", {"status": value}, "invalid_status")
        add("negative_bytes", {"body_bytes_sent": -1}, "negative_body_bytes_sent")
        add("wrong_type", {"status": "oops"}, "malformed_json_or_wrong_type")
        add("fractional_status", {"status": 200.5}, "malformed_json_or_wrong_type")
        add("zero_bytes", {"body_bytes_sent": 0}, None)
        add("large_bytes", {"body_bytes_sent": 3_000_000_000}, None)
        add("offset", {"time": "2026-10-25T23:44:05-04:00"}, None)
        add("fraction", {"time": "2026-10-26T03:44:05.123456Z"}, None)
        add("extra_field", {"extra": "ignored"}, None)

        source = self.spark.createDataFrame(
            [(name, payload) for name, (payload, _) in cases.items()],
            ["case", "message"],
        )
        # Match by raw payload, since the production transformation preserves it.
        result = validate_messages(source).collect()
        by_payload = {row.message: row for row in result}
        self.assertEqual(len(result), len(cases))
        for name, (payload, expected_error) in cases.items():
            with self.subTest(case=name):
                row = by_payload[payload]
                self.assertEqual(row.is_valid, expected_error is None)
                if expected_error:
                    self.assertIn(expected_error, row.validation_errors)
                else:
                    self.assertEqual(row.validation_errors, [])
                    self.assertIsNotNone(row.event_time)
        normalized = validate_messages(source).selectExpr(
            "message", "CAST(event_time AS STRING) AS utc_time",
        ).collect()
        utc = {row.message: row.utc_time for row in normalized}
        self.assertEqual(utc[cases["valid"][0]], utc[cases["offset"][0]])


if __name__ == "__main__":
    unittest.main(verbosity=2)
