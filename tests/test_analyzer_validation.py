"""Isolated Spark validation tests: no Kafka or running pipeline required."""

import json
import unittest

from pyspark.sql import SparkSession

from bluestream42.analyzer import (
    calculate_404_metrics,
    calculate_traffic_metrics,
    validate_messages,
)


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

    def test_traffic_metrics(self):
        base = {
            "time":"2026-10-26T12:00:59+00:00",
            "remote_addr": "127.0.0.1",
            "remote_user": "-",
            "request": "GET /metrics-check HTTP/1.1",
            "status": 200,
            "body_bytes_sent": 100,
            "http_user_agent": "",
            "http_x_forwarded_for": "",
        }
        events = [base.copy() for _ in range(45)]
        events += [
            base | {"status": status}
            for status in (500, 501, 502, 503, 599)
        ]

        # Invalid record: excluded from counts
        events.append(base | {"status": 500, "body_bytes_sent": -1})

        # Exact boundary: belongs to the next minute
        events.append(base | {
            "time": "2026-10-26T12:01:00+00:00",
            "status": 404,
        })

        source = self.spark.createDataFrame(
            [(json.dumps(event),) for event in events],
            ["message"],
        )

        result = (
            calculate_traffic_metrics(validate_messages(source))
            .selectExpr(
                "CAST(window.start AS STRING) AS window_start",
                "request_count",
                "server_error_count",
                "server_error_rate",
            )
            .orderBy("window_start")
            .collect()
        )

        self.assertEqual(len(result), 2)
        first, second = result

        self.assertEqual(first.window_start, "2026-10-26 12:00:00")
        self.assertEqual(first.request_count, 50)
        self.assertEqual(first.server_error_count, 5)
        self.assertAlmostEqual(first.server_error_rate, 0.10)

        self.assertEqual(second.window_start, "2026-10-26 12:01:00")
        self.assertEqual(second.request_count, 1)
        self.assertEqual(second.server_error_count, 0)
        self.assertEqual(second.server_error_rate, 0.0)

    def test_404_metrics(self):
        base = {
            "time": "2026-10-26T12:00:30+00:00",
            "remote_addr": "192.168.1.10",
            "remote_user": "-",
            "request": "GET /missing HTTP/1.1",
            "status": 404,
            "body_bytes_sent": 0,
            "http_user_agent": "",
            "http_x_forwarded_for": "",
        }

        events = (
            [base.copy() for _ in range(10)]
            + [base | {"remote_addr": "192.168.1.20"} for _ in range(3)]
            + [base | {"status": 200}]
            + [base | {"body_bytes_sent": -1}]
            + [base | {"time": "2026-10-26T12:01:00+00:00"}]
        )

        source = self.spark.createDataFrame(
            [(json.dumps(event),) for event in events],
            ["message"],
        )

        result = (
            calculate_404_metrics(validate_messages(source))
            .selectExpr(
                "CAST(window.start AS STRING) AS window_start",
                "remote_addr",
                "not_found_count",
            )
            .collect()
        )

        actual = {
            (row.window_start, row.remote_addr): row.not_found_count
            for row in result
        }

        expected = {
            ("2026-10-26 12:00:00", "192.168.1.10"): 10,
            ("2026-10-26 12:00:00", "192.168.1.20"): 3,
            ("2026-10-26 12:01:00", "192.168.1.10"): 1,
        }

        self.assertEqual(actual, expected)

        events = [base.copy() for _ in range(45)]
        events += [
            base | {"status": status}
            for status in (500, 501, 502, 503, 599)
        ]

        #Invalid record: excluded from both counts
        events.append(base | {"status": 500, "body_bytes_sent": -1})

        #this belongs to the next minute
        events.append(base | {
            "time": "2026-10-26T12:01:00+00:00",
            "status": 404,
        })

        source = self.spark.createDataFrame(
            [(json.dumps(event),) for event in events],
            ["message"],
        )
        result = (
            calculate_traffic_metrics(validate_messages(source))
            .selectExpr(
                "CAST(window.start AS STRING) AS window_start",
                "request_count",
                "server_error_count",
                "server_error_rate",
            )
        )

if __name__ == "__main__":
    unittest.main(verbosity=2)
