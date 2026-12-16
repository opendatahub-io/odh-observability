import csv
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path


MODULE_PATH = Path(__file__).parents[1] / "json_to_billing_csv.py"
SPEC = importlib.util.spec_from_file_location("json_to_billing_csv", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


class JSONToBillingCSVTests(unittest.TestCase):
    def write_response(self, directory, results, name="response.json", warnings=None):
        path = Path(directory) / name
        document = {
            "status": "success",
            "data": {"resultType": "matrix", "result": results},
        }
        if warnings is not None:
            document["warnings"] = warnings
        path.write_text(json.dumps(document) + "\n", encoding="utf-8")
        return path

    def result(self, metric, labels, values):
        return {
            "metric": {"__name__": metric, **labels},
            "values": [[str(timestamp), str(value)] for timestamp, value in values],
        }

    def test_preserves_billing_dimensions_and_converts_gpu_hours(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_hours_allocated_by_application",
                        {
                            "namespace": "team-a",
                            "application": "app-a",
                            "cluster": "cluster-a",
                            "vendor": "nvidia",
                        },
                        [(0, 1), (15, 1)],
                    )
                ],
            )

            rows = list(MODULE.rows([response], Decimal("15")))

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["tenant"], "team-a")
        self.assertEqual(rows[0]["application"], "app-a")
        self.assertEqual(rows[0]["cluster"], "cluster-a")
        self.assertEqual(rows[0]["unit"], "gpu_hours_rate")
        self.assertEqual(Decimal(rows[0]["gpu_hours"]), Decimal("0.00416666666667"))
        self.assertEqual(json.loads(rows[0]["labels_json"])["application"], "app-a")

    def test_converts_memory_power_and_energy_with_distinct_units(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_memory_used_bytes_by_namespace",
                        {"namespace": "team-a"},
                        [(0, 1048576)],
                    ),
                    self.result(
                        "accelerator_gpu_power_usage_watts_by_namespace",
                        {"namespace": "team-a"},
                        [(0, 100)],
                    ),
                    self.result(
                        "accelerator_gpu_energy_watt_seconds_by_namespace",
                        {"namespace": "team-a"},
                        [(0, 15000)],
                    ),
                ],
            )

            rows = list(MODULE.rows([response], Decimal("15")))

        by_metric = {row["metric"]: row for row in rows}
        self.assertEqual(by_metric["accelerator_gpu_memory_used_bytes_by_namespace"]["unit"], "bytes")
        self.assertEqual(by_metric["accelerator_gpu_memory_used_bytes_by_namespace"]["value"], "1048576")
        self.assertEqual(by_metric["accelerator_gpu_memory_used_bytes_by_namespace"]["gpu_hours"], "")
        self.assertEqual(by_metric["accelerator_gpu_power_usage_watts_by_namespace"]["unit"], "watts")
        self.assertEqual(
            Decimal(by_metric["accelerator_gpu_power_usage_watts_by_namespace"]["watt_hours"]),
            Decimal("0.416666666667"),
        )
        self.assertEqual(by_metric["accelerator_gpu_energy_watt_seconds_by_namespace"]["unit"], "watt_seconds")
        self.assertEqual(
            Decimal(by_metric["accelerator_gpu_energy_watt_seconds_by_namespace"]["energy_kwh"]),
            Decimal("0.00416666666667"),
        )

    def test_rejects_unsupported_metric(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_dcgm_scrape_up",
                        {"node": "gpu-node-0"},
                        [(0, 1)],
                    )
                ],
            )

            with self.assertRaisesRegex(ValueError, "unsupported metric"):
                list(MODULE.rows([response], Decimal("15")))

    def test_rejects_partial_response_warning_with_regular_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_hours_allocated_by_namespace",
                        {"namespace": "team-a"},
                        [(15, 1), (30, 1)],
                    )
                ],
                warnings=["partial response: store gateway unavailable"],
            )

            with self.assertRaisesRegex(
                ValueError, "warnings.*store gateway unavailable"
            ):
                list(MODULE.rows([response], Decimal("15")))

    def test_rejects_irregular_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_hours_allocated_by_namespace",
                        {"namespace": "team-a"},
                        [(0, 1), (30, 1)],
                    )
                ],
            )

            with self.assertRaisesRegex(ValueError, "irregular sample interval"):
                list(MODULE.rows([response], Decimal("15")))

    def test_rejects_duplicate_samples_across_files(self):
        with tempfile.TemporaryDirectory() as directory:
            results = [
                self.result(
                    "accelerator_gpu_hours_allocated_by_namespace",
                    {"namespace": "team-a"},
                    [(0, 1)],
                )
            ]
            first = self.write_response(directory, results, "first.json")
            second = self.write_response(directory, results, "second.json")

            with self.assertRaisesRegex(ValueError, "duplicate sample"):
                list(MODULE.rows([first, second], Decimal("15")))

    def test_rejects_invalid_step_and_energy_sampling_interval(self):
        with self.assertRaisesRegex(ValueError, "positive finite"):
            MODULE.parse_step("0")

        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_energy_watt_seconds_by_namespace",
                        {"namespace": "team-a"},
                        [(0, 15000)],
                    )
                ],
            )

            with self.assertRaisesRegex(ValueError, "requires a 15-second"):
                list(MODULE.rows([response], Decimal("30")))

    def test_writes_csv_header_and_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_hours_allocated_by_namespace",
                        {"namespace": "team-a"},
                        [(0, 1)],
                    )
                ],
            )
            output = io.StringIO()

            MODULE.write_csv([response], Decimal("15"), output)

            output.seek(0)
            rows = list(csv.DictReader(output))

        self.assertEqual(rows[0]["tenant"], "team-a")
        self.assertEqual(rows[0]["metric"], "accelerator_gpu_hours_allocated_by_namespace")
        self.assertIn("labels_json", rows[0])

    def test_excel_safe_mode_escapes_formula_like_labels(self):
        with tempfile.TemporaryDirectory() as directory:
            response = self.write_response(
                directory,
                [
                    self.result(
                        "accelerator_gpu_hours_allocated_by_application",
                        {"namespace": "team-a", "application": "=HYPERLINK(A1)"},
                        [(0, 1)],
                    )
                ],
            )
            output = io.StringIO()

            MODULE.write_csv(
                [response],
                Decimal("15"),
                output,
                excel_safe_labels=True,
            )

            output.seek(0)
            rows = list(csv.DictReader(output))

        self.assertEqual(rows[0]["application"], "'=HYPERLINK(A1)")


if __name__ == "__main__":
    unittest.main()
