#!/usr/bin/env python3
"""Convert Prometheus query_range responses into a billing-oriented CSV."""

import argparse
import csv
import json
import os
import sys
import tempfile
from decimal import Decimal, InvalidOperation
from pathlib import Path


CSV_FIELDS = [
    "timestamp",
    "metric",
    "unit",
    "value",
    "gpu_hours",
    "watt_hours",
    "energy_kwh",
    "tenant",
    "vendor",
    "cluster",
    "application",
    "served_model",
    "workload_type",
    "gpu_model",
    "UUID",
    "gpu",
    "hostname",
    "node",
    "queue",
    "local_queue",
    "cohort",
    "gpu_tier",
    "reason",
    "labels_json",
]

LABEL_COLUMNS = {
    "tenant": "namespace",
    "vendor": "vendor",
    "cluster": "cluster",
    "application": "application",
    "served_model": "served_model",
    "workload_type": "workload_type",
    "gpu_model": "modelName",
    "UUID": "UUID",
    "gpu": "gpu",
    "hostname": "hostname",
    "node": "node",
    "queue": "label_kueue_x_k8s_io_cluster_queue_name",
    "local_queue": "label_kueue_x_k8s_io_local_queue_name",
    "cohort": "cohort",
    "gpu_tier": "gpu_tier",
    "reason": "reason",
}

EXCEL_SAFE_FIELDS = tuple(LABEL_COLUMNS)


def parse_decimal(value, description):
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ValueError(f"{description} must be numeric: {value!r}") from error
    if not parsed.is_finite():
        raise ValueError(f"{description} must be finite: {value!r}")
    return parsed


def parse_step(value):
    step = parse_decimal(value, "step-seconds")
    if step <= 0:
        raise ValueError("step-seconds must be positive finite")
    return step


def metric_unit(metric):
    if metric.startswith("accelerator_gpu_hours_"):
        return "gpu_hours_rate"
    if metric in {
        "accelerator_gpu_memory_allocated_bytes_by_namespace",
        "accelerator_gpu_memory_used_bytes_by_namespace",
    }:
        return "bytes"
    if metric == "accelerator_gpu_power_usage_watts_by_namespace":
        return "watts"
    if metric == "accelerator_gpu_energy_watt_seconds_by_namespace":
        return "watt_seconds"
    raise ValueError(f"unsupported metric for billing export: {metric!r}")


def read_response(path):
    with path.open(encoding="utf-8") as stream:
        document = json.load(stream)
    if not isinstance(document, dict) or document.get("status") != "success":
        raise ValueError(f"{path}: Prometheus response status is not success")

    warnings = document.get("warnings") or []
    if warnings:
        warning_details = json.dumps(warnings, sort_keys=True)
        raise ValueError(
            f"{path}: Prometheus response contains warnings: {warning_details}"
        )

    data = document.get("data")
    if not isinstance(data, dict) or data.get("resultType") != "matrix":
        raise ValueError(f"{path}: expected a query_range matrix response")

    results = data.get("result")
    if not isinstance(results, list):
        raise ValueError(f"{path}: Prometheus matrix result must be a list")
    return results


def format_decimal(value):
    return format(value, ".12g")


def labels_json(labels):
    return json.dumps(labels, sort_keys=True, separators=(",", ":"))


def row_for_sample(metric, labels, unit, timestamp, value, step_seconds):
    row = {field: "" for field in CSV_FIELDS}
    row.update(
        {
            "timestamp": str(timestamp),
            "metric": metric,
            "unit": unit,
            "value": format_decimal(value),
            "labels_json": labels_json(labels),
        }
    )
    for output_name, label_name in LABEL_COLUMNS.items():
        row[output_name] = str(labels.get(label_name, ""))

    if unit == "gpu_hours_rate":
        row["gpu_hours"] = format_decimal(value * step_seconds / Decimal("3600"))
    elif unit == "watts":
        row["watt_hours"] = format_decimal(value * step_seconds / Decimal("3600"))
    elif unit == "watt_seconds":
        row["energy_kwh"] = format_decimal(value / Decimal("3600000"))

    return row


def rows(paths, step_seconds):
    """Yield validated rows from one or more Prometheus matrix responses."""
    last_timestamp = {}

    for path in paths:
        for result in read_response(path):
            if not isinstance(result, dict):
                raise ValueError(f"{path}: matrix result must be an object")
            labels = result.get("metric")
            if not isinstance(labels, dict):
                raise ValueError(f"{path}: matrix result has no metric labels")

            metric = labels.get("__name__")
            if not isinstance(metric, str) or not metric:
                raise ValueError(f"{path}: matrix result has no metric name")
            unit = metric_unit(metric)
            if unit == "watt_seconds" and step_seconds != Decimal("15"):
                raise ValueError(
                    f"{metric} requires a 15-second query step because each "
                    "sample is already one 15-second energy tick"
                )

            series_key = (metric, labels_json(labels))
            values = result.get("values")
            if not isinstance(values, list):
                raise ValueError(f"{path}: metric {metric!r} has no values list")

            for sample in values:
                if not isinstance(sample, list) or len(sample) != 2:
                    raise ValueError(f"{path}: metric {metric!r} has an invalid sample")
                timestamp = parse_decimal(sample[0], f"{path}: timestamp")
                value = parse_decimal(sample[1], f"{path}: sample value")

                previous = last_timestamp.get(series_key)
                if previous is not None and timestamp == previous:
                    raise ValueError(f"{path}: metric {metric!r} has a duplicate sample")
                if previous is not None and timestamp - previous != step_seconds:
                    raise ValueError(
                        f"{path}: metric {metric!r} has an irregular sample interval"
                    )
                last_timestamp[series_key] = timestamp

                yield row_for_sample(
                    metric, labels, unit, timestamp, value, step_seconds
                )


def excel_safe(value):
    if value and value[0] in "=+-@":
        return "'" + value
    return value


def write_csv(paths, step_seconds, output, excel_safe_labels=False):
    writer = csv.DictWriter(output, fieldnames=CSV_FIELDS)
    writer.writeheader()
    for row in rows(paths, step_seconds):
        if excel_safe_labels:
            for field in EXCEL_SAFE_FIELDS:
                row[field] = excel_safe(row[field])
        writer.writerow(row)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Convert Prometheus query_range JSON to billing CSV"
    )
    parser.add_argument("responses", nargs="+", type=Path)
    parser.add_argument(
        "--step-seconds",
        default="15",
        help="query step used for rate and power conversion; energy requires 15",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("-"),
        help="CSV path, or '-' for stdout",
    )
    parser.add_argument(
        "--excel-safe",
        action="store_true",
        help="prefix formula-like label values for spreadsheet consumers",
    )
    return parser.parse_args()


def write_output_file(args, step_seconds):
    output_path = args.output
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        descriptor, temporary_name = tempfile.mkstemp(
            dir=output_path.parent,
            prefix=f".{output_path.name}.",
            suffix=".tmp",
        )
        os.close(descriptor)
        temporary_path = Path(temporary_name)
        with temporary_path.open("w", encoding="utf-8", newline="") as output:
            write_csv(
                args.responses,
                step_seconds,
                output,
                excel_safe_labels=args.excel_safe,
            )
        os.replace(temporary_path, output_path)
        temporary_path = None
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def main():
    args = parse_args()
    step_seconds = parse_step(args.step_seconds)
    if args.output == Path("-"):
        write_csv(
            args.responses,
            step_seconds,
            sys.stdout,
            excel_safe_labels=args.excel_safe,
        )
    else:
        write_output_file(args, step_seconds)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1)
