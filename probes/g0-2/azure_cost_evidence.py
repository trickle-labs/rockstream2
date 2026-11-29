#!/usr/bin/env python3
"""Capture one scoped Azure Cost Management response for a disposable G0.2 run."""

import argparse
import datetime as dt
import json
import math
import os
import re
import subprocess
import sys

from azure_preflight import MAX_INPUT_BYTES, Inconclusive, field, load_json, read_cli_json, require, validate_config

EXPECTED_COLUMNS = {
    "PreTaxCost": "Number", "ResourceType": "String", "UsageDate": "Number", "Currency": "String",
}


def utc_date(value):
    try:
        day = dt.date.fromisoformat(value)
    except (TypeError, ValueError):
        raise Inconclusive("expected a UTC date in YYYY-MM-DD form") from None
    require(day.isoformat() == value, "expected a UTC date in YYYY-MM-DD form")
    return day


def observe(scope, response, first, last):
    response_id = field(response, "id")
    prefix = f"{scope}/providers/Microsoft.CostManagement/query/".lower()
    require(isinstance(response_id, str) and response_id.lower().startswith(prefix)
            and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", response_id[len(prefix):].lower()),
            "unexpected query result scope")
    properties = field(response, "properties")
    rows = field(properties, "rows")
    # shortcut: one response page is evidence only when complete. Capture pagination separately if needed.
    require(properties.get("nextLink") is None, "paginated cost data")
    require(isinstance(rows, list) and rows, "no reported cost rows")
    columns = field(properties, "columns")
    require(isinstance(columns, list) and len(columns) == len(EXPECTED_COLUMNS), "unexpected cost columns")
    names = [field(column, "name") for column in columns]
    require(all(isinstance(name, str) for name in names) and set(names) == set(EXPECTED_COLUMNS)
            and all(field(column, "type") == EXPECTED_COLUMNS[name] for name, column in zip(names, columns)),
            "unexpected cost columns")
    for row in rows:
        require(isinstance(row, list) and len(row) == len(names), "malformed cost row")
        data = dict(zip(names, row))
        cost, usage, currency = data["PreTaxCost"], data["UsageDate"], data["Currency"]
        require((type(cost) is int or (type(cost) is float and math.isfinite(cost)))
                and isinstance(data["ResourceType"], str)
                and isinstance(currency, str) and re.fullmatch(r"[A-Z]{3}", currency)
                and type(usage) is int and len(str(usage)) == 8, "malformed cost row")
        try:
            day = dt.datetime.strptime(str(usage), "%Y%m%d").date()
        except ValueError:
            raise Inconclusive("malformed cost usage date") from None
        require(first <= day <= last, "cost row is outside the requested dates")


def capture(config, from_date, through_date, output):
    ids = validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container", "disposable cost scope required")
    first, last = utc_date(from_date), utc_date(through_date)
    require(first <= last, "cost date range is reversed")
    require(not os.path.lexists(output), "cost evidence output already exists")
    scope = ids["account"].split("/providers/", 1)[0]
    url = f"https://management.azure.com{scope}/providers/Microsoft.CostManagement/query?api-version=2025-03-01"
    # Azure documents Usage as equivalent to ActualCost and uses PreTaxCost in its resource-group example.
    request = {
        "type": "Usage",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{first}T00:00:00Z", "to": f"{last}T23:59:59Z"},
        "dataset": {
            "granularity": "Daily",
            "aggregation": {"totalCost": {"name": "PreTaxCost", "function": "Sum"}},
            "grouping": [{"type": "Dimension", "name": "ResourceType"}],
        },
    }
    started_at = dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")
    result = {"result": "cost_rows_observed"}
    response = None
    try:
        response = read_cli_json([
            "az", "rest", "--method", "post", "--url", url,
            "--subscription", config["subscription_id"], "--body", json.dumps(request, separators=(",", ":")),
            "--only-show-errors", "--output", "json",
        ])
    except (Inconclusive, OSError, subprocess.SubprocessError):
        result = {"result": "inconclusive", "reason": "no usable Azure cost response"}
    else:
        try:
            observe(scope, response, first, last)
        except Inconclusive as error:
            result = {"result": "inconclusive", "reason": str(error)}
    evidence = {"started_at": started_at, "url": url, "request": request, "response": response, "status": result}
    try:
        encoded = json.dumps(evidence, allow_nan=False, separators=(",", ":")).encode()
        require(len(encoded) <= 2 * MAX_INPUT_BYTES, "cost evidence exceeds size limit")
        with os.fdopen(os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(encoded)
    except (OSError, ValueError):
        raise Inconclusive("cannot save private cost evidence") from None
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", help="frozen disposable run configuration")
    parser.add_argument("from_date", help="first UTC usage date (YYYY-MM-DD)")
    parser.add_argument("through_date", help="final UTC usage date (YYYY-MM-DD)")
    parser.add_argument("output", help="new private evidence file")
    args = parser.parse_args()
    try:
        result = capture(load_json(args.config), args.from_date, args.through_date, args.output)
    except Inconclusive as error:
        result = {"result": "inconclusive", "reason": str(error)}
    print(json.dumps(result))
    return 0 if result["result"] == "cost_rows_observed" else 2


if __name__ == "__main__":
    sys.exit(main())
