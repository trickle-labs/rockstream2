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


def observe(scope, response, first, last, *, resource_group=None, account=None, expected_currency=None,
            billed_meters=False):
    require(not billed_meters or account is not None, "billed meters require an exact account")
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
    expected_columns = EXPECTED_COLUMNS if account is None else {
        "PreTaxCost": "Number", "ResourceGroup": "String", "ResourceId": "String",
        "UsageDate": "Number", "Currency": "String",
    }
    if billed_meters:
        expected_columns["MeterId"] = expected_columns.pop("ResourceGroup")
    columns = field(properties, "columns")
    require(isinstance(columns, list) and len(columns) == len(expected_columns), "unexpected cost columns")
    names = [field(column, "name") for column in columns]
    require(all(isinstance(name, str) for name in names) and set(names) == set(expected_columns)
            and all(field(column, "type") == expected_columns[name] for name, column in zip(names, columns)),
            "unexpected cost columns")
    observed_meters = set()
    for row in rows:
        require(isinstance(row, list) and len(row) == len(names), "malformed cost row")
        data = dict(zip(names, row))
        cost, usage, currency = data["PreTaxCost"], data["UsageDate"], data["Currency"]
        require((type(cost) is int or (type(cost) is float and math.isfinite(cost)))
                and (account is not None or isinstance(data["ResourceType"], str))
                and isinstance(currency, str) and re.fullmatch(r"[A-Z]{3}", currency)
                and type(usage) is int and len(str(usage)) == 8, "malformed cost row")
        if account is not None:
            require(isinstance(data["ResourceId"], str)
                    and data["ResourceId"].casefold() == account.casefold()
                    and currency == expected_currency, "unexpected cost row identity or currency")
            if billed_meters:
                meter = data["MeterId"]
                require(isinstance(meter, str)
                        and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", meter.lower()),
                        "unexpected billed meter identity")
                key = (usage, meter.lower())
                require(key not in observed_meters, "duplicate billed meter for usage date")
                observed_meters.add(key)
            else:
                require(isinstance(data["ResourceGroup"], str)
                        and data["ResourceGroup"].casefold() == resource_group.casefold(),
                        "unexpected cost row identity or currency")
        try:
            day = dt.datetime.strptime(str(usage), "%Y%m%d").date()
        except ValueError:
            raise Inconclusive("malformed cost usage date") from None
        require(first <= day <= last, "cost row is outside the requested dates")


def cost_query(config, first, last, *, owner_subscription_history=False, billed_meters=False):
    require(not billed_meters or owner_subscription_history, "billed meters require exact account history")
    ids = validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container", "disposable cost scope required")
    require(first <= last, "cost date range is reversed")
    if owner_subscription_history:
        scope = f"/subscriptions/{config['subscription_id']}"
    else:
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
    if owner_subscription_history:
        request["dataset"]["filter"] = {"and": [
            {"dimensions": {"name": "ResourceGroup", "operator": "In", "values": [config["resource_group"]]}},
            {"dimensions": {"name": "ResourceId", "operator": "In", "values": [ids["account"]]}},
        ]}
        groups = ("ResourceId", "MeterId") if billed_meters else ("ResourceGroup", "ResourceId")
        request["dataset"]["grouping"] = [{"type": "Dimension", "name": name} for name in groups]
    return ids, scope, url, request


def capture(config, from_date, through_date, output, *, owner_subscription_history=False, expected_currency=None,
            billed_meters=False):
    first, last = utc_date(from_date), utc_date(through_date)
    require(not os.path.lexists(output), "cost evidence output already exists")
    if owner_subscription_history:
        require(isinstance(expected_currency, str) and re.fullmatch(r"[A-Z]{3}", expected_currency),
                "historical query requires an expected currency")
    else:
        require(expected_currency is None, "currency requires historical query")
    ids, scope, url, request = cost_query(config, first, last, owner_subscription_history=owner_subscription_history,
                                          billed_meters=billed_meters)
    started_at = dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")
    result = {"result": "cost_meter_rows_observed" if billed_meters else "cost_rows_observed"}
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
            observe(scope, response, first, last,
                    resource_group=config["resource_group"] if owner_subscription_history else None,
                    account=ids["account"] if owner_subscription_history else None,
                    expected_currency=expected_currency, billed_meters=billed_meters)
        except Inconclusive as error:
            result = {"result": "inconclusive", "reason": str(error)}
            # Do not retain unexpected subscription data in the historical receipt.
            if owner_subscription_history:
                response = None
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
    parser.add_argument("--owner-authorized-subscription-history", action="store_true",
                        help="owner-authorized filtered subscription query for a deleted run group")
    parser.add_argument("--expected-currency", help="required ISO currency code for subscription history")
    parser.add_argument("--billed-meters", action="store_true",
                        help="group filtered account history by meter for qualification evidence")
    args = parser.parse_args()
    try:
        result = capture(load_json(args.config), args.from_date, args.through_date, args.output,
                         owner_subscription_history=args.owner_authorized_subscription_history,
                         expected_currency=args.expected_currency, billed_meters=args.billed_meters)
    except Inconclusive as error:
        result = {"result": "inconclusive", "reason": str(error)}
    print(json.dumps(result))
    return 0 if result["result"] != "inconclusive" else 2


if __name__ == "__main__":
    sys.exit(main())
