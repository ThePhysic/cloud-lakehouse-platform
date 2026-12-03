"""Build a native Power BI project pinned to one validated warehouse release."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item"
# TMSL column names match the governed products and the Power Query type transformations.
TABLES = {
    "shipments": {"shipment_count": "int64", "completed": "int64", "on_time": "int64"},
    "receivables": {
        "invoice_id": "string",
        "customer_id": "string",
        "currency": "string",
        "age_bucket": "string",
        "issued_cents": "int64",
        "outstanding_cents": "int64",
        "allocated_cents": "int64",
    },
    "membership_monthly": {
        "month_end": "dateTime",
        "location_id": "string",
        "opening_active": "int64",
        "active_memberships": "int64",
        "new_memberships": "int64",
        "cancellations": "int64",
        "retained": "int64",
        "mrr_cents": "int64",
    },
    "location_utilization": {
        "visit_day": "dateTime",
        "location_id": "string",
        "visits": "int64",
        "daily_capacity": "int64",
    },
    "locations": {"location_id": "string", "location_name": "string", "state_code": "string"},
    "publication": {
        "as_of": "string",
        "published_at": "string",
        "quality_status": "string",
        "release_id": "string",
    },
}
MEASURES = {
    "shipments": {
        "Shipments": ("SUM(shipments[shipment_count])", "#,0"),
        "Completed shipments": ("SUM(shipments[completed])", "#,0"),
        "On time": ("DIVIDE(SUM(shipments[on_time]), SUM(shipments[completed]))", "0.0%"),
    },
    "receivables": {
        "Outstanding USD": ("DIVIDE(SUM(receivables[outstanding_cents]), 100)", "$#,0.00"),
        "Allocated USD": ("DIVIDE(SUM(receivables[allocated_cents]), 100)", "$#,0.00"),
    },
    "membership_monthly": {
        "Active": (
            "CALCULATE(SUM(membership_monthly[active_memberships]), LASTDATE(membership_monthly[month_end]))",
            "#,0",
        ),
        "MRR USD": (
            "DIVIDE(CALCULATE(SUM(membership_monthly[mrr_cents]), LASTDATE(membership_monthly[month_end])), 100)",
            "$#,0",
        ),
        "New memberships": ("SUM(membership_monthly[new_memberships])", "#,0"),
        "Churn": (
            "DIVIDE(SUM(membership_monthly[cancellations]), SUM(membership_monthly[opening_active]))",
            "0.0%",
        ),
        "Retention": (
            "DIVIDE(SUM(membership_monthly[retained]), SUM(membership_monthly[opening_active]))",
            "0.0%",
        ),
    },
    "location_utilization": {
        "Utilization": (
            "DIVIDE(SUM(location_utilization[visits]), SUM(location_utilization[daily_capacity]))",
            "0.0%",
        )
    },
}


def dump(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def schema(path):
    return {"$schema": f"{SCHEMA}/{path}/schema.json"}


def semantic_table(name, types):
    m_types = {"int64": "Int64.Type", "string": "type text", "dateTime": "type datetime"}
    type_pairs = ", ".join('{"' + col + '", ' + m_types[ty] + "}" for col, ty in types.items())
    if name == "publication":
        columns = ", ".join(f'"{key}"' for key in types)
        data = [
            "let",
            '    Metadata = Json.Document(File.Contents(ReleaseFolder & "/manifest.json")),',
            f"    Selected = Record.SelectFields(Metadata, {{{columns}}}),",
            f"    Typed = Table.TransformColumnTypes(Table.FromRecords({{Selected}}), {{{type_pairs}}})",
            "in Typed",
        ]
    else:
        data = [
            "let",
            f'    Data = Csv.Document(File.Contents(ReleaseFolder & "/{name}.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),',
            "    Headers = Table.PromoteHeaders(Data, [PromoteAllScalars=true]),",
            f'    Typed = Table.TransformColumnTypes(Headers, {{{type_pairs}}}, "en-US")',
            "in Typed",
        ]
    return {
        "name": name,
        "columns": [
            {"name": col, "dataType": ty, "sourceColumn": col, "summarizeBy": "none"}
            for col, ty in types.items()
        ],
        "partitions": [
            {"name": name, "mode": "import", "source": {"type": "m", "expression": data}}
        ],
        "measures": [
            {"name": key, "expression": dax, "formatString": fmt}
            for key, (dax, fmt) in MEASURES.get(name, {}).items()
        ],
    }


def native_visual(
    title, table, fields, x, y, width, height, *, visual_type="tableEx", category=None
):
    identifier = hashlib.sha256((table + title).encode()).hexdigest()[:20]
    state = {}
    for name in fields:
        kind = "Measure" if name in MEASURES.get(table, {}) else "Column"
        role = "Values" if visual_type == "tableEx" else ("Category" if name == category else "Y")
        projection = {
            "field": {kind: {"Expression": {"SourceRef": {"Entity": table}}, "Property": name}},
            "queryRef": f"{table}.{name}",
            "nativeQueryRef": name,
        }
        state.setdefault(role, {"projections": []})["projections"].append(projection)
    return {
        **schema("report/definition/visualContainer/2.1.0"),
        "name": identifier,
        "position": {"x": x, "y": y, "z": y, "height": height, "width": width},
        "visual": {
            "visualType": visual_type,
            "query": {"queryState": state},
            "drillFilterOtherVisuals": True,
            "visualContainerObjects": {
                "title": [
                    {
                        "properties": {
                            "show": {"expr": {"Literal": {"Value": "true"}}},
                            "text": {"expr": {"Literal": {"Value": "'" + title + "'"}}},
                        }
                    }
                ]
            },
        },
    }


def build(dest, release=None):
    dest = Path(dest)
    if release:
        release = Path(release).resolve()
        manifest = json.loads((release / "manifest.json").read_text(encoding="utf-8"))
        if manifest.get("quality_status") != "passed":
            raise ValueError("BI requires an approved release")
        for table in TABLES.keys() - {"publication"}:
            with (release / (table + ".csv")).open("rb") as stream:
                if (
                    hashlib.file_digest(stream, "sha256").hexdigest()
                    != manifest["products"][table]["sha256"]
                ):
                    raise ValueError(f"BI export checksum mismatch: {table}")
    folder = str(release).replace('"', '""') if release else "C:/p7/releases/SET_RELEASE_FOLDER"
    model = dest / "Enterprise.SemanticModel"
    report = dest / "Enterprise.Report"
    definition = report / "definition"
    dump(
        dest / "Enterprise.pbip",
        {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
            "version": "1.0",
            "artifacts": [{"report": {"path": "Enterprise.Report"}}],
            "settings": {"enableAutoRecovery": True},
        },
    )
    dump(
        model / "definition.pbism",
        {**schema("semanticModel/definitionProperties/1.0.0"), "version": "1.0", "settings": {}},
    )
    dump(
        model / "model.bim",
        {
            "name": "Enterprise",
            "compatibilityLevel": 1567,
            "model": {
                "culture": "en-US",
                "sourceQueryCulture": "en-US",
                "defaultPowerBIDataSourceVersion": "powerBI_V3",
                "expressions": [
                    {
                        "name": "ReleaseFolder",
                        "kind": "m",
                        "expression": f'"{folder}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]',
                    }
                ],
                "tables": [semantic_table(name, cols) for name, cols in TABLES.items()],
                "relationships": [
                    {
                        "name": name + "_by_location",
                        "fromTable": name,
                        "fromColumn": "location_id",
                        "toTable": "locations",
                        "toColumn": "location_id",
                    }
                    for name in ("membership_monthly", "location_utilization")
                ],
            },
        },
    )
    dump(
        report / "definition.pbir",
        {
            **schema("report/definitionProperties/2.0.0"),
            "version": "4.0",
            "datasetReference": {"byPath": {"path": "../Enterprise.SemanticModel"}},
        },
    )
    dump(
        definition / "version.json",
        {**schema("report/definition/versionMetadata/1.0.0"), "version": "2.0.0"},
    )
    dump(
        definition / "report.json",
        {
            **schema("report/definition/report/2.1.0"),
            "themeCollection": {
                "baseTheme": {
                    "name": "CY24SU06",
                    "reportVersionAtImport": "5.55",
                    "type": "SharedResources",
                }
            },
        },
    )
    finance = [
        native_visual(
            "Delivery performance",
            "shipments",
            ["Shipments", "Completed shipments", "On time"],
            24,
            24,
            1170,
            122,
        ),
        native_visual(
            "Outstanding receivables by age",
            "receivables",
            ["age_bucket", "Outstanding USD"],
            24,
            154,
            560,
            348,
            visual_type="clusteredBarChart",
            category="age_bucket",
        ),
        native_visual(
            "Customer balances",
            "receivables",
            ["customer_id", "Outstanding USD", "Allocated USD"],
            598,
            154,
            596,
            348,
        ),
    ]
    memberships = [
        native_visual(
            "Memberships by reporting period",
            "membership_monthly",
            ["month_end", "Active", "New memberships"],
            24,
            24,
            560,
            270,
            visual_type="lineChart",
            category="month_end",
        ),
        native_visual(
            "Subscription performance",
            "membership_monthly",
            ["month_end", "MRR USD", "Churn", "Retention"],
            598,
            24,
            596,
            270,
        ),
        native_visual(
            "Location utilization",
            "location_utilization",
            ["location_id", "Utilization"],
            24,
            310,
            1170,
            192,
        ),
    ]
    pages = [
        ("LogisticsFinance", "Logistics and finance", finance),
        ("Membership", "Membership and locations", memberships),
    ]
    dump(
        definition / "pages" / "pages.json",
        {
            **schema("report/definition/pagesMetadata/1.0.0"),
            "pageOrder": [p[0] for p in pages],
            "activePageName": pages[0][0],
        },
    )
    for name, title, visuals in pages:
        page = definition / "pages" / name
        dump(
            page / "page.json",
            {
                **schema("report/definition/page/2.0.0"),
                "name": name,
                "displayName": title,
                "displayOption": "FitToPage",
                "height": 640,
                "width": 1220,
            },
        )
        visuals.append(
            native_visual(
                "Published data",
                "publication",
                ["as_of", "published_at", "quality_status"],
                24,
                518,
                1170,
                100,
            )
        )
        for visual in visuals:
            dump(page / "visuals" / visual["name"] / "visual.json", visual)
    return dest / "Enterprise.pbip"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--release", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    print(build(args.output, args.release))
