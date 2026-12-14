"""Generate the Kibana saved objects (data views, Lens charts, dashboard) for Online Retail II.

Writes kibana/online-retail-dashboard.ndjson; load it with kibana/import_dashboard.sh.
Re-run this script after changing a chart, then re-import (overwrite=true).
"""
import json  # Converts Python dicts to JSON text.
from pathlib import Path  # Builds file paths.

SALES_DV = "supermarket-sales-transactions"  # Data view id for the clean sales index.
CMS_DV = "supermarket-cms-top-products"  # Data view id for the sketch's top-10 results.
WINDOWS_DV = "supermarket-sales-by-branch-window"  # Data view id for the windowed aggregates.
EVAL_DV = "supermarket-cms-evaluation"  # Data view id for the sketch-vs-exact results.
OUT = Path(__file__).with_name("online-retail-dashboard.ndjson")  # Output file next to this script.


def data_view(dv_id, title, name, time_field):  # A Kibana data view = which index to query + its time field.
    return {  # Saved object in Kibana's import format.
        "type": "index-pattern",  # Data views are stored as "index-pattern" objects.
        "id": dv_id,  # Fixed id so re-imports overwrite it.
        "attributes": {"title": title, "name": name, "timeFieldName": time_field},  # Index, display name, time field.
        "references": [],  # A data view does not depend on other objects.
    }


# ---- Lens column helpers (a Lens chart is a list of columns: buckets + metrics) ----

def terms(field, label, size, order_by, direction):  # "Group by the top/bottom N values of a field".
    return {
        "label": label, "dataType": "string", "operationType": "terms",  # Label shown, text values, terms aggregation.
        "sourceField": field, "isBucketed": True, "scale": "ordinal", "customLabel": True,  # Field to group by; use our label.
        "params": {
            "size": size,  # How many groups (e.g. 10 products).
            "orderBy": {"type": "column", "columnId": order_by},  # Rank groups by this metric column.
            "orderDirection": direction,  # "desc" = highest first, "asc" = lowest first.
            "otherBucket": False, "missingBucket": False,  # No "Other" or "(missing)" groups.
        },
    }


def metric(op, field, label, fmt=None):  # A number: sum / average / max / count of a field.
    col = {
        "label": label, "dataType": "number", "operationType": op,  # Label, numeric result, operation.
        "isBucketed": False, "scale": "ratio",  # It is a metric, not a grouping.
        "params": {"emptyAsNull": True},  # Show empty instead of 0 when there is no data.
    }
    if op == "count":  # Counting documents...
        col["sourceField"] = "___records___"  # ...uses Lens' special "records" field.
    else:  # Any other operation...
        col["sourceField"] = field  # ...works on the given field.
    if fmt:  # A number format was given...
        col["params"]["format"] = fmt  # ...apply it.
    col["customLabel"] = True  # Show our label, not Lens' generated one.
    return col  # The finished column.


MONEY = {"id": "number", "params": {"decimals": 2}}  # Format: 2 decimals (GBP).
PERCENT = {"id": "percent", "params": {"decimals": 1}}  # Format: 0.123 -> 12.3%.
BYTES = {"id": "bytes", "params": {"decimals": 1}}  # Format: 11488 -> 11.2KB.
MS = {"id": "number", "params": {"decimals": 1, "suffix": " ms"}}  # Format: milliseconds.
INT = {"id": "number", "params": {"decimals": 0}}  # Format: whole numbers.


def date_histogram(field, label, interval="auto"):  # "Group by time buckets" (x axis of time charts).
    return {
        "label": label, "dataType": "date", "operationType": "date_histogram",  # Label, dates, histogram.
        "sourceField": field, "isBucketed": True, "scale": "interval", "customLabel": True,  # Time field; use our label.
        "params": {"interval": interval, "includeEmptyRows": True, "dropPartials": False},  # Bucket size; keep gaps.
    }


def lens(obj_id, title, vis_type, columns, visualization, dv=SALES_DV):  # Wraps columns + chart settings into a Lens object.
    return {
        "type": "lens",  # Saved object type.
        "id": obj_id,  # Fixed id so re-imports overwrite it.
        "attributes": {
            "title": title,  # Panel title.
            "visualizationType": vis_type,  # lnsMetric / lnsXY / lnsDatatable.
            "state": {
                "datasourceStates": {"formBased": {"layers": {"layer1": {  # One data layer named layer1.
                    "columnOrder": list(columns),  # Column order (buckets before metrics).
                    "columns": columns,  # Column definitions.
                    "incompleteColumns": {},  # Required, empty.
                }}}},
                "visualization": visualization,  # How the columns are drawn.
                "query": {"query": "", "language": "kuery"},  # No extra search filter.
                "filters": [],  # No extra filters.
                "internalReferences": [],  # Required, empty.
                "adHocDataViews": {},  # Required, empty.
            },
        },
        "references": [  # Links layer1 to its data view.
            {"type": "index-pattern", "id": dv, "name": "indexpattern-datasource-layer-layer1"},
        ],
        "coreMigrationVersion": "8.8.0",  # Already in the current format: tell Kibana
        "typeMigrationVersion": "8.9.0",  # not to run old 7.x Lens migrations on import.
    }


def metric_chart(obj_id, title, column, dv=SALES_DV):  # One big number.
    return lens(obj_id, title, "lnsMetric", {"m": column},  # Single column "m".
                {"layerId": "layer1", "layerType": "data", "metricAccessor": "m"}, dv=dv)  # Show column m.


def bar_chart(obj_id, title, columns, x, y, dv=SALES_DV):  # Horizontal bar chart (one bar per group).
    return lens(obj_id, title, "lnsXY", columns, {
        "legend": {"isVisible": False, "position": "right"},  # Single series: no legend needed.
        "valueLabels": "show",  # Print the value on each bar.
        "preferredSeriesType": "bar_horizontal",  # Horizontal bars (long product names fit).
        "fittingFunction": "None",  # No interpolation.
        "axisTitlesVisibilitySettings": {"x": True, "yLeft": True, "yRight": True},  # Show axis titles.
        "layers": [{
            "layerId": "layer1", "layerType": "data", "seriesType": "bar_horizontal",  # Data layer drawn as bars.
            "xAccessor": x, "accessors": [y], "position": "top", "showGridlines": False,  # Groups on x, metric on y.
        }],
    }, dv=dv)


def line_chart(obj_id, title, columns, x, y, split=None, dv=SALES_DV):  # Line chart over time.
    accessors = y if isinstance(y, list) else [y]  # One or several metric lines.
    layer = {
        "layerId": "layer1", "layerType": "data", "seriesType": "line",  # Data layer drawn as lines.
        "xAccessor": x, "accessors": accessors, "position": "top", "showGridlines": False,  # Time on x, metrics on y.
    }
    if split:  # A breakdown column was given...
        layer["splitAccessor"] = split  # ...draw one line per value (e.g. per country).
    return lens(obj_id, title, "lnsXY", columns, {
        "legend": {"isVisible": bool(split) or len(accessors) > 1, "position": "right"},  # Legend only if several lines.
        "valueLabels": "hide",  # No value labels on lines.
        "preferredSeriesType": "line",  # Lines.
        "fittingFunction": "None",  # Do not fill gaps.
        "layers": [layer],  # The single layer.
    }, dv=dv)


def table(obj_id, title, columns, sort_col, direction="desc"):  # Data table.
    return lens(obj_id, title, "lnsDatatable", columns, {
        "layerId": "layer1", "layerType": "data",  # Uses layer1.
        "columns": [{"columnId": c} for c in columns],  # Show every column.
        "sorting": {"columnId": sort_col, "direction": direction},  # Default sort.
        "paging": {"enabled": True, "size": 30},  # 30 rows per page.
    })


# ---- Charts ----

charts = [
    # Headline numbers.
    metric_chart("sm-kpi-revenue", "Total revenue", metric("sum", "total", "Total revenue (GBP)", MONEY)),  # Sum of line totals.
    metric_chart("sm-kpi-transactions", "Transactions", metric("count", None, "Invoice lines", INT)),  # Number of lines.
    metric_chart("sm-kpi-units", "Units sold", metric("sum", "quantity", "Units sold", INT)),  # Sum of quantities.
    metric_chart("sm-kpi-basket", "Average line value", metric("average", "total", "Average line value (GBP)", MONEY)),  # Mean total.

    # Top 10 products by money.
    bar_chart("sm-top10-products-revenue", "Top 10 products by revenue", {
        "x": terms("product_name", "Product", 10, "y", "desc"),  # 10 products with the highest revenue.
        "y": metric("sum", "total", "Revenue (GBP)", MONEY),  # Their revenue.
    }, "x", "y"),
    # Top 10 products by units.
    bar_chart("sm-top10-products-units", "Top 10 products by units sold", {
        "x": terms("product_name", "Product", 10, "y", "desc"),  # 10 products with the most units.
        "y": metric("sum", "quantity", "Units sold", INT),  # Their units.
    }, "x", "y"),

    # Weakest 5 countries by money.
    bar_chart("sm-low5-branches-revenue", "Lowest 5 countries by revenue", {
        "x": terms("branch_id", "Country", 5, "y", "asc"),  # 5 countries with the lowest revenue.
        "y": metric("sum", "total", "Revenue (GBP)", MONEY),  # Their revenue.
    }, "x", "y"),
    # Weakest 5 countries by units.
    bar_chart("sm-low5-branches-units", "Lowest 5 countries by units sold", {
        "x": terms("branch_id", "Country", 5, "y", "asc"),  # 5 countries with the fewest units.
        "y": metric("sum", "quantity", "Units sold", INT),  # Their units.
    }, "x", "y"),

    # Per-product table.
    table("sm-all-products", "Sales by product (top 500 by revenue)", {
        "product": terms("product_name", "Product", 500, "revenue", "desc"),  # Up to 500 products.
        "units": metric("sum", "quantity", "Units sold", INT),  # Units per product.
        "revenue": metric("sum", "total", "Revenue (GBP)", MONEY),  # Revenue per product.
        "transactions": metric("count", None, "Invoice lines", INT),  # Lines per product.
    }, "revenue"),

    # Revenue trend.
    line_chart("sm-revenue-over-time", "Revenue over time", {
        "t": date_histogram("timestamp", "Invoice date"),  # Time buckets on the invoice date.
        "y": metric("sum", "total", "Revenue (GBP)", MONEY),  # Revenue per bucket.
    }, "t", "y"),

    # Count-Min Sketch top products.
    bar_chart("sm-cms-top-products", "Count-Min Sketch: estimated units (top products, summed over batches)", {
        "x": terms("product_name", "Product", 10, "y", "desc"),  # 10 products with the highest estimates.
        "y": metric("sum", "estimated_units_sold", "Estimated units (approx.)", INT),  # Sum of per-batch estimates.
    }, "x", "y", dv=CMS_DV),

    # Stateful windowed aggregation output.
    line_chart("sm-branch-windows", "Revenue per country, windowed streaming aggregation (top 10 countries)", {
        "b": terms("branch_id", "Country", 10, "y", "desc"),  # One line for each of the 10 biggest countries.
        "t": date_histogram("window_start", "Window start"),  # Time on the window start.
        "y": metric("sum", "revenue", "Revenue (GBP)", MONEY),  # Window revenue.
    }, "t", "y", split="b", dv=WINDOWS_DV),

    # Count-Min Sketch vs exact counts.
    metric_chart("sm-cms-rel-error", "CMS mean relative error",
                 metric("average", "mean_relative_error", "CMS mean relative error", PERCENT), dv=EVAL_DV),  # Avg over batches.
    metric_chart("sm-cms-max-error", "CMS max absolute error (units)",
                 metric("max", "max_abs_error", "CMS max absolute error (units)", INT), dv=EVAL_DV),  # Worst over batches.
    metric_chart("sm-cms-top-overlap", "Top-10 overlap with exact",
                 metric("average", "top_overlap", "Top-10 overlap with exact", PERCENT), dv=EVAL_DV),  # Avg overlap.
    metric_chart("sm-cms-within-bound", "Estimates within eps*N bound",
                 metric("average", "within_bound_ratio", "Estimates within eps*N bound", PERCENT), dv=EVAL_DV),  # Guarantee check.
    line_chart("sm-cms-time", "Running time per micro-batch: sketch vs exact", {
        "t": date_histogram("event_time", "Batch event time"),  # Time axis.
        "s": metric("average", "sketch_ms", "Count-Min Sketch", MS),  # Sketch time.
        "e": metric("average", "exact_ms", "Exact groupBy", MS),  # Exact time.
    }, "t", ["s", "e"], dv=EVAL_DV),
    line_chart("sm-cms-memory", "Memory per micro-batch: sketch vs exact map", {
        "t": date_histogram("event_time", "Batch event time"),  # Time axis.
        "s": metric("average", "sketch_heap_bytes", "Count-Min Sketch", BYTES),  # Sketch memory.
        "e": metric("average", "exact_heap_bytes", "Exact map", BYTES),  # Exact memory.
    }, "t", ["s", "e"], dv=EVAL_DV),
]

# Panel positions: (chart id, x, y, width, height); the dashboard grid is 48 columns wide.
layout = [
    ("sm-kpi-revenue", 0, 0, 12, 6),  # Row 1: four headline numbers.
    ("sm-kpi-transactions", 12, 0, 12, 6),
    ("sm-kpi-units", 24, 0, 12, 6),
    ("sm-kpi-basket", 36, 0, 12, 6),
    ("sm-top10-products-revenue", 0, 6, 24, 15),  # Row 2: top 10 products.
    ("sm-top10-products-units", 24, 6, 24, 15),
    ("sm-low5-branches-revenue", 0, 21, 24, 12),  # Row 3: weakest 5 countries.
    ("sm-low5-branches-units", 24, 21, 24, 12),
    ("sm-all-products", 0, 33, 24, 30),  # Row 4 left: per-product table.
    ("sm-revenue-over-time", 24, 33, 24, 15),  # Row 4 right top: trend.
    ("sm-cms-top-products", 24, 48, 24, 15),  # Row 4 right bottom: sketch top 10.
    ("sm-branch-windows", 0, 63, 48, 15),  # Row 5: windowed aggregation.
    ("sm-cms-rel-error", 0, 78, 12, 6),  # Row 6: sketch quality numbers.
    ("sm-cms-max-error", 12, 78, 12, 6),
    ("sm-cms-top-overlap", 24, 78, 12, 6),
    ("sm-cms-within-bound", 36, 78, 12, 6),
    ("sm-cms-time", 0, 84, 24, 15),  # Row 7: sketch vs exact time and memory.
    ("sm-cms-memory", 24, 84, 24, 15),
]

NO_TITLE = ("sm-kpi-", "sm-cms-rel", "sm-cms-max", "sm-cms-top-o", "sm-cms-within")  # Metric panels already show a label.
panels, references = [], []  # Dashboard panels and the links to their charts.
for i, (chart_id, x, y, w, h) in enumerate(layout, start=1):  # Number panels p1, p2, ...
    idx = f"p{i}"  # Panel id.
    panels.append({
        "type": "lens", "panelIndex": idx, "panelRefName": f"panel_{idx}",  # A Lens panel and its reference name.
        "gridData": {"x": x, "y": y, "w": w, "h": h, "i": idx},  # Position and size.
        "embeddableConfig": {"hidePanelTitles": True} if chart_id.startswith(NO_TITLE) else {},  # Hide duplicate titles.
    })
    references.append({"name": f"{idx}:panel_{idx}", "type": "lens", "id": chart_id})  # Panel -> chart link.

dashboard = {  # The dashboard itself.
    "type": "dashboard",  # Saved object type.
    "id": "online-retail-dashboard",  # Fixed id (used in the URL).
    "attributes": {
        "title": "Online Retail II",  # Name in the dashboards list.
        "description": "UCI Online Retail II replay (Dec 2009 - Dec 2011). Country = branch.",  # Subtitle.
        "timeRestore": True,  # Opening the dashboard sets the time range below.
        "timeFrom": "2009-12-01T00:00:00.000Z",  # Start of the dataset.
        "timeTo": "2011-12-10T00:00:00.000Z",  # End of the dataset.
        "refreshInterval": {"pause": False, "value": 5000},  # Auto-refresh every 5 s (see the replay grow).
        "panelsJSON": json.dumps(panels),  # Panels, stored as JSON text.
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),  # Layout options.
        "kibanaSavedObjectMeta": {
            "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []}),  # No filter.
        },
    },
    "references": references,  # Links to every chart.
}

objects = [  # Everything to import, data views first.
    data_view(SALES_DV, "sales-transactions", "Online Retail sales transactions", "timestamp"),  # Clean sales.
    data_view(CMS_DV, "cms-top-products", "Online Retail CMS top products", "event_time"),  # Sketch top 10.
    data_view(WINDOWS_DV, "sales-by-branch-window", "Online Retail sales by country (windows)", "window_start"),  # Windows.
    data_view(EVAL_DV, "cms-evaluation", "Online Retail CMS evaluation", "event_time"),  # Sketch vs exact.
    *charts,  # All Lens charts.
    dashboard,  # The dashboard.
]

OUT.write_text("".join(json.dumps(o) + "\n" for o in objects))  # One JSON object per line (NDJSON).
print(f"Wrote {len(objects)} saved objects to {OUT}")  # Summary.
