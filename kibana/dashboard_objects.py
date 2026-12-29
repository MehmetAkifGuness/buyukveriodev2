"""Kibana 8.19 için Data View referanslı Vega grafik ve dashboard tanımları."""

import json
from copy import deepcopy


DATA_VIEW_ID = "cafe-payments-view"
DASHBOARD_ID = "cafe-live-dashboard"
HISTORY_DASHBOARD_ID = "cafe-history-dashboard"
SEARCH_ID = "cafe-payments-discover"


def data(aggs, path):
    return {"url": {"%context%": True, "%timefield%": "timestamp",
                    "index": "cafe-payments", "body": {"size": 0, "aggs": aggs}},
            "format": {"property": path}}


def spec(dataset, mark, encoding, transform=None):
    result = {"$schema": "https://vega.github.io/schema/vega-lite/v5.json",
              "width": "container", "height": "container",
              "autosize": {"type": "fit", "contains": "padding"},
              "data": dataset, "mark": mark, "encoding": encoding,
              "config": {"view": {"stroke": None}, "font": "Segoe UI",
                         "axis": {"labelFontSize": 11, "titleFontSize": 12}}}
    if transform:
        result["transform"] = transform
    return result


def metric(operation=None):
    condition = {"term": {"status": "successful"}} if operation else {"match_all": {}}
    bucket = {"filters": {"filters": [condition]}}
    if operation:
        bucket["aggs"] = {"metric": {operation: {"field": "total_amount"}}}
    field = "metric.value" if operation else "doc_count"
    return spec(data({"rows": bucket}, "aggregations.rows.buckets"),
                {"type": "text", "fontSize": 42, "color": "#1768ac"},
                {"text": {"field": "value", "type": "quantitative",
                          "format": ",.2f" if operation else ",.0f"}},
                [{"calculate": f"isValid(datum.{field}) ? datum.{field} : 0", "as": "value"}])


def terms_chart(field, successful=False, pie=False, units=False):
    terms = {"terms": {"field": field, "size": 10}}
    if units:
        terms["aggs"] = {"units": {"sum": {"field": "quantity"}}}
        terms["terms"]["order"] = {"units": "desc"}
    aggs, path = {"rows": terms}, "aggregations.rows.buckets"
    if successful:
        aggs = {"successful": {"filter": {"term": {"status": "successful"}}, "aggs": aggs}}
        path = "aggregations.successful.rows.buckets"
    value = "units.value" if units else "doc_count"
    tooltip = [{"field": "key", "type": "nominal", "title": "Grup"},
               {"field": value, "type": "quantitative", "title": "Adet"}]
    if pie:
        return spec(data(aggs, path), {"type": "arc", "innerRadius": 45},
                    {"theta": {"field": value, "type": "quantitative"},
                     "color": {"field": "key", "type": "nominal", "title": None},
                     "tooltip": tooltip})
    return spec(data(aggs, path), {"type": "bar", "color": "#1768ac"},
                {"y": {"field": "key", "type": "nominal", "title": None, "sort": "-x"},
                 "x": {"field": value, "type": "quantitative", "title": "Adet", "axis": {"tickCount": 5}},
                 "tooltip": tooltip})


def revenue_over_time(interval="1m"):
    aggs = {"successful": {"filter": {"term": {"status": "successful"}}, "aggs": {
        "rows": {"date_histogram": {"field": "timestamp", "fixed_interval": interval, "min_doc_count": 0},
                 "aggs": {"revenue": {"sum": {"field": "total_amount"}}}}}}}
    return spec(data(aggs, "aggregations.successful.rows.buckets"),
                {"type": "line", "point": True, "color": "#1768ac"},
                {"x": {"field": "key", "type": "temporal", "title": "Zaman", "axis": {"tickCount": 8}},
                 "y": {"field": "revenue.value", "type": "quantitative", "title": "Ciro (TL)"},
                 "tooltip": [{"field": "key", "type": "temporal", "title": "Zaman"},
                             {"field": "revenue.value", "type": "quantitative", "title": "Ciro (TL)", "format": ".2f"}]})


def objects():
    definitions = [
        ("cafe-count", "Geçerli ödeme girişimi", metric(), (0, 0, 16, 6)),
        ("cafe-revenue", "Başarılı ödemelerden ciro (TL)", metric("sum"), (16, 0, 16, 6)),
        ("cafe-average", "Ortalama başarılı ödeme (TL)", metric("avg"), (32, 0, 16, 6)),
        ("cafe-timeline", "Dakikalık ciro", revenue_over_time(), (0, 6, 24, 13)),
        ("cafe-products", "En çok satılan ürünler (başarılı)", terms_chart("product_name.keyword", True, units=True), (24, 6, 24, 13)),
        ("cafe-methods", "Ödeme yöntemi (başarılı)", terms_chart("payment_method", True, pie=True), (0, 19, 16, 13)),
        ("cafe-statuses", "İşlem durumları", terms_chart("status", pie=True), (16, 19, 16, 13)),
        ("cafe-quality", "Veri kalitesi", terms_chart("quality_status"), (32, 19, 16, 13)),
    ]
    source = {"indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
              "query": {"query": "", "language": "kuery"}, "filter": []}
    reference = {"name": source["indexRefName"], "id": DATA_VIEW_ID, "type": "index-pattern"}
    result, panels, references = [], [], []
    for i, (identifier, title, vega, grid) in enumerate(definitions):
        result.append({"id": identifier, "type": "visualization", "attributes": {
            "title": title, "description": "Canlı kafe ödeme analizi",
            "visState": json.dumps({"title": title, "type": "vega", "aggs": [],
                                    "params": {"spec": json.dumps(vega, ensure_ascii=False)}}, ensure_ascii=False),
            "uiStateJSON": "{}", "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(source)}},
            "references": [reference]})
        name = f"panel_{i}"
        x, y, w, h = grid
        panels.append({"panelIndex": str(i), "type": "visualization", "panelRefName": name,
                       "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)}, "embeddableConfig": {}})
        references.append({"name": name, "id": identifier, "type": "visualization"})
    result.append({"id": SEARCH_ID, "type": "search", "attributes": {
        "title": "Kafe Ödemeleri — Discover", "description": "Doğrulanmış ve onarılmış ödemeler",
        "columns": ["product_name", "quantity", "total_amount", "payment_method", "status", "quality_status", "repairs"],
        "sort": [["timestamp", "desc"]], "grid": {}, "hideChart": False,
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(source)}}, "references": [reference]})
    result.append({"id": DASHBOARD_ID, "type": "dashboard", "attributes": {
        "title": "Kafe Canlı Ödeme Analizi", "description": "Kafka → Elasticsearch; 5 saniyede bir yenilenir.",
        "panelsJSON": json.dumps(panels), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
        "version": 1, "timeRestore": True, "timeFrom": "now-15m", "timeTo": "now",
        "refreshInterval": {"pause": False, "value": 5000},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
        "references": references})
    history_chart = deepcopy(next(obj for obj in result if obj["id"] == "cafe-timeline"))
    history_chart["id"] = "cafe-history-timeline"
    history_chart["attributes"]["title"] = "Saatlik ciro (30 gün)"
    state = json.loads(history_chart["attributes"]["visState"])
    state.update(title="Saatlik ciro (30 gün)", params={"spec": json.dumps(revenue_over_time("1h"), ensure_ascii=False)})
    history_chart["attributes"]["visState"] = json.dumps(state, ensure_ascii=False)
    history = deepcopy(result[-1])
    history["id"] = HISTORY_DASHBOARD_ID
    history["attributes"].update(title="Kafe 30 Günlük Ödeme Analizi",
        description="Son tamamlanmış 30 günün simülasyon verileri; saatlik ciro.",
        timeFrom="now-30d/d", timeTo="now-1d/d", refreshInterval={"pause": True, "value": 0})
    for reference in history["references"]:
        if reference["id"] == "cafe-timeline":
            reference["id"] = history_chart["id"]
    return [*result, history_chart, history]
