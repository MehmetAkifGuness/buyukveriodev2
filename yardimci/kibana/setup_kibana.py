"""Data View, Discover görünümü ve 8 panelli canlı dashboard oluşturur."""

import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from .dashboard_objects import DATA_VIEW_ID, DASHBOARD_ID, HISTORY_DASHBOARD_ID, SEARCH_ID, objects


ROOT = Path(__file__).resolve().parents[2]


def request(base, path, body=None):
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = Request(base.rstrip("/") + path, data=data,
                  headers={"Content-Type": "application/json", "kbn-xsrf": "cafe-setup"})
    try:
        with urlopen(req, timeout=60) as response:
            return response.read()
    except HTTPError as exc:
        raise RuntimeError(f"Kibana HTTP {exc.code}: {exc.read().decode('utf-8', errors='replace')}") from exc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kibana-url", default="http://127.0.0.1:5601")
    args = parser.parse_args()
    base = args.kibana_url
    for identifier, title, index in (
        (DATA_VIEW_ID, "Kafe Ödemeleri", "cafe-payments"),
        ("cafe-rejected-view", "Kafe Reddedilen Kayıtlar", "cafe-payments-rejected"),
    ):
        request(base, "/api/data_views/data_view", {"override": True, "data_view": {
            "id": identifier, "title": index, "name": title, "timeFieldName": "timestamp"}})
    request(base, "/api/data_views/default", {"data_view_id": DATA_VIEW_ID, "force": True})
    for obj in objects():
        request(base, f"/api/saved_objects/{obj['type']}/{obj['id']}?overwrite=true",
                {"attributes": obj["attributes"], "references": obj["references"]})
    exported = request(base, "/api/saved_objects/_export", {
        "objects": [{"type": "dashboard", "id": DASHBOARD_ID},
                    {"type": "dashboard", "id": HISTORY_DASHBOARD_ID},
                    {"type": "search", "id": SEARCH_ID},
                    {"type": "index-pattern", "id": "cafe-rejected-view"}],
        "includeReferencesDeep": True,
    })
    (ROOT / "yardimci" / "kibana" / "saved-objects.ndjson").write_bytes(exported)
    print(f"Dashboard: {base}/app/dashboards#/view/{DASHBOARD_ID}")
    print(f"30 günlük analiz: {base}/app/dashboards#/view/{HISTORY_DASHBOARD_ID}")
    print(f"Discover: {base}/app/discover#/view/{SEARCH_ID}")


if __name__ == "__main__":
    main()
