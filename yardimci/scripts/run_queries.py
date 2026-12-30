"""12 Query DSL sorgusunu çalıştırır, sonuçlarını ve Console dosyasını yazar."""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from elasticsearch import Elasticsearch


ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--es-url", default="http://127.0.0.1:9200")
    parser.add_argument("--index", default="cafe-payments")
    parser.add_argument("--output", type=Path, default=ROOT / "yardimci" / "docs" / "query-results.json")
    args = parser.parse_args()
    queries = json.loads((ROOT / "yardimci" / "es" / "queries.json").read_text(encoding="utf-8"))
    client = Elasticsearch(args.es_url, request_timeout=15)
    results, console = [], []
    try:
        client.indices.refresh(index=args.index)
        for query in queries:
            response = client.search(index=args.index, body=query["body"], allow_partial_search_results=False)
            if response["timed_out"] or response["_shards"]["failed"]:
                raise RuntimeError(f"{query['id']}: eksik veya zaman aşımına uğramış sonuç")
            results.append({**query, "response": response.body})
            console.append(f"# {query['id']}: {query['title']}\nGET {args.index}/_search\n"
                           + json.dumps(query["body"], ensure_ascii=False, indent=2))
            print(f"{query['id']}: OK — {query['title']}")
    finally:
        client.close()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"executed_at": datetime.now(timezone.utc).isoformat(),
                                     "index": args.index, "queries": results},
                                    ensure_ascii=False, indent=2), encoding="utf-8")
    (ROOT / "yardimci" / "es" / "queries.http").write_text("\n\n".join(console) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
