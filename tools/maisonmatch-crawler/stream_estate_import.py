#!/usr/bin/env python3
"""Licensed Stream Estate API importer for MaisonMatch.

Requires an API key supplied via STREAM_ESTATE_API_KEY. This consumes the
provider's documented API; it does not crawl or bypass individual portals.
"""
from __future__ import annotations
import argparse, csv, json, os, sys, time
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

API_URL = "https://api-v2.stream.estate/properties"
FIELDS = ["id","property_type","transaction_type","price_eur","living_area_m2","rooms","city","postal_code","latitude","longitude","listing_urls","raw_json"]

def request_page(api_key, body):
    req = Request(API_URL, data=json.dumps(body).encode(), headers={
        "X-API-KEY": api_key, "Content-Type": "application/json",
        "Accept": "application/json", "User-Agent": "MaisonMatch/1.0"
    }, method="POST")
    try:
        with urlopen(req, timeout=45) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        detail = exc.read(1000).decode("utf-8","replace")
        raise RuntimeError(f"Stream Estate API HTTP {exc.code}: {detail}") from exc
    except (URLError, TimeoutError) as exc:
        raise RuntimeError(f"Stream Estate API connection error: {exc}") from exc

def flatten_property(item):
    attrs = item.get("attributes") or item
    relationships = item.get("relationships") or {}
    listings = attrs.get("listings") or []
    if not listings and isinstance(relationships, dict):
        listings = relationships.get("listings", {}).get("data", [])
    city = attrs.get("city") or {}
    if isinstance(city, str): city = {"name": city}
    urls = []
    for listing in listings if isinstance(listings, list) else []:
        if isinstance(listing, dict):
            url = listing.get("url") or (listing.get("attributes") or {}).get("url")
            if url: urls.append(url)
    return {
        "id": item.get("id") or attrs.get("id"),
        "property_type": attrs.get("type") or attrs.get("propertyType"),
        "transaction_type": attrs.get("transactionType") or attrs.get("transaction"),
        "price_eur": attrs.get("price"),
        "living_area_m2": attrs.get("surface") or attrs.get("livingArea"),
        "rooms": attrs.get("rooms"),
        "city": city.get("name") if isinstance(city,dict) else None,
        "postal_code": attrs.get("postalCode") or (city.get("postalCode") if isinstance(city,dict) else None),
        "latitude": attrs.get("latitude") or (attrs.get("geo") or {}).get("latitude"),
        "longitude": attrs.get("longitude") or (attrs.get("geo") or {}).get("longitude"),
        "listing_urls": urls,
        "raw_json": json.dumps(item,ensure_ascii=False,separators=(",",":"))
    }

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--max-pages",type=int,default=10)
    parser.add_argument("--size",type=int,default=100)
    parser.add_argument("--output-dir",default="output")
    parser.add_argument("--updated-since",default=None,help="ISO timestamp, e.g. 2026-12-01T00:00:00Z")
    args=parser.parse_args()
    key=os.environ.get("STREAM_ESTATE_API_KEY")
    if not key:
        raise SystemExit("Missing STREAM_ESTATE_API_KEY. Create a provider account and confirm your data licence first.")
    if not 1 <= args.size <= 100: raise SystemExit("--size must be between 1 and 100")
    body={"criteria":{"property":{"type":{"in":["HOUSE","APARTMENT","LAND","OTHER"]},"transaction":{"type":"SELL"}}},
          "sort":{"field":"UPDATED_AT","direction":"ASC"},"paginationType":"CURSOR","size":args.size}
    if args.updated_since:
        body["criteria"]["dates"]={"updatedAt":{"from":args.updated_since}}
    out=Path(args.output_dir); out.mkdir(parents=True,exist_ok=True)
    records=[]; cursor=None; total=None
    for page_no in range(args.max_pages):
        page_body=dict(body)
        if cursor: page_body["cursor"]=cursor
        payload=request_page(key,page_body)
        data=payload.get("data") or []
        records.extend(flatten_property(row) for row in data if isinstance(row,dict))
        meta=payload.get("meta") or {}
        total=meta.get("totalItems",total)
        if not meta.get("hasNextPage"): break
        next_cursor=meta.get("nextCursor") or meta.get("endCursor") or meta.get("cursor")
        if not next_cursor:
            print("API indicates another page but did not return a documented cursor field; stopping safely.",file=sys.stderr)
            break
        cursor=next_cursor
        time.sleep(0.25)
    with (out/"properties.jsonl").open("w",encoding="utf-8") as f:
        for row in records: f.write(json.dumps(row,ensure_ascii=False)+"\n")
    with (out/"properties.csv").open("w",encoding="utf-8",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=FIELDS); writer.writeheader()
        for row in records: writer.writerow({**row,"listing_urls":" | ".join(row["listing_urls"])})
    report={"provider":"Stream Estate API","records_imported":len(records),"provider_total_reported":total,
            "pages_requested":page_no+1 if 'page_no' in locals() else 0,
            "note":"Records retrieved under the API account's terms and licence. Check permitted storage, display and redistribution before production use."}
    (out/"import_report.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps(report,ensure_ascii=False,indent=2))

if __name__=="__main__": main()
