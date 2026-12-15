# MaisonMatch public property crawler

Experimental crawler for publicly accessible French property listings. It accepts arbitrary listing/search URLs, uses a shared extraction pipeline, and writes JSONL + CSV results.

## Important limits
There is no universal crawler that can reliably read every portal. Sites can render content differently, require accounts, block automated access, or prohibit automated collection. This tool:
- checks and respects each site's robots.txt;
- uses a conservative per-domain delay and page limit;
- does not bypass logins, CAPTCHAs, paywalls, bot checks, or access denials;
- records blocked/failed sources instead of disguising failures;
- extracts public page metadata and JSON-LD where available.

Use it only where automated access is permitted by the site's terms and applicable law. A domain being publicly reachable does not itself grant permission to scrape it.

## Run locally
Python 3.11+ recommended.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r tools/maisonmatch-crawler/requirements.txt
playwright install chromium
python tools/maisonmatch-crawler/crawler.py \
  --start-url "https://www.example.fr/recherche?transaction=vente&..." \
  --max-pages 20 \
  --output-dir output
```

On Windows, activate the venv with `.venv\\Scripts\\activate`.

Multiple URLs can be supplied by repeating `--start-url`. You can also provide a newline-delimited URL file using `--url-file`.

## GitHub Actions pilot
Open Actions → **MaisonMatch public crawler pilot** → Run workflow. Supply one or more real search-result URLs that you have checked are permitted for automated access. The workflow saves CSV, JSONL and a source report as an artifact.

Do not put credentials, cookies, tokens, or private account URLs in workflow inputs.

## Output
- `properties.jsonl`: one normalized record per listing URL.
- `properties.csv`: spreadsheet-friendly projection, including boolean amenity columns and a normalized `features` list.\n\nAmenity values are best-effort signals: `true` means the feature was found in the page data/text; `false` means it was not detected, not necessarily that the property lacks it.
- `sources_report.json`: per-domain fetched/blocked/error counters and last status.

The first version deliberately keeps source provenance and does not merge possible duplicates. Deduplication should be a separate, auditable step after source extraction quality is measured.

## Current extraction
- JSON-LD `Product`, `RealEstateListing`, `Residence`, `SingleFamilyResidence`, `Apartment`, `House` and nested graph objects.
- Open Graph and standard metadata.
- Conservative HTML fallback for title, description, price and image (images are optional and never block a record).\n- Amenity detection from structured `amenityFeature` data and listing text, including swimming pool, garden, terrace, balcony, garage, parking, fireplace and air conditioning. French, Dutch and English terms are recognized.
- Listing URL discovery from same-domain anchors; pagination and listing pages are bounded by `--max-pages`.

Dynamic pages are rendered with Playwright. If a site blocks or disallows automation, the crawler stops for that domain.


## Licensed listings API import (Stream Estate)

For a large, deduplicated feed of active French listings, use the documented Stream Estate API rather than collecting the six portals independently. The provider documents POST /properties at https://api-v2.stream.estate/properties, authenticated with X-API-KEY, cursor pagination (up to 100 records per page), and property/transaction/date filters.

1. Create a provider account and confirm the licence permits MaisonMatch's intended storage, display and onward use.
2. Add the API key as the GitHub Actions secret `STREAM_ESTATE_API_KEY` or set it in the local environment.
3. Run:
   `STREAM_ESTATE_API_KEY=... python tools/maisonmatch-crawler/stream_estate_import.py --max-pages 10 --size 100 --output-dir output`

The importer writes `properties.jsonl`, `properties.csv`, and `import_report.json`. It defaults to houses, apartments, land and other sale properties. It stops safely if a subsequent-page cursor is not present in the API response. The importer does not claim that the six named portals' individual terms authorize scraping; the API provider's licence controls use of its feed.
