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
- `properties.csv`: spreadsheet-friendly projection.
- `sources_report.json`: per-domain fetched/blocked/error counters and last status.

The first version deliberately keeps source provenance and does not merge possible duplicates. Deduplication should be a separate, auditable step after source extraction quality is measured.

## Current extraction
- JSON-LD `Product`, `RealEstateListing`, `Residence`, `SingleFamilyResidence`, `Apartment`, `House` and nested graph objects.
- Open Graph and standard metadata.
- Conservative HTML fallback for title, description, price and image.
- Listing URL discovery from same-domain anchors; pagination and listing pages are bounded by `--max-pages`.

Dynamic pages are rendered with Playwright. If a site blocks or disallows automation, the crawler stops for that domain.
