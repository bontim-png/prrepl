# CCI enrichment v2 – controlled pilot

This replaces the failed per-row crawl approach with a company-first workflow.

## What changed

- Groups source rows by SIREN and searches/crawls each company once, then copies the company result back to its source rows.
- Requires `SERPER_API_KEY`; the run stops immediately if it is missing. This prevents a false-green run with 0 website searches.
- Searches French results using company name + city/postcode, filters known directories/social sites, and records the search source and score.
- Crawls the official-site candidate and follows public contact/team/management/legal pages while respecting robots.txt.
- Adds optional Wiza individual enrichment using full name + company/domain. It requests work email only, not personal email. It does not scrape LinkedIn pages.
- Wiza is OFF by default because reveals can consume paid API credits. The workflow hard-caps pilot usage at 100 reveals.
- Caches company and person lookups in SQLite so reruns do not repeat completed work.

## Required GitHub Actions secrets

In repository Settings → Secrets and variables → Actions, add:

- `SERPER_API_KEY`: valid Serper search API key. Required for website discovery.
- `WIZA_API_KEY`: Wiza API bearer key. Only required if the workflow is explicitly run with Wiza enabled.

The current old workflow did not validate the Serper secret. The logs showed the jobs completing while 207,532 rows resulted in only 16 website candidates (all in part 1) and 11 email addresses. The new workflow fails fast if Serper is unavailable.

## Wiza / LinkedIn

Use Wiza's supported API rather than automating or scraping LinkedIn pages. Wiza can accept a LinkedIn profile URL or a full name plus company/domain and return work email/profile details. API access must be enabled on the Wiza account. Confirm credits/pricing with Wiza before enabling the paid option.

Official API docs:
- https://docs.wiza.co/
- https://docs.wiza.co/using-the-api/recommended-inputs
- https://docs.wiza.co/api-reference/individual-reveals/start-individual-reveal

## Pilot procedure

1. Add and verify `SERPER_API_KEY`.
2. Run **CCI enrichment v2 pilot** with 25 or 50 unique companies first.
3. Review website candidate, source, score, crawl status, found emails, and source pages manually.
4. Only after website discovery quality is acceptable, add `WIZA_API_KEY`, confirm the credit budget, and run a small Wiza-enabled pilot (25 reveals).
5. Do not start the full 43k-company / 200k-person list until the pilot yield and cost are understood.

Output artifact: `CCI_ENRICHMENT_V2_PILOT.csv` (semicolon-delimited UTF-8).
