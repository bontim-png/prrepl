# CCI V14 — Playwright browser research

V14 is a separate implementation; V13 is left unchanged.

## What it does
- Deduplicates the three CCI source CSVs by SIREN and keeps French records.
- Confirms the exact SIREN through the French government company-search API.
- Processes only NAF 68.31Z as transaction agencies. NAF 68.32A is separated for later review; other NAF codes are excluded.
- Uses a real headless Chromium browser via Playwright to inspect Bing and DuckDuckGo result pages, then visits candidate agency sites.
- Checks home, contact/legal/agency pages, selected sitemap URLs and a small number of linked PDFs.
- Collects only published generic/shared business inboxes. It intentionally excludes named-person addresses and role addresses such as accounting, HR, press and privacy.
- Stores the source URL for every email. No email address is guessed.
- Saves checkpoint CSVs after each company, so a failed run still uploads completed work.

## Run
GitHub → Actions → **CCI V14 - Playwright browser research** → Run workflow.
Start with 10 companies. The sample order is reproducible with seed 20261207; change offset to process another slice. Increase to 25 or 50 only after reviewing the first artifact.

## Output
- 01_company_status.csv — classification and processing status
- 02_verified_general_emails.csv — eligible public generic inboxes
- 03_email_evidence.csv — source URL and verification evidence
- 04_site_candidates.csv — candidate websites and identity checks

## Limitations
Playwright runs a real browser, but does not bypass CAPTCHAs or access restrictions. Search providers can still block automated requests, and a zero-email batch does not mean that no email exists. Review the site candidates and blocked-search log before scaling. The workflow is free within GitHub Actions' available usage allowance and uses no paid search API.
