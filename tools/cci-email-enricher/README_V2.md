# CCI enrichment v2 – zero-budget pilot

This pilot has no paid API dependencies: no Serper, no Wiza, no API keys, and no paid credits.

## How it works
- Processes one record per unique SIREN, then maps company results back to all people for that company.
- Uses public HTML search-result pages (Google first; DuckDuckGo HTML fallback) to discover official company websites. Search engines can throttle automated access; the script records blocks/errors and does not bypass CAPTCHAs.
- Crawls public pages on the candidate's official website, follows contact/team/management/legal links, and respects robots.txt.
- Captures published business email addresses. A person-specific email is assigned only when the person's name and the published address occur together in the same short page text block. No addresses are invented or guessed.
- Does not scrape LinkedIn or use paid person-enrichment services.
- Caches company results in SQLite to avoid repeating completed lookups.

## Run
Use GitHub Actions → CCI enrichment v2 zero-budget pilot → Run workflow. Start with 100 companies. No repository secrets are required.

## Important limits
This is a best-effort public-web workflow, not an unlimited search API. Google and other search engines may block or rate-limit automated requests. The script uses a conservative delay, does not circumvent access controls, and falls back to DuckDuckGo HTML when Google blocks. If both block, the input website (if present) is still crawled. Search results must be reviewed before treating a candidate as the official website.

All email addresses are public addresses found on source pages; this workflow does not verify mailbox deliverability.
