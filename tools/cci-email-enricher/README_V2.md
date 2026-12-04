# CCI enrichment V3 – multi-source pilot

This pilot is still zero-budget and uses no paid search API, Wiza, LinkedIn scraping, or API key.

## What changed after V2
- Searches four independent public search providers: Bing, Yahoo, Qwant and Brave. A provider returning HTTP 403/429/503 is recorded and the next provider is tried. No CAPTCHA or access-control bypass is attempted.
- Adds the free French government API Recherche d'entreprises to verify each SIREN and retrieve the official legal name, administrative status, registered address and NAF activity code.
- Searches using company name + postcode + city, then company name + SIREN, and uses the registry legal name as a third query.
- Uses a deterministic shuffled sample so the 100-company pilot is not just the first town/department in a geographically sorted export.
- Uses a separate V3 cache table so V2's failed search results are not mistakenly reused.
- Separates email addresses on the candidate website's own domain from external addresses. External addresses are retained in a review column, not silently treated as the agency's own email.
- Retains the conservative rule: no guessed addresses and no personal address unless the person's name and published address occur together on the same page text block.

## Run
GitHub Actions → **CCI enrichment v3 multi-source pilot** → Run workflow. Start with 100 companies and review the result before increasing the batch size.

## Result columns
The existing V2 columns are retained for compatibility. V3 adds:
- `V3 - Sirene status`
- `V3 - officiële bedrijfsnaam`
- `V3 - officieel adres`
- `V3 - NAF`
- `V3 - e-mails domein website`
- `V3 - externe e-mails (controle)`

## Limits and quality controls
- Public search HTML is not a guaranteed API; providers may still throttle automated requests.
- The French government enterprise API is for identity/legal verification, not email discovery. It has a published limit of up to 7 requests/second and may throttle shared cloud IPs; the script retries HTTP 429 using Retry-After.
- A discovered website is a candidate, not proof of ownership. Review company name, town, postcode and SIREN before treating it as verified.
- Email addresses are published addresses only; mailbox deliverability is not tested.
- External email domains are flagged separately because they can belong to a web agency, hosting provider or unrelated third party.
- The pilot samples 100 unique SIRENs across the complete source data; it does not yet process all 207,532 rows.
