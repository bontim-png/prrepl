# CCI V13 — source-led public inbox research

V13 replaces the previous V12 workflow. It only exports generic/shared business inboxes explicitly published on public pages or PDFs whose content independently matches the company identity and real-estate activity. It does not guess addresses or harvest personal staff mailboxes.

Discovery: exact SIREN match against the French government API; only NAF 68.31Z proceeds. Search engines Bing RSS, Startpage, Qwant and DuckDuckGo are isolated so a failing provider does not cancel the search. Candidate sites are crawled for contact, team, legal, fees and agency pages; sitemap and robots.txt are checked; linked public PDFs (fee schedules, legal notices, brochures) are parsed with pypdf. Emails are extracted from visible text, mailto links and Cloudflare obfuscation. Every exported inbox has an evidence URL.

Outputs:
- 01_company_status.csv
- 02_verified_general_emails.csv
- 03_email_evidence.csv
- 04_site_candidates.csv

Checkpoints are saved after each company and uploaded even if a later record fails. Start with a 10-company workflow run; inspect the evidence before scaling. Publication verification is not a deliverability guarantee.
