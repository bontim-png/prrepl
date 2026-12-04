# CCI France – agency email enricher

This tool enriches a spreadsheet while keeping one agency per row. It records which contact names should be searched, then applies this order:

1. Published personal business email matching a contact/director name in that row.
2. If no matching personal address is published, a general agency mailbox.
3. Another email on the agency's own domain, marked for manual review.
4. Otherwise, a clear no-email-found status.

## Added columns

- Auto - contactpersonen te zoeken
- Auto - persoonlijk e-mail
- Auto - algemeen e-mail
- Auto - gekozen e-mail
- Auto - e-mailtype gekozen
- Auto - prioriteit/status
- Auto - score and Auto - bron e-mail
- Auto - alle gepubliceerde e-mails, Auto - telefoons
- Auto - crawl status, Auto - pagina's onderzocht, Auto - reden selectie and Auto - datum onderzoek

## Run locally

Install Python 3.10+ and run:

    python -m pip install -r requirements.txt
    python cci_email_enricher.py --input "/path/to/prospects.xlsx" --output "prospects_emails.xlsx" --sheet "Batch 31-530" --limit 100

Review the first 100 rows, then run again without --limit to process the full sheet. A SQLite cache stores crawled domains so they are not repeatedly downloaded.

If website cells are blank, optional official-site discovery is available through Serper. Set SERPER_API_KEY in your local environment. A discovered website is a candidate and should be checked.

## Important

Keep the prospect workbook and generated contact data local; do not commit them to this public repository. The crawler reads public website HTML, mailto links and JSON-LD, respects robots.txt, and pauses between requests. It does not guess email patterns, test mailbox existence, bypass access controls or scrape logged-in services. A published address is not proof that the mailbox is active. Review results and comply with applicable privacy and marketing rules.

Input should contain one row per agency and ideally columns for company, website, contact first/last name, director names, city and postcode. Dutch and French column headings are supported; edit ALIASES in the script to add others.
