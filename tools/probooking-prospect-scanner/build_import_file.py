#!/usr/bin/env python3
"""Build a deduplicated, Hirondelle-import-friendly prospect CSV from completed scans."""
import csv, json
from pathlib import Path
from collections import defaultdict

ROOT = Path(__file__).resolve().parent
SOURCES = [ROOT / "all_scanner_results.csv", ROOT / "all_scanner_results_no_camping.csv"]
EVIDENCE_FILES = [ROOT / "all_scanner_evidence.jsonl", ROOT / "all_scanner_evidence_no_camping.jsonl"]
OUT = ROOT / "probooking_prospects_import.csv"
SUMMARY = ROOT / "probooking_prospects_import_summary.txt"

MULTI = {
    "accommodations_sample", "communes_sample", "departments_sample",
    "regions_sample", "categories_sample", "emails_generic",
    "emails_named_or_personal", "emails_departmental",
    "emails_third_party_or_other", "phones_public", "siret_candidates"
}

def split_values(value):
    return [v.strip() for v in (value or "").split(" | ") if v.strip()]

def merge_unique(a, b):
    seen, out = set(), []
    for value in a + b:
        key = value.casefold()
        if key not in seen:
            seen.add(key)
            out.append(value)
    return out

rows = {}
fields = []
source_counts = {}
for path in SOURCES:
    if not path.exists():
        raise SystemExit(f"Missing source file: {path.name}")
    count = 0
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for col in reader.fieldnames or []:
            if col not in fields:
                fields.append(col)
        for row in reader:
            count += 1
            domain = (row.get("domain") or "").strip().lower()
            if not domain:
                continue
            if domain not in rows:
                rows[domain] = dict(row)
                continue
            old = rows[domain]
            for col in set(old) | set(row):
                if col in MULTI:
                    old[col] = " | ".join(merge_unique(split_values(old.get(col)), split_values(row.get(col))))
                elif col == "pages_scanned":
                    try:
                        old[col] = str(max(int(old.get(col) or 0), int(row.get(col) or 0)))
                    except (TypeError, ValueError):
                        pass
                elif col == "scan_status":
                    if row.get(col) == "scanned" or not old.get(col):
                        old[col] = row.get(col, old.get(col, ""))
                elif not (old.get(col) or "").strip() and (row.get(col) or "").strip():
                    old[col] = row[col]
    source_counts[path.name] = count

# Attach evidence URLs to each published email.
email_evidence = defaultdict(list)
for path in EVIDENCE_FILES:
    if not path.exists():
        continue
    with path.open(encoding="utf-8") as f:
        for line in f:
            try:
                item = json.loads(line)
            except json.JSONDecodeError:
                continue
            if item.get("type") == "email":
                key = ((item.get("domain") or "").lower(), (item.get("value") or "").lower())
                email_evidence[key] = merge_unique(email_evidence[key], item.get("evidence_urls") or [])

extra = [
    "email_for_outreach", "email_type", "email_status",
    "email_selection_reason", "all_eligible_emails", "email_evidence_urls",
    "outreach_duplicate_email"
]
for col in extra:
    if col not in fields:
        fields.append(col)

# Prefer an operator's own generic inbox; use a named/personal address only
# when no generic inbox was found. Departmental and third-party addresses are excluded.
used_email = {}
for domain in sorted(rows):
    row = rows[domain]
    generic = split_values(row.get("emails_generic"))
    named = split_values(row.get("emails_named_or_personal"))
    eligible = merge_unique(generic, named)
    selected = generic[0] if generic else (named[0] if named else "")
    email_type = "generic" if generic else ("named_or_personal" if named else "")
    duplicate = ""
    if selected:
        key = selected.casefold()
        if key in used_email:
            duplicate = "yes"
            selected = ""
            email_type = ""
        else:
            used_email[key] = domain
            duplicate = "no"
    row["email_for_outreach"] = selected
    row["email_type"] = email_type
    row["email_status"] = "ready" if selected else ("duplicate_email" if duplicate == "yes" else "no_eligible_email")
    if selected:
        row["email_selection_reason"] = (
            "First published same-domain generic address; departmental and third-party addresses excluded."
            if email_type == "generic" else
            "No generic address found; first published same-domain named/personal address selected."
        )
    elif duplicate == "yes":
        row["email_selection_reason"] = "Same address already assigned to another domain; not repeated for outreach."
    else:
        row["email_selection_reason"] = "No eligible same-domain generic or named/personal address found."
    row["all_eligible_emails"] = " | ".join(eligible)
    evidence_urls = []
    for email in eligible:
        evidence_urls = merge_unique(evidence_urls, email_evidence.get((domain, email.lower()), []))
    row["email_evidence_urls"] = " | ".join(evidence_urls)
    row["outreach_duplicate_email"] = duplicate
    rows[domain] = row

with OUT.open("w", encoding="utf-8-sig", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for domain in sorted(rows):
        writer.writerow(rows[domain])

total = len(rows)
ready = sum(1 for r in rows.values() if r["email_status"] == "ready")
duplicate = sum(1 for r in rows.values() if r["email_status"] == "duplicate_email")
missing = total - ready - duplicate
summary = [
    "Pro-Booking France – importbestand",
    f"Unieke domeinen: {total}",
    f"Unieke geselecteerde e-mailadressen: {ready}",
    f"Domeinen zonder geschikt adres: {missing}",
    f"Dubbele e-mailadressen overgeslagen: {duplicate}",
    "",
    "Selectieregel: eerst een openbaar same-domain algemeen adres (contact/info/reservation etc.);",
    "als dat ontbreekt, het eerste same-domain named/personal adres.",
    "Afdelingsadressen (zoals presse, marketing, RH, legal, DPO) en third-party/webmail-adressen",
    "worden niet geselecteerd. Adressen zijn niet mailbox-geverifieerd.",
    "",
    "Bronregels: " + json.dumps(source_counts, ensure_ascii=False),
]
SUMMARY.write_text("\n".join(summary) + "\n", encoding="utf-8")
print("\n".join(summary))
print(f"Created {OUT.name}")

# Export builder updated to trigger the import build workflow.
