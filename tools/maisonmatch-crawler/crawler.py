#!/usr/bin/env python3
"""Conservative, provenance-first crawler for permitted public property listing URLs."""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse, urldefrag
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError

UA = "MaisonMatchResearchBot/0.1 (+contact: replace-with-your-contact-email)"
PROPERTY_HINTS = re.compile(r"(annonce|bien[-_ ]immobilier|immobilier|maison|appartement|villa|terrain|vente|achat|property|listing)", re.I)
PRICE_RE = re.compile(r"(?:€|EUR)\s?([\d\s.,]+)|([\d\s.,]+)\s?(?:€|EUR)", re.I)
ROOMS_RE = re.compile(r"(\d{1,2})\s*(?:pièces?|pieces?|rooms?|kamers?)", re.I)
BEDROOMS_RE = re.compile(r"(\d{1,2})\s*(?:chambres?|bedrooms?|slaapkamers?)", re.I)
BATHROOMS_RE = re.compile(r"(\d{1,2})\s*(?:salles?\s+de\s+bain|bathrooms?|badkamers?)", re.I)
AREA_RE = re.compile(r"(\d[\d\s.,]*)\s?m[²2]", re.I)
CSV_FIELDS = ["source_domain","listing_url","title","price_eur","property_type","description","living_area_m2","land_area_m2","rooms","bedrooms","bathrooms","city","postal_code","swimming_pool","garden","terrace","balcony","garage","parking","fireplace","air_conditioning","features","image_urls","published_at","scraped_at","extraction_method"]

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def clean_text(value):
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return ""
    return re.sub(r"\s+", " ", str(value)).strip()

def walk_jsonld(node):
    if isinstance(node, list):
        for item in node:
            yield from walk_jsonld(item)
    elif isinstance(node, dict):
        yield node
        graph = node.get("@graph")
        if graph:
            yield from walk_jsonld(graph)
        for key in ("itemListElement", "mainEntity", "mainEntityOfPage"):
            if key in node:
                yield from walk_jsonld(node[key])

def normalize_price(value):
    if isinstance(value, dict):
        value = value.get("price") or value.get("value")
    if value is None:
        return None
    raw = re.sub(r"[^0-9]", "", str(value))
    try:
        number = int(raw)
        return number if number > 0 else None
    except ValueError:
        return None

FEATURE_PATTERNS = {
    "swimming_pool": re.compile(r"\b(piscine\w*|pool\b|zwembad\w*|swimming\s+pool)\b", re.I),
    "garden": re.compile(r"\b(jardin\w*|garden\w*|tuin\w*)\b", re.I),
    "terrace": re.compile(r"\b(terrasse\w*|terrace\w*|terras\w*)\b", re.I),
    "balcony": re.compile(r"\b(balcon\w*|balcony|balkon\w*)\b", re.I),
    "garage": re.compile(r"\b(garage\w*)\b", re.I),
    "parking": re.compile(r"\b(parking|stationnement|car\s+park|parkeerplaats)\b", re.I),
    "fireplace": re.compile(r"\b(cheminée|fireplace|open haard)\b", re.I),
    "air_conditioning": re.compile(r"\b(climatisation|air[- ]conditioning|airco)\b", re.I),
}

def flatten_features(value):
    parts = []
    if isinstance(value, str):
        parts.append(value)
    elif isinstance(value, dict):
        for key in ("name", "value", "description"):
            if value.get(key):
                parts.extend(flatten_features(value[key]))
    elif isinstance(value, list):
        for entry in value:
            parts.extend(flatten_features(entry))
    return parts

def extract_features(item, text):
    structured = " ".join(flatten_features(item.get("amenityFeature", [])))
    haystack = (structured + " " + text).lower()
    found = [name for name, pattern in FEATURE_PATTERNS.items() if pattern.search(haystack)]
    return found

def extract_listing(page_url, html, source_domain):
    soup = BeautifulSoup(html, "html.parser")
    candidates = []
    for script in soup.select('script[type="application/ld+json"]'):
        try:
            data = json.loads(script.string or script.get_text())
        except (json.JSONDecodeError, TypeError):
            continue
        candidates.extend(walk_jsonld(data))

    chosen = None
    for item in candidates:
        types = item.get("@type", [])
        if isinstance(types, str):
            types = [types]
        typetext = " ".join(types).lower()
        if any(t in typetext for t in ("realestatelisting","singlefamilyresidence","residence","apartment","house","product")):
            chosen = item
            break
    item = chosen or {}
    title = clean_text(item.get("name")) or clean_text(soup.title.get_text(" ",strip=True) if soup.title else "")
    description = clean_text(item.get("description"))
    if not description:
        desc = soup.select_one('meta[name="description"],meta[property="og:description"]')
        description = clean_text(desc.get("content")) if desc else ""
    if not description:
        description = clean_text(soup.get_text(" ", strip=True))[:1800]

    offers = item.get("offers", {})
    price = normalize_price(offers if offers else item.get("price"))
    if price is None:
        meta_price = soup.select_one('meta[property="product:price:amount"],meta[property="og:price:amount"],meta[itemprop="price"]')
        price = normalize_price(meta_price.get("content") or meta_price.get("value")) if meta_price else None
    body_text = clean_text(soup.get_text(" ", strip=True))
    if price is None:
        match = PRICE_RE.search(title + " " + description + " " + body_text[:12000])
        if match:
            price = normalize_price(match.group(1) or match.group(2))

    image_urls = []
    images = item.get("image", [])
    if isinstance(images, str):
        images = [images]
    if isinstance(images, dict):
        images = [images.get("url") or images.get("contentUrl")]
    for image in images:
        if isinstance(image, dict):
            image = image.get("url") or image.get("contentUrl")
        if image:
            image_urls.append(urljoin(page_url, str(image)))
    og_image = soup.select_one('meta[property="og:image"]')
    if og_image and og_image.get("content"):
        image_urls.append(urljoin(page_url, og_image["content"]))

    text = title + " " + description + " " + body_text[:12000]
    features = extract_features(item, text)
    area_matches = AREA_RE.findall(text)
    area = None
    if area_matches:
        try:
            area = float(re.sub(r"[^0-9]", "", area_matches[0]))
        except ValueError:
            pass
    address = item.get("address", {})
    if isinstance(address, str):
        address = {}
    city = clean_text(address.get("addressLocality"))
    postal = clean_text(address.get("postalCode"))
    type_value = item.get("@type", "")
    if isinstance(type_value, list):
        type_value = ",".join(type_value)

    # Do not require listing-specific URL slugs: many agencies use numeric IDs.
    real_estate_markers = re.findall(
        r"\b(maison|maisonnette|villa|appartement|terrain|propriété|property|house|apartment|land|woning|huis|immobilier|à vendre|for sale|te koop|m²|m2|chambres?|bedrooms?|slaapkamers?)\b",
        text, re.I
    )
    is_listing = bool(chosen) or (
        bool(title) and bool(price) and
        (bool(PROPERTY_HINTS.search(page_url + " " + title)) or len(real_estate_markers) >= 2)
    )
    if not is_listing:
        return None

    return {
        "source_domain": source_domain,
        "listing_url": page_url,
        "title": title[:300],
        "price_eur": price,
        "property_type": clean_text(type_value),
        "description": description[:3000],
        "living_area_m2": area,
        "land_area_m2": None,
        "rooms": int(ROOMS_RE.search(text).group(1)) if ROOMS_RE.search(text) else None,
        "bedrooms": int(BEDROOMS_RE.search(text).group(1)) if BEDROOMS_RE.search(text) else None,
        "bathrooms": int(BATHROOMS_RE.search(text).group(1)) if BATHROOMS_RE.search(text) else None,
        "city": city,
        "postal_code": postal,
        "swimming_pool": "swimming_pool" in features,
        "garden": "garden" in features,
        "terrace": "terrace" in features,
        "balcony": "balcony" in features,
        "garage": "garage" in features,
        "parking": "parking" in features,
        "fireplace": "fireplace" in features,
        "air_conditioning": "air_conditioning" in features,
        "features": features,
        "image_urls": list(dict.fromkeys(image_urls))[:20],
        "published_at": clean_text(item.get("datePosted") or item.get("datePublished")),
        "scraped_at": now_iso(),
        "extraction_method": "jsonld" if chosen else "metadata_html"
    }

class SiteState:
    def __init__(self):
        self.robots = {}
        self.last_request = defaultdict(float)
        self.report = defaultdict(lambda: {"visited":0,"listings":0,"robots_denied":0,"http_errors":0,"timeouts":0,"status":"not_started","notes":[],"pages":[]})

    async def allowed(self, url):
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        if origin not in self.robots:
            rp = RobotFileParser()
            rp.set_url(origin + "/robots.txt")
            try:
                # Read robots with a short timeout through urllib's own fetch.
                await asyncio.to_thread(rp.read)
                self.robots[origin] = rp
            except Exception:
                # Fail closed when robots.txt cannot be checked.
                self.robots[origin] = None
        rp = self.robots[origin]
        if rp is None:
            return False
        return rp.can_fetch(UA, url)

    async def throttle(self, domain, delay):
        wait = delay - (time.monotonic() - self.last_request[domain])
        if wait > 0:
            await asyncio.sleep(wait)
        self.last_request[domain] = time.monotonic()

async def main_async(args):
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    urls = list(args.start_url or [])
    if args.url_file:
        urls.extend(line.strip() for line in Path(args.url_file).read_text(encoding="utf-8").splitlines() if line.strip() and not line.startswith("#"))
    urls = list(dict.fromkeys(urls))
    if not urls:
        raise SystemExit("Supply --start-url or --url-file")

    state = SiteState()
    queue = list(urls)
    queued = set(urls)
    seen = set()
    listings = {}
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        context = await browser.new_context(user_agent=UA, locale="fr-FR")
        page = await context.new_page()
        while queue and len(seen) < args.max_pages:
            url = queue.pop(0)
            url, _ = urldefrag(url)
            if url in seen:
                continue
            parsed = urlparse(url)
            if parsed.scheme not in ("http","https") or not parsed.netloc:
                continue
            domain = parsed.netloc.lower()
            seen.add(url)
            report = state.report[domain]
            report["status"] = "running"
            if not await state.allowed(url):
                report["robots_denied"] += 1
                report["status"] = "robots_denied"
                continue
            await state.throttle(domain, args.delay)
            try:
                response = await page.goto(url, wait_until="domcontentloaded", timeout=args.timeout * 1000)
                if response and response.status in (401,403,429,451):
                    report["status"] = f"access_denied_{response.status}"
                    report["notes"].append("Stopped after access restriction; no bypass attempted.")
                    continue
                if response and response.status >= 400:
                    report["http_errors"] += 1
                    report["status"] = f"http_{response.status}"
                    continue
                try:
                    await page.wait_for_load_state("networkidle", timeout=5000)
                except PlaywrightTimeoutError:
                    pass
                html = await page.content()
                report["visited"] += 1
                page_soup = BeautifulSoup(html, "html.parser")
                page_title = clean_text(page_soup.title.get_text(" ", strip=True) if page_soup.title else "")
                listing = extract_listing(url, html, domain)
                report["pages"].append({"url":url,"title":page_title[:180],"listing_detected":bool(listing)})
                if listing:
                    listings[url] = listing
                    report["listings"] += 1

                if args.follow_links:
                    soup = BeautifulSoup(html, "html.parser")
                    links = []
                    for a in soup.select("a[href]"):
                        href = urljoin(url, a.get("href",""))
                        href, _ = urldefrag(href)
                        p2 = urlparse(href)
                        if p2.netloc.lower() != domain or href in queued or href in seen:
                            continue
                        label = clean_text(a.get_text(" ",strip=True))
                        path_parts = [part for part in p2.path.split("/") if part]
                        has_listing_hint = bool(PROPERTY_HINTS.search(href + " " + label))
                        detail_like = len(path_parts) >= 2 and not any(
                            token in p2.path.lower() for token in ("/contact", "/about", "/legal", "/privacy", "/login", "/account")
                        )
                        if has_listing_hint or detail_like:
                            links.append(href)
                    for link in links[:args.links_per_page]:
                        if len(queued) < args.max_pages * 3:
                            queued.add(link)
                            queue.append(link)
            except PlaywrightTimeoutError:
                report["timeouts"] += 1
                report["status"] = "timeout"
            except Exception as exc:
                report["http_errors"] += 1
                report["status"] = "error"
                report["notes"].append(type(exc).__name__ + ": " + str(exc)[:180])
        await browser.close()

    jsonl = out / "properties.jsonl"
    with jsonl.open("w",encoding="utf-8") as f:
        for record in listings.values():
            f.write(json.dumps(record,ensure_ascii=False) + "\n")
    with (out / "properties.csv").open("w",newline="",encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f,fieldnames=CSV_FIELDS,extrasaction="ignore")
        writer.writeheader()
        for record in listings.values():
            row = dict(record)
            row["image_urls"] = " | ".join(row["image_urls"])
            writer.writerow(row)
    report_json = {k:dict(v) for k,v in state.report.items()}
    (out / "sources_report.json").write_text(json.dumps(report_json,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps({"pages_seen":len(seen),"listings_found":len(listings),"domains":report_json},ensure_ascii=False,indent=2))

def parse_args():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start-url",action="append",default=[],help="Permitted public search/listing URL; repeat for multiple sources")
    ap.add_argument("--url-file",help="Text file with one start URL per line")
    ap.add_argument("--output-dir",default="output")
    ap.add_argument("--max-pages",type=int,default=40)
    ap.add_argument("--delay",type=float,default=3.0,help="Minimum delay between requests to the same domain")
    ap.add_argument("--timeout",type=int,default=25)
    ap.add_argument("--links-per-page",type=int,default=8)
    ap.add_argument("--follow-links",action="store_true")
    return ap.parse_args()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main_async(parse_args()))
    except KeyboardInterrupt:
        sys.exit(130)
