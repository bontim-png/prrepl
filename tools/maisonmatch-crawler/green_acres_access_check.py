#!/usr/bin/env python3
"""Check Green-Acres access signals without crawling or extracting property listings.

This is deliberately a compliance/availability probe only. It fetches robots.txt,
the public terms page and the official XML transfer documentation. It does not
request search-result pages, property detail pages, images, APIs or feeds.
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
from datetime import datetime, timezone

BASE = "https://www.green-acres.fr"
UA = "MaisonMatch-AccessCheck/1.0 (+https://github.com/bontim-png/prrepl)"
TIMEOUT = 20


def fetch(url: str) -> dict:
    request = urllib.request.Request(
        url,
        headers={"User-Agent": UA, "Accept": "text/plain,text/html,application/xml;q=0.9,*/*;q=0.5"},
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            body = response.read(1_500_000).decode("utf-8", errors="replace")
            return {
                "url": url,
                "status": response.status,
                "final_url": response.geturl(),
                "content_type": response.headers.get("Content-Type", ""),
                "body": body,
            }
    except urllib.error.HTTPError as exc:
        return {"url": url, "status": exc.code, "error": str(exc), "body": ""}
    except Exception as exc:  # network/DNS/TLS errors are reported, not bypassed
        return {"url": url, "status": None, "error": f"{type(exc).__name__}: {exc}", "body": ""}


def main() -> int:
    robots = fetch(BASE + "/robots.txt")
    time.sleep(2)
    terms = fetch(BASE + "/en/terms-of-use")
    time.sleep(2)
    gateway = fetch(BASE + "/fr/GatewayInfo")

    rp = urllib.robotparser.RobotFileParser()
    if robots.get("status") == 200:
        rp.set_url(BASE + "/robots.txt")
        rp.parse(robots["body"].splitlines())
        robots_state = "available"
        search_allowed = rp.can_fetch(UA, BASE + "/fr/")
        detail_allowed = rp.can_fetch(UA, BASE + "/fr/annonces")
    else:
        robots_state = "unavailable"
        search_allowed = False
        detail_allowed = False

    terms_text = terms.get("body", "").lower()
    terms_loaded = terms.get("status") == 200
    terms_flags = {
        "intellectual_property_section": "intellectual property rights" in terms_text,
        "reproduction_restriction_text": "reproduction" in terms_text and "prohibited" in terms_text,
    }
    gateway_text = gateway.get("body", "").lower()
    gateway_loaded = gateway.get("status") == 200
    gateway_flags = {
        "xml_transfer_documentation": "xml" in gateway_text and ("transfer" in gateway_text or "transfert" in gateway_text),
        "agency_admin_activation": "transfer" in gateway_text and "agency" in gateway_text,
    }

    # No listing URL is requested. Even an Allow result is not legal permission
    # to copy/reuse listings; explicit authorization or a licensed feed is needed.
    if robots_state != "available":
        verdict = "BLOCKED_ROBOTS_UNAVAILABLE"
    elif not search_allowed or not detail_allowed:
        verdict = "BLOCKED_BY_ROBOTS"
    elif not terms_loaded:
        verdict = "HOLD_TERMS_UNAVAILABLE"
    else:
        verdict = "ROBOTS_ALLOW_BUT_AUTHORIZATION_REQUIRED"

    report = {
        "source": "Green-Acres France",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "user_agent": UA,
        "scope": "robots.txt + terms page + official XML transfer documentation only; no property listings fetched",
        "robots": {
            "status": robots.get("status"),
            "state": robots_state,
            "search_path_allowed": search_allowed,
            "detail_sample_path_allowed": detail_allowed,
            "error": robots.get("error"),
        },
        "terms": {"status": terms.get("status"), "loaded": terms_loaded, **terms_flags, "error": terms.get("error")},
        "official_gateway": {"status": gateway.get("status"), "loaded": gateway_loaded, **gateway_flags, "error": gateway.get("error")},
        "verdict": verdict,
        "next_step": "Request written permission and a licensed incoming data feed/API. The documented XML gateway is for agencies to SEND their own listings to Green-Acres; it is not an export of Green-Acres listings.",
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if robots.get("status") == 200 and terms_loaded and gateway_loaded else 1


if __name__ == "__main__":
    sys.exit(main())
