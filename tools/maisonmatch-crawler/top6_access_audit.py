#!/usr/bin/env python3
"""Audit robots.txt and published terms for the six selected French property portals.
This audit deliberately does not fetch search results, listing pages, APIs, or images.
"""
import json, re, urllib.request
from datetime import datetime, timezone
from urllib.robotparser import RobotFileParser

SITES = [
    {"name":"Leboncoin","home":"https://www.leboncoin.fr","terms":"https://www.leboncoin.fr/dc/cgu","terms_block":r"autorisation expresse et préalable|extraire.*annonces|extraction.*réutilisation"},
    {"name":"SeLoger","home":"https://www.seloger.com","terms":"https://www.seloger.com/Conditions_Generales_d_Utilisation.html","terms_block":r"opposition au droit de fouille|scraping|extraction.*strictement prohibée"},
    {"name":"Bien'ici","home":"https://www.bienici.com","terms":"https://www.bienici.com/informations-legales","terms_block":r"systèmes automatisés|extraire ou collecter|utilisation privée"},
    {"name":"ParuVendu","home":"https://www.paruvendu.fr","terms":"https://www.paruvendu.fr/pa/informations-legales","terms_block":r"extraction|réutilisation|robot|automatis"},
    {"name":"PAP","home":"https://www.pap.fr","terms":"https://www.pap.fr/groupe/cgu","terms_block":r"extraire, réutiliser ou indexer|automatisée ou manuelle|fins strictement personnelles"},
    {"name":"Logic-Immo","home":"https://www.logic-immo.com","terms":"https://www.logic-immo.com/conditions-generales-d-utilisation.html","terms_block":r"autorisation expresse et préalable|robot|opposition au droit de fouille"},
]
UA="MaisonMatch-AccessAudit/1.0 (+https://github.com/bontim-png/prrepl)"
def get(url):
    req=urllib.request.Request(url,headers={"User-Agent":UA})
    try:
        with urllib.request.urlopen(req,timeout=20) as r:
            return r.status,r.read(1_500_000).decode("utf-8","replace"),None
    except Exception as e:
        return getattr(e,"code",None),"",str(e)
def audit(site):
    root=site["home"]
    status,robots,error=get(root+"/robots.txt")
    allowed=None
    if status==200:
        rp=RobotFileParser(); rp.parse(robots.splitlines())
        allowed=rp.can_fetch(UA,root+"/")
    ts,terms,te=get(site["terms"])
    blocked=bool(re.search(site["terms_block"],terms,re.I|re.S))
    return {"site":site["name"],"robots_http":status,"robots_allows_home_for_audit_agent":allowed,
            "robots_error":error,"terms_http":ts,"terms_loaded":bool(terms),
            "terms_restriction_signal_detected":blocked,"terms_error":te,
            "verdict":"MANUAL_PERMISSION_REQUIRED" if blocked or not allowed or ts!=200 else "REVIEW_REQUIRED",
            "scope":"robots.txt and terms page only; no property listings fetched"}
if __name__=="__main__":
    report={"checked_at":datetime.now(timezone.utc).isoformat(),"sites":[audit(s) for s in SITES]}
    print(json.dumps(report,ensure_ascii=False,indent=2))
