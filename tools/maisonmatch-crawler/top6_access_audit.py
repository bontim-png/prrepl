#!/usr/bin/env python3
"""Check robots rules for candidate search/detail paths and fetch published terms.
No search result pages, listings, APIs or images are requested."""
import json, re, urllib.request
from datetime import datetime, timezone
from urllib.robotparser import RobotFileParser

SITES = [
 {"name":"Leboncoin","home":"https://www.leboncoin.fr","terms":"https://www.leboncoin.fr/dc/cgu","paths":["/","/recherche","/ventes_immobilieres","/recherche?category=9"]},
 {"name":"SeLoger","home":"https://www.seloger.com","terms":"https://www.seloger.com/Conditions_Generales_d_Utilisation.html","paths":["/","/recherche","/annonces/achat","/annonces/achat/maison"]},
 {"name":"Bien'ici","home":"https://www.bienici.com","terms":"https://www.bienici.com/informations-legales","paths":["/","/recherche","/recherche/achat","/recherche/achat/maison"]},
 {"name":"ParuVendu","home":"https://www.paruvendu.fr","terms":"https://www.paruvendu.fr/pa/informations-legales","paths":["/","/immobilier/vente/","/immobilier/vente/maison/"]},
 {"name":"PAP","home":"https://www.pap.fr","terms":"https://www.pap.fr/groupe/cgu","paths":["/","/annonce/vente-immobiliere","/annonces/vente-immobiliere"]},
 {"name":"Logic-Immo","home":"https://www.logic-immo.com","terms":"https://www.logic-immo.com/conditions-generales-d-utilisation.html","paths":["/","/vente-immobilier","/vente-maison"]},
]
UA="MaisonMatch-AccessAudit/1.0 (+https://github.com/bontim-png/prrepl)"
def get(url):
 req=urllib.request.Request(url,headers={"User-Agent":UA})
 try:
  with urllib.request.urlopen(req,timeout=20) as r: return r.status,r.read(1_500_000).decode("utf-8","replace"),None
 except Exception as e: return getattr(e,"code",None),"",str(e)
def audit(site):
 root=site["home"]
 status,robots,error=get(root+"/robots.txt")
 paths=[]
 if status==200:
  rp=RobotFileParser(); rp.parse(robots.splitlines())
  for path in site["paths"]:
   paths.append({"path":path,"allowed":rp.can_fetch(UA,root+path)})
 else:
  paths=[{"path":p,"allowed":None} for p in site["paths"]]
 ts,terms,te=get(site["terms"])
 # These regexes are review flags only, not a legal determination.
 signals=bool(re.search(r"extraction|réutilisation|robot|automatis|scraping|autorisation expresse|fouille|collecter",terms,re.I|re.S))
 denied=[p["path"] for p in paths if p["allowed"] is False]
 verdict="ROBOTS_DENY_CANDIDATE_PATHS" if denied else ("TERMS_REVIEW_REQUIRED" if ts!=200 or signals else "MANUAL_TERMS_REVIEW_REQUIRED")
 return {"site":site["name"],"robots_http":status,"candidate_paths":paths,"robots_error":error,
         "terms_http":ts,"terms_loaded":bool(terms),"terms_review_signal":signals,"terms_error":te,
         "denied_paths":denied,"verdict":verdict,
         "scope":"robots.txt candidate-path checks and terms page only; no property listings fetched"}
if __name__=="__main__":
 print(json.dumps({"checked_at":datetime.now(timezone.utc).isoformat(),"sites":[audit(s) for s in SITES]},ensure_ascii=False,indent=2))
