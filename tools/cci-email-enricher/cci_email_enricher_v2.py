#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Zero-budget CCI prospect enrichment: public search HTML + official-site crawl.

No paid search APIs, no Wiza, no LinkedIn scraping. Search engines may throttle
automated requests; the script backs off and records failures rather than hiding them.
"""
import argparse, csv, glob, json, re, sqlite3, time
from datetime import datetime, timezone
from urllib.parse import urlparse, urljoin, quote_plus, parse_qs, urlsplit
import requests
import pandas as pd
from bs4 import BeautifulSoup
from urllib.robotparser import RobotFileParser

EMAIL_RE = re.compile(r"(?i)\b[A-Z0-9.!#$%&'*+/=?^`{|}~-]+@[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?(?:\.[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?)+\b")
SKIP_HOSTS = ("pappers.fr","societe.com","verif.com","pagesjaunes.fr","fnaim.fr","facebook.com","linkedin.com","instagram.com","youtube.com","bienici.com","seloger.com","meilleursagents.com","leboncoin.fr","indeed.com")
PAGE_WORDS = ("contact","equipe","équipe","team","agence","direction","dirigeant","mentions-legales","mentions légales","a-propos","about","notre-equipe")
UA = "Mozilla/5.0 (compatible; PRREPLProspectResearch/1.0; public business contact research)"
S = requests.Session()
S.headers.update({"User-Agent": UA, "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.5"})
ROBOTS = {}

def norm(v):
    return re.sub(r"\s+", " ", str(v or "")).strip()

def clean_url(v):
    v = norm(v)
    if not v: return ""
    if not v.startswith(("http://","https://")): v = "https://" + v
    p = urlparse(v)
    return v if p.netloc and "." in p.netloc else ""

def same_domain(a,b):
    x=urlparse(a).netloc.lower().removeprefix("www.")
    y=urlparse(b).netloc.lower().removeprefix("www.")
    return bool(x and y and (x==y or x.endswith("."+y) or y.endswith("."+x)))

def valid_candidate(url):
    host=urlparse(url).netloc.lower()
    return url.startswith(("http://","https://")) and not any(x in host for x in SKIP_HOSTS)

def unwrap_result(href):
    if href.startswith("//"): href="https:"+href
    p=urlsplit(href)
    if "duckduckgo.com" in p.netloc and p.path.startswith("/l/"):
        return parse_qs(p.query).get("uddg", [""])[0]
    return href

SEARCH_PROVIDERS = {
    "bing": lambda q: "https://www.bing.com/search?q=" + quote_plus(q) + "&setlang=fr-FR",
    "yahoo": lambda q: "https://search.yahoo.com/search?p=" + quote_plus(q),
    "qwant": lambda q: "https://www.qwant.com/?q=" + quote_plus(q) + "&t=web",
    "brave": lambda q: "https://search.brave.com/search?q=" + quote_plus(q) + "&source=web",
}
SEARCH_HOSTS = ("bing.com", "yahoo.com", "qwant.com", "brave.com")
COMMON_NAME = {"agence", "agences", "immobilier", "immobiliere", "immobilières", "immobiliers",
               "sarl", "sas", "sasu", "eurl", "societe", "company", "groupe", "france"}

def search_html(query, engine, timeout=20):
    r=S.get(SEARCH_PROVIDERS[engine](query),timeout=timeout)
    if r.status_code in (403,429,503):
        raise RuntimeError(f"{engine}_blocked_{r.status_code}")
    r.raise_for_status()
    soup=BeautifulSoup(r.text,"html.parser")
    links=[]; seen=set()
    # Search-result-specific selectors first; generic anchors are a fallback for
    # providers whose markup changes. Never follow links back to a search engine.
    selectors = {
        "bing": ["li.b_algo h2 a", "h2 a"],
        "yahoo": ["h3 a", "div.algo a"],
        "qwant": ["a[href]"],
        "brave": ["a[href]"],
    }[engine]
    for sel in selectors:
        for a in soup.select(sel):
            href=unwrap_result(a.get("href",""))
            title=norm(a.get_text(" ",strip=True))
            host=urlparse(href).netloc.lower().removeprefix("www.")
            if not title or not valid_candidate(href) or any(host==x or host.endswith("."+x) for x in SEARCH_HOSTS):
                continue
            if host not in seen:
                seen.add(host); links.append({"url":href,"title":title})
        if links and engine in ("bing","yahoo"):
            break
    return links

def lookup_registry(siren):
    """Verify a company against the free French government enterprise-search API."""
    if not re.fullmatch(r"\d{9}", norm(siren)):
        return {}
    url="https://recherche-entreprises.api.gouv.fr/search"
    for attempt in range(4):
        try:
            r=S.get(url,params={"q":siren,"per_page":5},timeout=20)
            if r.status_code==429:
                wait=int(r.headers.get("Retry-After","2") or 2)
                time.sleep(min(max(wait,2),30)); continue
            if r.status_code in (403,503):
                return {"status":f"api_blocked_{r.status_code}"}
            r.raise_for_status()
            payload=r.json()
            exact=next((x for x in payload.get("results",[]) if str(x.get("siren",""))==siren),None)
            if not exact: return {"status":"not_found"}
            siege=exact.get("siege") or {}
            return {
                "status": exact.get("etat_administratif",""),
                "name": exact.get("nom_complet") or exact.get("nom_raison_sociale") or "",
                "address": " ".join(str(siege.get(k,"")) for k in ("numero_voie","type_voie","libelle_voie","code_postal","libelle_commune")).strip(),
                "naf": exact.get("activite_principale") or "",
                "siren": siren,
                "source": "API Recherche d'entreprises (data.gouv.fr)"
            }
        except (requests.RequestException, ValueError):
            if attempt==3: return {"status":"api_error"}
            time.sleep(2**attempt)
    return {"status":"api_error"}

def find_website(company, city, postcode, siren, registry, delay):
    legal_name=norm(registry.get("name")) if registry else ""
    search_name=company or legal_name
    queries=[
        f'"{company}" "{postcode}" "{city}" agence immobilière',
        f'"{company}" "{siren}" immobilier',
        f'"{legal_name}" "{postcode}" "{city}" agence immobilière' if legal_name else f'"{company}" "{city}" site officiel agence'
    ]
    candidates={}; errors=[]
    # Continue across providers when a provider is blocked or returns only weak matches.
    for engine in ("bing","yahoo","qwant","brave"):
        for q in queries:
            try:
                for item in search_html(q,engine):
                    u=clean_url(item["url"]); host=urlparse(u).netloc.lower().removeprefix("www.")
                    text=(item["title"]+" "+u).lower()
                    tokens=[t for t in re.findall(r"[a-z0-9]{3,}",search_name.lower())
                            if t not in COMMON_NAME and len(t)>2]
                    hits=sum(1 for t in set(tokens) if t in text)
                    score=hits*3
                    if postcode and postcode in text: score+=3
                    if city and city.lower() in text: score+=2
                    if siren and siren in text: score+=4
                    if any(w in text for w in ("agence","immobilier","immobili")): score+=1
                    # A candidate must contain a meaningful company-name token.
                    if hits and score>=5:
                        old=candidates.get(host)
                        item_score={"website":u,"source":f"{engine} search: {q}","title":item["title"],"score":score}
                        if not old or score>old["score"]: candidates[host]=item_score
                time.sleep(delay)
            except Exception as e:
                errors.append(f"{engine}:{type(e).__name__}:{e}")
                break
        if candidates and max(x["score"] for x in candidates.values())>=8:
            break
    if not candidates:
        return {"website":"","source":";".join(errors) or "no_search_match","title":"","score":0}
    best=sorted(candidates.values(),key=lambda x:x["score"],reverse=True)[0]
    return best

def robots_allowed(base,target):
    origin=urlparse(base).scheme+"://"+urlparse(base).netloc
    if origin not in ROBOTS:
        try:
            r=S.get(origin+"/robots.txt",timeout=10)
            if r.status_code in (404,410): ROBOTS[origin]=None
            elif r.status_code in (401,403): ROBOTS[origin]="DENY"
            elif r.ok:
                rp=RobotFileParser(); rp.parse(r.text.splitlines()); ROBOTS[origin]=rp
            else: ROBOTS[origin]="HOME"
        except requests.RequestException: ROBOTS[origin]="HOME"
    rule=ROBOTS[origin]
    if rule is None: return True
    if rule=="DENY": return False
    if rule=="HOME": return target.rstrip("/") == base.rstrip("/")
    return rule.can_fetch(UA,target)

def crawl_site(site,max_pages,delay):
    site=clean_url(site)
    if not site: return {"status":"no_website","emails":[],"pages":[],"person_emails":{}}
    try:
        r=S.get(site,timeout=20,allow_redirects=True)
        if r.status_code in (403,429,503): return {"status":f"blocked_{r.status_code}","emails":[],"pages":[],"person_emails":{}}
        r.raise_for_status()
        if "html" not in r.headers.get("Content-Type","").lower(): return {"status":"not_html","emails":[],"pages":[],"person_emails":{}}
    except requests.RequestException as e:
        return {"status":"fetch_error_"+type(e).__name__,"emails":[],"pages":[],"person_emails":{}}
    final=r.url; queue=[final]; seen=set(); found={}; pages=[]; person_emails={}
    while queue and len(seen)<max_pages:
        u=queue.pop(0)
        if u in seen or not same_domain(final,u) or not robots_allowed(final,u): continue
        seen.add(u)
        try:
            p=S.get(u,timeout=20,allow_redirects=True)
            if not p.ok or "html" not in p.headers.get("Content-Type","").lower(): continue
        except requests.RequestException: continue
        soup=BeautifulSoup(p.text,"html.parser")
        text=soup.get_text(" ",strip=True)
        pages.append(p.url)
        emails=set(EMAIL_RE.findall(text))
        for a in soup.select('a[href^="mailto:"]'):
            emails.update(EMAIL_RE.findall(a.get("href","").split(":",1)[-1].split("?",1)[0]))
        for tag in soup.find_all("script",attrs={"type":"application/ld+json"}):
            emails.update(EMAIL_RE.findall(tag.get_text(" ",strip=True)))
        for e in emails: found.setdefault(e.lower(),p.url)
        # Match a published email to a person's name only when both occur in the same
        # short text block; never manufacture a person's email address.
        for block in soup.find_all(["p","li","article","div","section"]):
            bt=norm(block.get_text(" ",strip=True))
            if len(bt)>1200: continue
            be=set(EMAIL_RE.findall(bt))
            if be:
                for e in be: person_emails.setdefault(e.lower(),bt[:500])
        for a in soup.find_all("a",href=True):
            target=urljoin(p.url,a["href"].strip()).split("#",1)[0]
            label=(a.get_text(" ",strip=True)+" "+a["href"]).lower()
            if same_domain(final,target) and any(w in label for w in PAGE_WORDS) and target not in seen and target not in queue:
                queue.append(target)
        time.sleep(delay)
    return {"status":"ok" if pages else "no_public_pages",
            "emails":[{"email":e,"source":u} for e,u in found.items()],
            "pages":pages,"person_emails":person_emails}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--input",required=True)
    ap.add_argument("--output",required=True)
    ap.add_argument("--max-companies",type=int,default=100)
    ap.add_argument("--max-pages",type=int,default=8)
    ap.add_argument("--delay",type=float,default=2.0)
    ap.add_argument("--cache",default="cci_enrichment_v2.sqlite")
    a=ap.parse_args()
    files=sorted(glob.glob(a.input))
    if not files: raise FileNotFoundError("Geen CSV-invoer gevonden: "+a.input)
    frames=[pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files]
    df=pd.concat(frames,ignore_index=True).fillna("")
    required=["SIREN","Bedrijfsnaam","Gemeente","Postcode","Persoon"]
    missing=[c for c in required if c not in df.columns]
    if missing: raise RuntimeError("Verplichte kolommen ontbreken: "+", ".join(missing))
    # Do not silently drop pre-existing source columns; add a clearly labelled result set.
    fields=["V2 - website kandidaat","V2 - website bron","V2 - website score","V2 - crawl status",
            "V2 - gepubliceerde zakelijke e-mails","V2 - e-mail bronpagina's",
            "V2 - gepubliceerde persoonsmail","V2 - persoonsmail context","V2 - onderzoek datum",
            "V3 - Sirene status","V3 - officiële bedrijfsnaam","V3 - officieel adres","V3 - NAF",
            "V3 - e-mails domein website","V3 - externe e-mails (controle)"]
    for col in fields: df[col]=""
    df["V2 - onderzoek datum"]=datetime.now(timezone.utc).isoformat()
    db=sqlite3.connect(a.cache)
    db.execute("CREATE TABLE IF NOT EXISTS company_cache_v3(siren TEXT PRIMARY KEY,payload TEXT NOT NULL)")
    groups=df.groupby("SIREN",sort=False).groups
    # A deterministic shuffled sample avoids testing only the first town/department
    # because the source export is geographically sorted.
    import random
    companies=list(groups.items())
    random.Random(20261204).shuffle(companies)
    companies=companies[:a.max_companies]
    for n,(siren,indices) in enumerate(companies,1):
        first=df.loc[indices[0]]
        company=norm(first["Bedrijfsnaam"]); city=norm(first["Gemeente"]); pc=norm(first["Postcode"])
        cached=db.execute("SELECT payload FROM company_cache_v3 WHERE siren=?",(siren,)).fetchone()
        if cached: result=json.loads(cached[0])
        else:
            website=clean_url(first.get("Website",""))
            candidate={"website":website,"source":"Input Website" if website else "","title":"","score":100 if website else 0}
            registry=lookup_registry(siren)
            if not website: candidate=find_website(company,city,pc,siren,registry,a.delay)
            crawl=crawl_site(candidate["website"],a.max_pages,a.delay)
            result={"candidate":candidate,"crawl":crawl,"registry":registry}
            db.execute("INSERT OR REPLACE INTO company_cache_v3 VALUES(?,?)",(siren,json.dumps(result,ensure_ascii=False))); db.commit()
        c=result["candidate"]; cr=result["crawl"]; reg=result.get("registry",{}); ix=list(indices)
        df.loc[ix,"V3 - Sirene status"]=reg.get("status","")
        df.loc[ix,"V3 - officiële bedrijfsnaam"]=reg.get("name","")
        df.loc[ix,"V3 - officieel adres"]=reg.get("address","")
        df.loc[ix,"V3 - NAF"]=reg.get("naf","")
        df.loc[ix,"V2 - website kandidaat"]=c["website"]
        df.loc[ix,"V2 - website bron"]=c["source"]
        df.loc[ix,"V2 - website score"]=str(c["score"])
        df.loc[ix,"V2 - crawl status"]=cr["status"]
        site_host=urlparse(c.get("website","")).netloc.lower().removeprefix("www.")
        domain_matches=[]; external=[]
        for item in cr["emails"]:
            email=item["email"].lower()
            mail_host=email.rsplit("@",1)[-1]
            if site_host and (mail_host==site_host or site_host.endswith("."+mail_host) or mail_host.endswith("."+site_host)):
                domain_matches.append(email)
            else:
                external.append(email)
        df.loc[ix,"V2 - gepubliceerde zakelijke e-mails"]=" | ".join(domain_matches)
        df.loc[ix,"V3 - e-mails domein website"]=" | ".join(domain_matches)
        df.loc[ix,"V3 - externe e-mails (controle)"]=" | ".join(external)
        df.loc[ix,"V2 - e-mail bronpagina's"]=" | ".join(sorted(set(x["source"] for x in cr["emails"])))
        # Published email-to-person match is conservative: name must occur in the
        # same page text block as the email. Unmatched emails remain company-level.
        for i in ix:
            person=norm(df.at[i,"Persoon"]).lower()
            matches=[(email,ctx) for email,ctx in cr.get("person_emails",{}).items()
                     if person and person in ctx.lower()]
            if matches:
                df.at[i,"V2 - gepubliceerde persoonsmail"]=" | ".join(x[0] for x in matches)
                df.at[i,"V2 - persoonsmail context"]=" | ".join(x[1] for x in matches)[:1500]
        print(f"COMPANY {n}/{len(companies)} {siren} {company}: website={'yes' if c['website'] else 'no'}, verified_domain_emails={len(domain_matches)}, external_review={len(external)}, crawl={cr['status']}, sirene={reg.get('status','n/a')}")
        if n%10==0: df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    db.close()
    df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    print(f"DONE rows={len(df)} companies_processed={len(companies)} websites={df.loc[df['V2 - website kandidaat']!='','SIREN'].nunique()}")

if __name__=="__main__": main()
