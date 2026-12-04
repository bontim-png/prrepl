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

def search_html(query, engine, timeout=20):
    if engine == "google":
        url="https://www.google.com/search?q="+quote_plus(query)+"&num=10&hl=fr&gl=fr"
    else:
        url="https://html.duckduckgo.com/html/?q="+quote_plus(query)
    r=S.get(url,timeout=timeout)
    if r.status_code in (403,429,503):
        raise RuntimeError(f"{engine}_blocked_{r.status_code}")
    r.raise_for_status()
    soup=BeautifulSoup(r.text,"html.parser")
    links=[]
    selectors = ["a"] if engine=="google" else ["a.result__a"]
    for sel in selectors:
        for a in soup.select(sel):
            href=unwrap_result(a.get("href",""))
            title=norm(a.get_text(" ",strip=True))
            if valid_candidate(href) and title:
                links.append({"url":href,"title":title})
    # Google result links sometimes appear nested in /url?q=...
    if engine=="google":
        for a in soup.select('a[href^="/url?q="]'):
            href=parse_qs(urlsplit(a["href"]).query).get("q",[""])[0]
            title=norm(a.get_text(" ",strip=True))
            if valid_candidate(href) and title:
                links.append({"url":href,"title":title})
    out=[]; seen=set()
    for x in links:
        host=urlparse(x["url"]).netloc.lower().removeprefix("www.")
        if host not in seen:
            seen.add(host); out.append(x)
    return out

def find_website(company, city, postcode, delay):
    queries=[f'"{company}" "{city}" agence immobilière', f'"{company}" "{postcode}" immobilier']
    candidates=[]
    errors=[]
    # Google first as requested; DuckDuckGo HTML is a fallback if Google blocks.
    for engine in ("google","duckduckgo"):
        for q in queries:
            try:
                for item in search_html(q,engine):
                    u=clean_url(item["url"])
                    text=(item["title"]+" "+u).lower()
                    score=0
                    for token in re.findall(r"[a-z0-9]{4,}",company.lower()):
                        if token in text: score+=2
                    if city and city.lower() in text: score+=2
                    if postcode and postcode in text: score+=2
                    candidates.append((score,u,item["title"],engine,q))
                time.sleep(delay)
            except Exception as e:
                errors.append(f"{engine}:{type(e).__name__}:{e}")
                break
        if candidates: break
    candidates.sort(key=lambda x:x[0],reverse=True)
    if not candidates or candidates[0][0]<2:
        return {"website":"","source":";".join(errors) or "no_search_match","title":"","score":0}
    best=candidates[0]
    return {"website":best[1],"source":f"{best[3]} HTML search: {best[4]}","title":best[2],"score":best[0]}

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
    ap.add_argument("--delay",type=float,default=3.0)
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
            "V2 - gepubliceerde persoonsmail","V2 - persoonsmail context","V2 - onderzoek datum"]
    for col in fields: df[col]=""
    df["V2 - onderzoek datum"]=datetime.now(timezone.utc).isoformat()
    db=sqlite3.connect(a.cache)
    db.execute("CREATE TABLE IF NOT EXISTS company_cache(siren TEXT PRIMARY KEY,payload TEXT NOT NULL)")
    groups=df.groupby("SIREN",sort=False).groups
    companies=list(groups.items())[:a.max_companies]
    for n,(siren,indices) in enumerate(companies,1):
        first=df.loc[indices[0]]
        company=norm(first["Bedrijfsnaam"]); city=norm(first["Gemeente"]); pc=norm(first["Postcode"])
        cached=db.execute("SELECT payload FROM company_cache WHERE siren=?",(siren,)).fetchone()
        if cached: result=json.loads(cached[0])
        else:
            website=clean_url(first.get("Website",""))
            candidate={"website":website,"source":"Input Website" if website else "","title":"","score":100 if website else 0}
            if not website: candidate=find_website(company,city,pc,a.delay)
            crawl=crawl_site(candidate["website"],a.max_pages,a.delay)
            result={"candidate":candidate,"crawl":crawl}
            db.execute("INSERT OR REPLACE INTO company_cache VALUES(?,?)",(siren,json.dumps(result,ensure_ascii=False))); db.commit()
        c=result["candidate"]; cr=result["crawl"]; ix=list(indices)
        df.loc[ix,"V2 - website kandidaat"]=c["website"]
        df.loc[ix,"V2 - website bron"]=c["source"]
        df.loc[ix,"V2 - website score"]=str(c["score"])
        df.loc[ix,"V2 - crawl status"]=cr["status"]
        df.loc[ix,"V2 - gepubliceerde zakelijke e-mails"]=" | ".join(x["email"] for x in cr["emails"])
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
        print(f"COMPANY {n}/{len(companies)} {siren} {company}: website={'yes' if c['website'] else 'no'}, emails={len(cr['emails'])}, crawl={cr['status']}")
        if n%10==0: df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    db.close()
    df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    print(f"DONE rows={len(df)} companies_processed={len(companies)} websites={df.loc[df['V2 - website kandidaat']!='','SIREN'].nunique()}")

if __name__=="__main__": main()
