#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI France prospect enrichment v2.

One company lookup per SIREN, then merge company-level website/email data back to
all source person rows. Optional Wiza person reveal is opt-in because it consumes
paid API credits. Does not scrape LinkedIn pages.
"""
import argparse, csv, json, os, re, sqlite3, sys, time
from datetime import datetime, timezone
from urllib.parse import urlparse, urljoin
import requests
import pandas as pd
from bs4 import BeautifulSoup
from urllib.robotparser import RobotFileParser

EMAIL_RE = re.compile(r"(?i)\\b[A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?(?:\\.[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?)+\\b")
SKIP_HOSTS = ("pappers.fr","societe.com","verif.com","pagesjaunes.fr","fnaim.fr","facebook.com","linkedin.com","instagram.com","youtube.com","bienici.com","seloger.com","meilleursagents.com")
PAGE_WORDS = ("contact","equipe","équipe","team","agence","direction","dirigeant","mentions-legales","mentions légales","a-propos","about")
GENERIC = {"contact","accueil","agence","info","bonjour","direction","commercial","transaction","location","gestion","secretariat","office"}
UA = "PRREPL-CCI-ProspectResearch/2.0 (public business contact pages)"
S = requests.Session()
S.headers.update({"User-Agent": UA})
ROBOTS = {}

def norm(v):
    return re.sub(r"\\s+", " ", str(v or "")).strip()

def clean_url(v):
    v = norm(v)
    if not v: return ""
    if not v.startswith(("http://","https://")): v = "https://" + v
    return v if "." in urlparse(v).netloc else ""

def same_domain(a,b):
    x=urlparse(a).netloc.lower().removeprefix("www.")
    y=urlparse(b).netloc.lower().removeprefix("www.")
    return bool(x and y and (x==y or x.endswith("."+y) or y.endswith("."+x)))

def valid_official_candidate(url):
    host=urlparse(url).netloc.lower()
    return url.startswith(("http://","https://")) and not any(x in host for x in SKIP_HOSTS)

def serper_search(company, city, postcode, key):
    if not key: raise RuntimeError("SERPER_API_KEY ontbreekt; websitezoekfunctie wordt niet gestart.")
    queries = [
        f'"{company}" "{city}" agence immobilière site officiel',
        f'"{company}" "{postcode}" immobilier',
    ]
    candidates=[]
    for q in queries:
        r=S.post("https://google.serper.dev/search",
                 headers={"X-API-KEY":key,"Content-Type":"application/json"},
                 json={"q":q,"gl":"fr","hl":"fr","num":10},timeout=30)
        r.raise_for_status()
        for item in r.json().get("organic",[]):
            u=clean_url(item.get("link",""))
            if not u or not valid_official_candidate(u): continue
            title=norm(item.get("title","")).lower()
            snippet=norm(item.get("snippet","")).lower()
            text=(title+" "+snippet)
            score=0
            c=company.lower()
            for token in re.findall(r"[a-z0-9]{4,}",c):
                if token in text: score+=2
                if token in urlparse(u).netloc.lower(): score+=3
            if city and city.lower() in text: score+=2
            if postcode and postcode in text: score+=2
            candidates.append((score,u,item.get("title",""),q))
        time.sleep(0.35)
    # Keep highest-scoring candidate; do not silently select directories.
    candidates.sort(key=lambda x:x[0],reverse=True)
    if not candidates or candidates[0][0] < 2: return {"website":"","source":"","title":"","score":0}
    best=candidates[0]
    return {"website":best[1],"source":"Serper: "+best[3],"title":best[2],"score":best[0]}

def robots_allowed(base, target):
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

def crawl_site(site, max_pages, delay):
    site=clean_url(site)
    if not site: return {"status":"no_website","emails":[],"pages":[]}
    try:
        r=S.get(site,timeout=20,allow_redirects=True)
        if r.status_code in (403,429,503): return {"status":f"blocked_{r.status_code}","emails":[],"pages":[]}
        r.raise_for_status()
        if "html" not in r.headers.get("Content-Type","").lower(): return {"status":"not_html","emails":[],"pages":[]}
    except requests.RequestException as e:
        return {"status":"fetch_error_"+type(e).__name__,"emails":[],"pages":[]}
    final=r.url
    queue=[final]
    seen=set()
    found={}
    pages=[]
    while queue and len(seen)<max_pages:
        u=queue.pop(0)
        if u in seen or not same_domain(final,u) or not robots_allowed(final,u): continue
        seen.add(u)
        try:
            p=S.get(u,timeout=20,allow_redirects=True)
            if not p.ok or "html" not in p.headers.get("Content-Type","").lower(): continue
        except requests.RequestException: continue
        soup=BeautifulSoup(p.text,"html.parser")
        pages.append(p.url)
        emails=set(EMAIL_RE.findall(soup.get_text(" ",strip=True)))
        for a in soup.select('a[href^="mailto:"]'):
            emails.update(EMAIL_RE.findall(a.get("href","").split(":",1)[-1].split("?",1)[0]))
        for tag in soup.find_all("script",attrs={"type":"application/ld+json"}):
            emails.update(EMAIL_RE.findall(tag.get_text(" ",strip=True)))
        for e in emails:
            found.setdefault(e.lower(),p.url)
        for a in soup.find_all("a",href=True):
            target=urljoin(p.url,a["href"].strip()).split("#",1)[0]
            label=(a.get_text(" ",strip=True)+" "+a["href"]).lower()
            if same_domain(final,target) and any(w in label for w in PAGE_WORDS) and target not in seen and target not in queue:
                queue.append(target)
        time.sleep(delay)
    return {"status":"ok" if pages else "no_public_pages",
            "emails":[{"email":e,"source":u} for e,u in found.items()],"pages":pages}

def wiza_reveal(name, company, domain, token, timeout=150):
    """Paid Wiza API reveal. Only professional emails requested; never personal."""
    payload={"individual_reveal":{"full_name":name,"company":company},
             "enrichment_level":"partial",
             "email_options":{"accept_work":True,"accept_personal":False}}
    if domain: payload["individual_reveal"]["domain"]=domain
    headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"}
    r=S.post("https://wiza.co/api/individual_reveals",headers=headers,json=payload,timeout=30)
    r.raise_for_status()
    data=r.json().get("data",{})
    rid=data.get("id")
    if not rid: return {"status":"no_reveal_id","email":"","email_status":""}
    deadline=time.time()+timeout
    while time.time()<deadline:
        time.sleep(5)
        g=S.get(f"https://wiza.co/api/individual_reveals/{rid}",headers=headers,timeout=30)
        g.raise_for_status()
        d=g.json().get("data",{})
        if d.get("is_complete") or d.get("status") in ("completed","complete","success","failed"):
            emails=d.get("emails") or []
            valid=[x for x in emails if x.get("email") and x.get("email_type")=="work" and x.get("email_status")=="valid"]
            return {"status":d.get("status","complete"),
                    "email":valid[0]["email"] if valid else (d.get("email","") if d.get("email_status")=="valid" and d.get("email_type")=="work" else ""),
                    "email_status":d.get("email_status",""),
                    "linkedin":d.get("linkedin_profile_url",""),
                    "title":d.get("title","")}
    return {"status":"timeout","email":"","email_status":""}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--input",required=True,help="Glob of semicolon CSV files")
    ap.add_argument("--output",required=True)
    ap.add_argument("--max-companies",type=int,default=100)
    ap.add_argument("--max-pages",type=int,default=8)
    ap.add_argument("--delay",type=float,default=1.2)
    ap.add_argument("--use-wiza",action="store_true",help="Paid Wiza API lookups; requires WIZA_API_KEY")
    ap.add_argument("--max-wiza-reveals",type=int,default=100)
    ap.add_argument("--cache",default="cci_enrichment_v2.sqlite")
    a=ap.parse_args()
    import glob
    files=sorted(glob.glob(a.input))
    if not files: raise FileNotFoundError("Geen CSV-invoer gevonden: "+a.input)
    frames=[]
    for f in files:
        frames.append(pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False))
    df=pd.concat(frames,ignore_index=True).fillna("")
    required=["SIREN","Bedrijfsnaam","Gemeente","Postcode","Persoon"]
    missing=[c for c in required if c not in df.columns]
    if missing: raise RuntimeError("Verplichte kolommen ontbreken: "+", ".join(missing))
    serper=os.getenv("SERPER_API_KEY","").strip()
    wiza=os.getenv("WIZA_API_KEY","").strip()
    if not serper: raise RuntimeError("STOP: SERPER_API_KEY ontbreekt. Geen lege websitezoekresultaten meer produceren.")
    if a.use_wiza and not wiza: raise RuntimeError("STOP: --use-wiza gekozen maar WIZA_API_KEY ontbreekt.")
    if a.use_wiza and a.max_wiza_reveals>100: raise RuntimeError("Pilotlimiet: maximaal 100 betaalde Wiza-reveals per run.")
    df["V2 - website kandidaat"]=""
    df["V2 - website bron"]=""
    df["V2 - website score"]=""
    df["V2 - crawl status"]=""
    df["V2 - gepubliceerde kantoor e-mails"]=""
    df["V2 - e-mail bronpagina's"]=""
    df["V2 - Wiza persoonlijk werk e-mail"]=""
    df["V2 - Wiza status"]=""
    df["V2 - LinkedIn profiel"]=""
    df["V2 - functietitel Wiza"]=""
    df["V2 - onderzoek datum"]=datetime.now(timezone.utc).isoformat()
    db=sqlite3.connect(a.cache)
    db.execute("CREATE TABLE IF NOT EXISTS company_cache(siren TEXT PRIMARY KEY, payload TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS person_cache(cache_key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
    groups=df.groupby("SIREN",sort=False).groups
    companies=list(groups.items())[:a.max_companies]
    reveals=0
    for n,(siren,indices) in enumerate(companies,1):
        first=df.loc[indices[0]]
        company=norm(first["Bedrijfsnaam"]); city=norm(first["Gemeente"]); pc=norm(first["Postcode"])
        cached=db.execute("SELECT payload FROM company_cache WHERE siren=?",(siren,)).fetchone()
        if cached:
            result=json.loads(cached[0])
        else:
            website=clean_url(first.get("Website",""))
            candidate={"website":website,"source":"Input Website" if website else "","title":"","score":100 if website else 0}
            if not website: candidate=serper_search(company,city,pc,serper)
            crawl=crawl_site(candidate["website"],a.max_pages,a.delay)
            result={"candidate":candidate,"crawl":crawl}
            db.execute("INSERT OR REPLACE INTO company_cache VALUES(?,?)",(siren,json.dumps(result,ensure_ascii=False)))
            db.commit()
        c=result["candidate"]; cr=result["crawl"]
        ix=list(indices)
        df.loc[ix,"V2 - website kandidaat"]=c["website"]
        df.loc[ix,"V2 - website bron"]=c["source"]
        df.loc[ix,"V2 - website score"]=str(c["score"])
        df.loc[ix,"V2 - crawl status"]=cr["status"]
        df.loc[ix,"V2 - gepubliceerde kantoor e-mails"]=" | ".join(x["email"] for x in cr["emails"])
        df.loc[ix,"V2 - e-mail bronpagina's"]=" | ".join(sorted(set(x["source"] for x in cr["emails"])))
        print(f"COMPANY {n}/{len(companies)} {siren} {company}: website={'yes' if c['website'] else 'no'}, emails={len(cr['emails'])}, crawl={cr['status']}")
        if a.use_wiza and reveals<a.max_wiza_reveals:
            seen_names=set()
            for i in ix:
                name=norm(df.at[i,"Persoon"])
                key=(siren+"|"+name.lower())
                if not name or name.lower() in seen_names or reveals>=a.max_wiza_reveals: continue
                seen_names.add(name.lower())
                old=db.execute("SELECT payload FROM person_cache WHERE cache_key=?",(key,)).fetchone()
                if old: wr=json.loads(old[0])
                else:
                    try:
                        wr=wiza_reveal(name,company,urlparse(c["website"]).netloc if c["website"] else "",wiza)
                    except Exception as e:
                        wr={"status":"error_"+type(e).__name__,"email":"","email_status":""}
                    db.execute("INSERT OR REPLACE INTO person_cache VALUES(?,?)",(key,json.dumps(wr,ensure_ascii=False)))
                    db.commit()
                reveals+=1
                matching=[j for j in ix if norm(df.at[j,"Persoon"]).lower()==name.lower()]
                df.loc[matching,"V2 - Wiza persoonlijk werk e-mail"]=wr.get("email","")
                df.loc[matching,"V2 - Wiza status"]=wr.get("status","")
                df.loc[matching,"V2 - LinkedIn profiel"]=wr.get("linkedin","")
                df.loc[matching,"V2 - functietitel Wiza"]=wr.get("title","")
                print(f"  WIZA {reveals}/{a.max_wiza_reveals} {name}: {wr.get('status')}")
        if n%10==0:
            df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    db.close()
    df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    print(f"DONE rows={len(df)} companies_processed={len(companies)} wiza_reveals={reveals} websites={df.loc[df['V2 - website kandidaat']!='','SIREN'].nunique()}")

if __name__=="__main__":
    main()
