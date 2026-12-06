#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V8: multi-provider website discovery, evidence capture and first-party email extraction."""
import argparse, csv, glob, os, re, time, unicodedata, xml.etree.ElementTree as ET
from datetime import datetime, timezone
from urllib.parse import urlparse, urljoin, quote, parse_qs
import pandas as pd
import requests
from bs4 import BeautifulSoup

S=requests.Session()
S.headers.update({"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36","Accept-Language":"fr-FR,fr;q=0.9,en;q=0.5"})
EMAIL_RE=re.compile(r"(?i)(?<![\w.+-])[\w.+-]{1,64}@[\w.-]+\.[a-z]{2,24}")
BLOCK={"facebook.com","instagram.com","linkedin.com","pagesjaunes.fr","societe.com","pappers.fr","fnaim.fr","seloger.com","bienici.com","leboncoin.fr","youtube.com","google.com","bing.com","duckduckgo.com","brave.com","yahoo.com","annuaire-entreprises.data.gouv.fr","mappy.com"}
GENERIC={"contact","accueil","agence","bonjour","info","administratif","administration","secretariat","location","transaction","vente","commercial","commerciale","direction","gestion","compta","support","webmaster","hello","office","team","equipe","reservation","booking","service","services","facturation","billing","privacy","rgpd"}
ESTATE=("agence immobili","agent immobilier","transaction immobili","vente immobili","achat immobilier","location immobili","estimation immobili","biens immobiliers","annonces immobili","carte professionnelle","carte t","immobilier")
FREE={"gmail.com","googlemail.com","outlook.com","hotmail.com","live.com","yahoo.fr","yahoo.com","wanadoo.fr","orange.fr","free.fr","sfr.fr","laposte.net","icloud.com","aol.com"}
def norm(v):
    x=unicodedata.normalize("NFKD",str(v or "")); x="".join(c for c in x if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+"," ",x).strip()
def urlclean(v):
    v=str(v or "").strip()
    if not v:return ""
    if v.startswith("//"):v="https:"+v
    if not v.startswith(("http://","https://")):v="https://"+v
    p=urlparse(v)
    return v if p.hostname and "." in p.hostname else ""
def host(u):return (urlparse(u).hostname or "").lower().removeprefix("www.")
def blocked(u):
    h=host(u);return any(h==d or h.endswith("."+d) for d in BLOCK)
def page(u):
    try:
        r=S.get(u,timeout=14,allow_redirects=True);r.raise_for_status()
        if "html" not in r.headers.get("Content-Type","").lower() or len(r.content)>3500000:return "",None
        so=BeautifulSoup(r.content[:2500000],"html.parser")
        for z in so(["script","style","noscript","svg"]):z.decompose()
        return r.url,so
    except Exception:return "",None
def search_results(q):
    found=[]
    def add(u,title="",snippet="",engine=""):
        u=urlclean(u)
        if u and not blocked(u):
            found.append({"url":u,"title":title,"snippet":snippet,"engine":engine})
    # Google: parse all external result links, not only one fragile DOM layout.
    try:
        r=S.get("https://www.google.com/search",params={"q":q,"num":10,"hl":"fr"},timeout=10);r.raise_for_status()
        so=BeautifulSoup(r.text,"html.parser")
        for a in so.select("a[href]"):
            href=a.get("href","")
            if href.startswith("/url?"):href=parse_qs(urlparse(href).query).get("q",[""])[0]
            if href.startswith("http") and not (urlparse(href).hostname or "").endswith("google.com"):
                box=a.find_parent(["div","li"])
                add(href,a.get_text(" ",strip=True),box.get_text(" ",strip=True)[:500] if box else "", "google")
    except Exception as e: print("SEARCH google "+type(e).__name__,flush=True)
    # DuckDuckGo HTML: selector-independent external link extraction.
    try:
        r=S.get("https://html.duckduckgo.com/html/",params={"q":q},timeout=10);r.raise_for_status()
        so=BeautifulSoup(r.text,"html.parser")
        for a in so.select("a[href]"):
            href=a.get("href","")
            if "duckduckgo.com" in (urlparse(href).hostname or ""):
                href=parse_qs(urlparse(href).query).get("uddg",[href])[0]
            if href.startswith("http") and "duckduckgo.com" not in (urlparse(href).hostname or ""):
                box=a.find_parent(["div","tr"])
                add(href,a.get_text(" ",strip=True),box.get_text(" ",strip=True)[:500] if box else "", "ddg")
    except Exception as e: print("SEARCH ddg "+type(e).__name__,flush=True)

    # Qwant independent search index.
    try:
        r=S.get("https://www.qwant.com/",params={"q":q,"t":"web","locale":"fr_FR"},timeout=8);r.raise_for_status()
        so=BeautifulSoup(r.text,"html.parser")
        for a in so.select("a[href]"):
            href=a.get("href","")
            if href.startswith("http") and "qwant.com" not in (urlparse(href).hostname or ""):
                box=a.find_parent(["article","div","li"])
                add(href,a.get_text(" ",strip=True),box.get_text(" ",strip=True)[:500] if box else "","qwant")
    except Exception as e: print("SEARCH qwant "+type(e).__name__,flush=True)
    # Yahoo independent search index.
    try:
        r=S.get("https://search.yahoo.com/search",params={"p":q},timeout=8);r.raise_for_status()
        so=BeautifulSoup(r.text,"html.parser")
        for a in so.select("a[href]"):
            href=a.get("href","")
            if href.startswith("http") and "yahoo.com" not in (urlparse(href).hostname or ""):
                box=a.find_parent(["div","li"])
                add(href,a.get_text(" ",strip=True),box.get_text(" ",strip=True)[:500] if box else "","yahoo")
    except Exception as e: print("SEARCH yahoo "+type(e).__name__,flush=True)
    # Bing RSS structured provider.
    try:
        r=S.get("https://www.bing.com/search",params={"format":"rss","q":q},timeout=10);r.raise_for_status()
        root=ET.fromstring(r.content)
        for it in root.findall(".//item"):add(it.findtext("link",""),it.findtext("title",""),it.findtext("description",""),"bing-rss")
    except Exception as e: print("SEARCH bing "+type(e).__name__,flush=True)

    unique={}
    for item in found:
        key=host(item["url"])
        if not key: continue
        if key not in unique: unique[key]=item
        else:
            old=unique[key]
            old["engine"] += ","+item["engine"]
            old["title"] = old["title"] or item["title"]
            old["snippet"] = (old["snippet"]+" "+item["snippet"]).strip()[:900]
    found=list(unique.values())
    print("SEARCH_RESULTS "+str(len(found))+" query="+q[:100],flush=True)
    return found
def company_tokens(company):
    return [t for t in norm(company).split() if len(t)>2 and t not in {"agence","immobilier","immobiliere","immobiliers","groupe","sarl","sas","sasu","eurl","societe","societe"}]
def discover(row):
    company=str(row.get("Bedrijfsnaam","")).strip(); city=str(row.get("Gemeente","")).strip()
    siren=str(row.get("SIREN","")).strip(); postcode=str(row.get("Postcode","")).strip()
    person=str(row.get("Persoon","")).strip()
    known=urlclean(row.get("Website",""))
    queries=[]
    if known: queries.append(("input website "+known, "input"))
    # Broad, natural-language formulations work better with public search indexes than
    # fully quoted legal names. Keep the number of requests bounded for a 50+ pilot.
    queries += [
      (f'"{company}" "{city}" immobilier', "exact-name-city"),
      (f'"{company}" {siren}', "exact-siren"),
      (f'"{company}" contact agence immobiliere', "company-contact"),
    ]
    if person: queries.append((f'"{person}" "{company}" agence immobiliere', "person-company"))
    candidates=[]
    if known:candidates.append({"url":known,"title":"","snippet":"","engine":"input","query_kind":"input"})
    for q,kind in queries:
        if kind=="input":continue
        for item in search_results(q):
            item["query_kind"]=kind;candidates.append(item)
        time.sleep(.15)
    grouped={}
    for c in candidates:
        h=host(c["url"])
        if not h:continue
        g=grouped.setdefault(h,{"url":c["url"],"evidence":[],"engines":set(),"query_kinds":set()})
        g["evidence"].append(" ".join([c.get("title",""),c.get("snippet",""),c.get("url","")]))
        g["engines"].add(c.get("engine",""));g["query_kinds"].add(c.get("query_kind",c.get("engine","")))
    scored=[]
    tokens=company_tokens(company); cityn=norm(city); pc=norm(postcode)
    for h,g in grouped.items():
        final,so=page(g["url"])
        if so is None:
            scored.append({"SIREN":siren,"Bedrijfsnaam":company,"Gemeente":city,"Website candidate":g["url"],"Score":0,"Accepted":False,"Evidence":"page_unreachable","Page title":"","Search engines":",".join(sorted(g["engines"])),"Search queries":",".join(sorted(g["query_kinds"]))})
            continue
        title=so.title.get_text(" ",strip=True) if so.title else ""
        body=norm(title+" "+so.get_text(" ",strip=True)[:50000])
        evidence=norm(" ".join(g["evidence"]))
        domain=norm(h)
        token_hits=sum(t in body for t in tokens)
        evidence_hits=sum(t in evidence for t in tokens)
        domain_hits=sum(t in domain for t in tokens)
        exact_siren=bool(siren and re.search(r"(?<!\d)"+re.escape(siren)+r"(?!\d)",body))
        city_hit=bool(cityn and any(t in body for t in cityn.split() if len(t)>3))
        postcode_hit=bool(pc and pc in body)
        estate_hit=any(norm(t) in body for t in ESTATE)
        estate_context=sum(k in body for k in ("annonce","estimation","transaction","location","vente","biens","honoraires","carte professionnelle","mandat"))
        estate_hit=estate_hit or estate_context>=2
        score=token_hits*2+evidence_hits+domain_hits*3+int(city_hit)+int(postcode_hit)+int(estate_hit)*2+int(exact_siren)*15
        # Accept only when the website itself looks like an estate agency AND there is
        # meaningful identity evidence. Evidence can be in the domain, page, or search snippet.
        identity=(exact_siren or token_hits>=2 or domain_hits>=1 or
                  (token_hits+evidence_hits+domain_hits)>=3 or
                  (len(tokens)==1 and (token_hits or evidence_hits or domain_hits)))
        agency_signal=estate_hit and (city_hit or postcode_hit or token_hits>=1 or domain_hits>=1 or exact_siren)
        valid=identity and agency_signal
        reasons=";".join(x for x,b in [("SIREN exact",exact_siren),("company in page",token_hits>=2),("company in search/domain",evidence_hits+domain_hits>=2),("city",city_hit),("postcode",postcode_hit),("real-estate content",estate_hit)] if b)
        scored.append({"SIREN":siren,"Bedrijfsnaam":company,"Gemeente":city,"Website candidate":final or g["url"],"Score":score,"Accepted":valid,"Evidence":reasons,"Page title":title,"Search engines":",".join(sorted(g["engines"])),"Search queries":",".join(sorted(g["query_kinds"]))})
    scored.sort(key=lambda x:(x["Accepted"],x["Score"]),reverse=True)
    best=next((x for x in scored if x["Accepted"]),None)
    return (best["Website candidate"] if best else ""),scored
def extract_emails(row,website):
    if not website:return []
    root,so=page(website)
    if so is None:return []
    pages=[root or website]
    for a in so.find_all("a",href=True):
        label=norm(a.get_text(" ",strip=True)+" "+a.get("href",""))
        if any(k in label for k in ("contact","mention legal","mentions legales","equipe","agence","qui sommes nous","team")):
            u=urljoin(root or website,a["href"])
            if host(u)==host(root or website) and u not in pages:pages.append(u)
    found={}
    for u in pages[:8]:
        _,p=page(u)
        if p is None:continue
        txt=p.get_text(" ",strip=True)
        for a in p.select('a[href^="mailto:"]'):
            em=a.get("href","")[7:].split("?")[0].strip().lower()
            if EMAIL_RE.fullmatch(em):found.setdefault(em,[]).append((u,txt,"MAILTO"))
        for em in EMAIL_RE.findall(txt):found.setdefault(em.lower(),[]).append((u,txt,"TEXT"))
    out=[];person_tokens=[x for x in norm(row.get("Persoon","")).split() if len(x)>2]
    for em,ctxs in found.items():
        local,dom=em.split("@",1);local=local.split("+")[0]
        if dom in {"ovh.com","wemajin.com","example.com","domain.com","sentry.io"}:continue
        if any(x in local for x in ("noreply","no-reply","privacy","abuse","postmaster")):continue
        same=dom==host(root or website) or dom.endswith("."+host(root or website))
        mailto=any(c[2]=="MAILTO" for c in ctxs)
        if not same and not (dom in FREE and mailto):continue
        generic=local in GENERIC
        around=bool(person_tokens and all(t in norm(" ".join(c[1] for c in ctxs)) for t in person_tokens))
        typ="PERSOONLIJK" if around and not generic else ("PERSOONLIJK_KANDIDAAT" if not generic else "ALGEMEEN")
        out.append({"SIREN":row.get("SIREN",""),"Bedrijfsnaam":row.get("Bedrijfsnaam",""),"Persoon":row.get("Persoon",""),"E-mail type":typ,"E-mailadres":em,"Website":root or website,"Bron e-mail":ctxs[0][0]})
    return out
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--input",required=True);ap.add_argument("--output-dir",default="cci_v8_results")
    ap.add_argument("--max-companies",type=int,default=100);ap.add_argument("--max-scan",type=int,default=10000)
    ap.add_argument("--test-sirens",default="951022912,502333644")
    a=ap.parse_args()
    files=sorted(glob.glob(a.input))
    if not files:raise SystemExit("No input CSVs found")
    frames=[pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files]
    df=pd.concat(frames,ignore_index=True)
    df=df[df["Bedrijfsnaam"].astype(str).str.strip().ne("") & df["SIREN"].astype(str).str.fullmatch(r"\d{9}")]
    df["_filled"]=df[[c for c in ["Website","E-mail général","Persoon","Persoonlijke zakelijke e-mail"] if c in df]].astype(str).apply(lambda x:x.str.strip().ne("")).sum(axis=1)
    df=df.sort_values("_filled",ascending=False).drop_duplicates("SIREN",keep="first")
    tests=[x.strip() for x in a.test_sirens.split(",") if x.strip()]
    fixed=df[df["SIREN"].isin(tests)]
    rest=df[~df["SIREN"].isin(tests)].sample(frac=1,random_state=20261205)
    selected=pd.concat([fixed,rest]).head(a.max_companies)
    os.makedirs(a.output_dir,exist_ok=True)
    all_candidates=[];emails=[];summary=[]
    print(f"V8 INPUT rows={sum(len(x) for x in frames)} unique_siren={len(df)} selected={len(selected)} forced_test_sirens={','.join(tests)}",flush=True)
    for i,(_,row) in enumerate(selected.iterrows(),1):
        company=str(row.get("Bedrijfsnaam",""));siren=str(row.get("SIREN",""))
        website,candidates=discover(row)
        all_candidates.extend(candidates)
        got=extract_emails(row,website) if website else []
        emails.extend(got)
        status="website+email" if got else ("website-no-email" if website else "no-verified-website")
        summary.append({"SIREN":siren,"Bedrijfsnaam":company,"Gemeente":row.get("Gemeente",""),"Persoon":row.get("Persoon",""),"Website":website,"Aantal kandidaten":len(candidates),"E-mails":len(got),"Resultaat":status})
        print(f"V8 {i}/{len(selected)} {siren} {company} candidates={len(candidates)} website={website or '-'} emails={len(got)}",flush=True)
        time.sleep(.2)
    pd.DataFrame(summary).to_csv(os.path.join(a.output_dir,"01_bedrijven_en_websites.csv"),sep=";",index=False,encoding="utf-8-sig")
    pd.DataFrame(all_candidates).to_csv(os.path.join(a.output_dir,"02_website_kandidaten_met_bewijs.csv"),sep=";",index=False,encoding="utf-8-sig")
    edf=pd.DataFrame(emails)
    if not edf.empty:edf=edf.drop_duplicates(["SIREN","E-mailadres"])
    edf.to_csv(os.path.join(a.output_dir,"03_emails_gevonden.csv"),sep=";",index=False,encoding="utf-8-sig")
    for typ,name in [("PERSOONLIJK","04_persoonlijke_emails.csv"),("ALGEMEEN","05_algemene_emails.csv"),("PERSOONLIJK_KANDIDAAT","06_persoonlijke_kandidaten.csv")]:
        (edf[edf["E-mail type"]==typ] if not edf.empty else pd.DataFrame()).to_csv(os.path.join(a.output_dir,name),sep=";",index=False,encoding="utf-8-sig")
    print(f"V8 SUMMARY companies={len(summary)} websites={sum(bool(x['Website']) for x in summary)} emails={len(edf)} personal={(edf['E-mail type']=='PERSOONLIJK').sum() if not edf.empty else 0} general={(edf['E-mail type']=='ALGEMEEN').sum() if not edf.empty else 0}",flush=True)
if __name__=="__main__":main()
