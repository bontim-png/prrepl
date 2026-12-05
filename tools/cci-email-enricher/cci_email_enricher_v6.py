#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V6.1: improve first-party website discovery and representative sampling."""
import argparse, csv, glob, os, re, time, unicodedata
from datetime import datetime, timezone
from urllib.parse import urlparse, urljoin, quote
import pandas as pd
import requests
from bs4 import BeautifulSoup

S = requests.Session()
S.headers.update({"User-Agent":"Mozilla/5.0 (compatible; CCIResearchBot/2.0; public business contact research)",
                  "Accept-Language":"fr-FR,fr;q=0.9,en;q=0.5"})
EMAIL_RE = re.compile(r"(?i)(?<![\w.+-])[\w.+-]{1,64}@[\w.-]+\.[a-z]{2,24}")
BAD_EMAIL_DOMAINS = {"example.com","domain.com","email.com","sentry.io","wixpress.com"}
GENERIC = {"contact","accueil","agence","bonjour","info","administratif","administration","secretariat","secretaire","location","transaction","vente","commercial","commerciale","direction","gestion","compta","comptabilite","support","webmaster"}
ESTATE_TERMS = ("agence immobili","agent immobilier","transaction immobili","vente immobili","achat immobilier","location immobili","estimation immobili","biens immobiliers","annonces immobili","carte professionnelle","carte t")
DIRECTORIES = {"facebook.com","instagram.com","linkedin.com","pagesjaunes.fr","societe.com","pappers.fr","fnaim.fr","seloger.com","bienici.com","leboncoin.fr","youtube.com","google.com","bing.com","annuaire-entreprises.data.gouv.fr"}
def norm(s):
    s=unicodedata.normalize("NFKD",str(s or "")); s="".join(c for c in s if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+"," ",s).strip()
def clean_url(u):
    u=str(u or "").strip()
    if not u: return ""
    if not u.startswith(("http://","https://")): u="https://"+u
    p=urlparse(u)
    return u if p.hostname and "." in p.hostname else ""
def host(u): return (urlparse(u).hostname or "").lower().removeprefix("www.")
def blocked(u):
    h=host(u); return any(h==d or h.endswith("."+d) for d in DIRECTORIES)
def registry(siren):
    if not re.fullmatch(r"\d{9}",str(siren or "").strip()): return {"status":"NO_SIREN","naf":"","name":"","address":""}
    try:
        r=S.get("https://recherche-entreprises.api.gouv.fr/search",params={"q":str(siren).strip(),"per_page":10},timeout=20); r.raise_for_status()
        hit=next((x for x in r.json().get("results",[]) if str(x.get("siren",""))==str(siren).strip()),None)
        if not hit: return {"status":"NOT_FOUND","naf":"","name":"","address":""}
        seat=hit.get("siege") or {}
        addr=" ".join(str(seat.get(k,"")) for k in ("numero_voie","type_voie","libelle_voie","code_postal","libelle_commune")).strip()
        return {"status":hit.get("etat_administratif",""),"naf":hit.get("activite_principale",""),"name":hit.get("nom_complet") or hit.get("nom_raison_sociale") or "","address":addr}
    except Exception as e: return {"status":"API_ERROR_"+type(e).__name__,"naf":"","name":"","address":""}
def search_website(company,city,siren=""):
    query=(company+" "+city+" agence immobilière site officiel "+siren).strip()
    q=quote(query)
    candidates=[]
    # DuckDuckGo HTML results; inspect several link patterns because its markup varies.
    try:
        r=S.get("https://html.duckduckgo.com/html/?q="+q,timeout=20); r.raise_for_status()
        soup=BeautifulSoup(r.text,"html.parser")
        for a in soup.select("a.result__a, a[data-testid='result-title-a'], a[href]"):
            u=clean_url(a.get("href",""))
            if u and not blocked(u) and host(u) not in {"duckduckgo.com"}:
                candidates.append(u)
    except Exception: pass
    # Bing RSS is a no-key fallback; only use first-party-looking domains.
    try:
        r=S.get("https://www.bing.com/search?format=rss&q="+q,timeout=20); r.raise_for_status()
        soup=BeautifulSoup(r.text,"xml")
        for item in soup.select("item"):
            u=clean_url(item.link.get_text(strip=True) if item.link else "")
            if u and not blocked(u): candidates.append(u)
    except Exception: pass
    # Validate candidate pages against company/city/activity before accepting them.
    seen=set()
    tokens=[x for x in norm(company).split() if len(x)>2 and x not in {"agence","immobilier","immobiliere","groupe"}]
    city_tokens=[x for x in norm(city).split() if len(x)>2]
    for u in candidates:
        h=host(u)
        if not h or h in seen: continue
        seen.add(h)
        final,soup=get_page(u)
        if soup is None: continue
        body=norm((soup.title.get_text(" ",strip=True) if soup.title else "")+" "+soup.get_text(" ",strip=True)[:12000])
        name_match=bool(tokens and sum(t in body for t in tokens)>=max(1,min(2,len(tokens))))
        location_match=not city_tokens or any(t in body for t in city_tokens)
        activity_match=any(norm(t) in body for t in ESTATE_TERMS)
        if name_match and location_match and activity_match:
            return final or u
    return ""
def get_page(url):
    try:
        r=S.get(url,timeout=15,allow_redirects=True); r.raise_for_status()
        if "html" not in r.headers.get("Content-Type","").lower() or len(r.content)>3_000_000: return None,None
        soup=BeautifulSoup(r.text[:2_000_000],"html.parser")
        for x in soup(["script","style","noscript","svg"]): x.decompose()
        return r.url,soup
    except Exception: return None,None
def collect(row,reg):
    company=str(row.get("Bedrijfsnaam","")).strip(); city=str(row.get("Gemeente","")).strip()
    siren=str(row.get("SIREN","")).strip(); person=str(row.get("Persoon","")).strip()
    url=clean_url(row.get("Website",""))
    if not url: url=search_website(company,city,siren)
    base={"Bedrijfsnaam":company,"SIREN":siren,"Gemeente":city,"Persoon":person,"Functie":row.get("Functie",""),
          "SIRENE status":reg["status"],"NAF":reg["naf"],"Website":url,"E-mail type":"","E-mailadres":"",
          "Bron e-mail": "", "Pagina titel":"","Controle datum":datetime.now(timezone.utc).isoformat(),"Resultaat":""}
    if reg["status"]!="A" or reg["naf"]!="68.31Z":
        base["Resultaat"]="Niet bevestigd als actieve makelaar (SIRENE/NAF)"; return [],base
    if not url:
        base["Resultaat"]="Geen website gevonden"; return [],base
    if blocked(url):
        base["Resultaat"]="Alleen directory/sociale URL gevonden"; return [],base
    pages=[url]
    root, soup=get_page(url)
    if soup is None:
        base["Resultaat"]="Website niet bereikbaar"; return [],base
    base["Website"]=root or url
    title=soup.title.get_text(" ",strip=True) if soup.title else ""
    base["Pagina titel"]=title
    # Crawl only obvious first-party contact/legal/team pages.
    for a in soup.find_all("a",href=True):
        label=norm(a.get_text(" ",strip=True)+" "+a.get("href",""))
        if any(k in label for k in ("contact","mention legal","mentions legales","equipe","equipe","agence","qui sommes nous")):
            u=urljoin(base["Website"],a["href"])
            if host(u)==host(base["Website"]) and u not in pages: pages.append(u)
    found={}
    for page in pages[:6]:
        final,ps=get_page(page)
        if ps is None: continue
        text=ps.get_text(" ",strip=True)
        for a in ps.select('a[href^="mailto:"]'):
            em=a.get("href","")[7:].split("?")[0].strip().lower()
            if EMAIL_RE.fullmatch(em): found.setdefault(em,[]).append((final,text))
        for em in EMAIL_RE.findall(text): found.setdefault(em.lower(),[]).append((final,text))
        time.sleep(0.25)
    output=[]
    # Preserve addresses already present in the CCI export and retain their supplied source.
    for field,typ,source_field in [
        ("Persoonlijke zakelijke e-mail","PERSOONLIJK","E-mail bron-URL"),
        ("E-mail général","ALGEMEEN","URL source bedrijf")
    ]:
        existing=str(row.get(field,"")).strip().lower()
        if existing and EMAIL_RE.fullmatch(existing):
            output.append({"Bedrijfsnaam":company,"SIREN":siren,"Gemeente":city,"Persoon":person,"Functie":row.get("Functie",""),
                           "E-mail type":typ,"E-mailadres":existing,"Website":base["Website"],
                           "Bron e-mail":str(row.get(source_field,"")).strip() or base["Website"],
                           "SIRENE status":reg["status"],"NAF":reg["naf"]})
    person_n=norm(person)
    person_tokens=[x for x in person_n.split() if len(x)>2]
    for em,contexts in found.items():
        dom=em.rsplit("@",1)[-1]
        local=em.split("@",1)[0].split("+")[0].lower()
        if dom in BAD_EMAIL_DOMAINS or any(dom.endswith("."+d) for d in BAD_EMAIL_DOMAINS): continue
        if any(x in local for x in ("noreply","no-reply","donotreply","privacy","abuse","postmaster")): continue
        ctx=" ".join(x[1] for x in contexts)
        around_person=bool(person_tokens and all(t in norm(ctx) for t in person_tokens))
        typ="PERSOONLIJK" if around_person and local not in GENERIC else "ALGEMEEN"
        source=contexts[0][0]
        output.append({"Bedrijfsnaam":company,"SIREN":siren,"Gemeente":city,"Persoon":person,"Functie":row.get("Functie",""),
                       "E-mail type":typ,"E-mailadres":em,"Website":base["Website"],"Bron e-mail":source,
                       "SIRENE status":reg["status"],"NAF":reg["naf"]})
    base["Resultaat"]=f"{len(output)} openbaar gepubliceerde zakelijke e-mail(s)" if output else "Geen e-mailadres op gecontroleerde website gevonden"
    return output,base
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",required=True); p.add_argument("--output-dir",default="cci_v6_email_results")
    p.add_argument("--max-companies",type=int,default=25); p.add_argument("--max-scan",type=int,default=5000)
    a=p.parse_args()
    files=sorted(glob.glob(a.input))
    if not files: raise SystemExit("Geen invoerbestanden gevonden")
    frames=[pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files]
    df=pd.concat(frames,ignore_index=True)
    required=["SIREN","Bedrijfsnaam","Gemeente","Postcode","Website"]
    if any(c not in df.columns for c in required): raise SystemExit("Verplichte kolommen ontbreken: "+str(df.columns.tolist()))
    # Prefer the row with the most contact details for each SIREN, retaining the named director.
    df["_filled"]=df[["Website","E-mail général","Persoon","Persoonlijke zakelijke e-mail"]].fillna("").astype(str).apply(lambda x:(x.str.strip()!="").sum(),axis=1) if all(c in df.columns for c in ["E-mail général","Persoon","Persoonlijke zakelijke e-mail"]) else 0
    df=df.sort_values("_filled",ascending=False).drop_duplicates("SIREN",keep="first")
    # Fixed-seed shuffle avoids repeatedly processing only alphabetically early companies.
    df=df.sample(frac=1,random_state=20261205).reset_index(drop=True)
    print(f"INPUT files={len(files)} rows={sum(len(x) for x in frames)} unique_siren={len(df)} columns={len(df.columns)}",flush=True)
    candidates=[]; scanned=0
    for _,row in df.iterrows():
        if len(candidates)>=a.max_companies or scanned>=a.max_scan: break
        scanned+=1
        reg=registry(str(row.get("SIREN","")).strip())
        if reg["status"]=="A" and reg["naf"]=="68.31Z": candidates.append((row,reg))
        if scanned%100==0: print(f"REGISTRY_SCAN scanned={scanned} eligible={len(candidates)}",flush=True)
        time.sleep(0.08)
    emails=[]; reviews=[]
    for i,(row,reg) in enumerate(candidates,1):
        got,review=collect(row,reg); emails.extend(got); reviews.append(review)
        print(f"ENRICH {i}/{len(candidates)} {review['SIREN']} {review['Bedrijfsnaam']} emails={len(got)} result={review['Resultaat']}",flush=True)
    os.makedirs(a.output_dir,exist_ok=True)
    edf=pd.DataFrame(emails); rdf=pd.DataFrame(reviews)
    if not edf.empty:
        edf=edf.drop_duplicates(["SIREN","E-mailadres"])
    edf.to_csv(os.path.join(a.output_dir,"01_emails_gevonden.csv"),index=False,sep=";",encoding="utf-8-sig")
    edf[edf.get("E-mail type",pd.Series(dtype=str))=="PERSOONLIJK"].to_csv(os.path.join(a.output_dir,"02_persoonlijke_emails.csv"),index=False,sep=";",encoding="utf-8-sig")
    edf[edf.get("E-mail type",pd.Series(dtype=str))=="ALGEMEEN"].to_csv(os.path.join(a.output_dir,"03_algemene_emails.csv"),index=False,sep=";",encoding="utf-8-sig")
    rdf.to_csv(os.path.join(a.output_dir,"04_bedrijven_gecontroleerd.csv"),index=False,sep=";",encoding="utf-8-sig")
    if not rdf.empty:
        rdf[rdf["Resultaat"].str.contains("Geen website|Geen e-mailadres|niet bereikbaar",case=False)].to_csv(os.path.join(a.output_dir,"05_nog_te_onderzoeken.csv"),index=False,sep=";",encoding="utf-8-sig")
    else:
        pd.DataFrame(columns=["Bedrijfsnaam","SIREN","Gemeente","Resultaat"]).to_csv(os.path.join(a.output_dir,"05_nog_te_onderzoeken.csv"),index=False,sep=";",encoding="utf-8-sig")
    print(f"SUMMARY scanned={scanned} eligible={len(candidates)} unique_emails={len(edf)} personal={(edf['E-mail type']=='PERSOONLIJK').sum() if not edf.empty else 0} general={(edf['E-mail type']=='ALGEMEEN').sum() if not edf.empty else 0}",flush=True)
if __name__=="__main__": main()
