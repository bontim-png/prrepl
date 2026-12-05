#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V5 phase 1: strict proof that a URL belongs to an active French estate agency.
No email extraction happens in this phase."""
import argparse, csv, glob, re, time, unicodedata
from datetime import datetime, timezone
from urllib.parse import urlparse
import pandas as pd
import requests
from bs4 import BeautifulSoup

S = requests.Session()
S.headers.update({
    "User-Agent": "Mozilla/5.0 (compatible; CCIResearchBot/1.0; public business website validation)",
    "Accept-Language": "fr-FR,fr;q=0.9,en;q=0.5",
})
DIRECTORIES = {
    "google.com","bing.com","facebook.com","instagram.com","linkedin.com","youtube.com",
    "pagesjaunes.fr","societe.com","pappers.fr","verif.com","fnaim.fr","seloger.com",
    "bienici.com","leboncoin.fr","annuaire-entreprises.data.gouv.fr","kompass.com",
    "118000.fr","mappy.com","tripadvisor.com"
}
ESTATE_TERMS = (
    "agence immobili", "agent immobilier", "transaction immobili", "vente immobili",
    "achat immobilier", "location immobili", "estimation immobili", "biens immobiliers",
    "annonces immobili", "honoraires", "carte professionnelle", "carte t"
)
NON_AGENCY_TERMS = (
    "restaurant","hotel","hôtel","winery","school","college","dictionary","insurance",
    "airport","aéroport","steakhouse","université","universite","pharmacie"
)
def norm(s):
    s = unicodedata.normalize("NFKD", str(s or ""))
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+", " ", s).strip()
def clean_url(value):
    value = str(value or "").strip()
    if not value: return ""
    if not value.startswith(("http://","https://")): value = "https://" + value
    p = urlparse(value)
    if not p.hostname or "." not in p.hostname: return ""
    return value
def domain(url):
    return (urlparse(url).hostname or "").lower().removeprefix("www.")
def blocked(url):
    h = domain(url)
    return any(h == d or h.endswith("." + d) for d in DIRECTORIES)
def registry(siren):
    if not re.fullmatch(r"\d{9}", str(siren or "").strip()):
        return {"status":"NO_SIREN","naf":"","name":"","address":""}
    try:
        r = S.get("https://recherche-entreprises.api.gouv.fr/search",
                  params={"q":str(siren).strip(),"per_page":10},timeout=20)
        r.raise_for_status()
        data = r.json()
        hit = next((x for x in data.get("results",[]) if str(x.get("siren","")) == str(siren).strip()),None)
        if not hit: return {"status":"NOT_FOUND","naf":"","name":"","address":""}
        seat = hit.get("siege") or {}
        address = " ".join(str(seat.get(k,"")) for k in
            ("numero_voie","type_voie","libelle_voie","code_postal","libelle_commune")).strip()
        return {"status":hit.get("etat_administratif",""),"naf":hit.get("activite_principale",""),
                "name":hit.get("nom_complet") or hit.get("nom_raison_sociale") or "",
                "address":address}
    except Exception as e:
        return {"status":"API_ERROR_"+type(e).__name__,"naf":"","name":"","address":""}
def fetch_site(url):
    try:
        r = S.get(url,timeout=18,allow_redirects=True)
        r.raise_for_status()
        ctype = r.headers.get("Content-Type","").lower()
        if "html" not in ctype: return None, "NOT_HTML", ""
        if len(r.content) > 4_000_000: return None, "PAGE_TOO_LARGE", ""
        soup = BeautifulSoup(r.text[:2_000_000],"html.parser")
        for x in soup(["script","style","noscript","svg"]): x.decompose()
        title = soup.title.get_text(" ",strip=True) if soup.title else ""
        desc = ""
        m = soup.find("meta",attrs={"name":re.compile("^description$",re.I)})
        if m: desc = m.get("content","")
        text = soup.get_text(" ",strip=True)
        return r.url, "OK", norm(" ".join((title,desc,text[:45000])))
    except requests.exceptions.SSLError: return None,"SSL_ERROR",""
    except requests.exceptions.Timeout: return None,"TIMEOUT",""
    except requests.exceptions.HTTPError as e: return None,"HTTP_"+str(e.response.status_code if e.response else "ERROR"),""
    except Exception as e: return None,"FETCH_"+type(e).__name__,""
def validate(row, delay, reg=None):
    siren = str(row.get("SIREN","")).strip()
    company = str(row.get("Bedrijfsnaam","")).strip()
    city = str(row.get("Gemeente","")).strip()
    postcode = str(row.get("Postcode","")).strip()
    url = clean_url(row.get("Website",""))
    reg = reg or registry(siren)
    result = {
        "Bedrijfsnaam":company,"SIREN":siren,"Gemeente":city,"Postcode":postcode,
        "URL aangeleverd":url,"URL definitief":"","URL status":"",
        "Reden":"","SIRENE status":reg["status"],"SIRENE NAF":reg["naf"],
        "SIRENE naam":reg["name"],"SIRENE adres":reg["address"],
        "Website titel":"","Bewijs vastgoedactiviteit":"","Bewijs bedrijfsidentiteit":"",
        "Bewijs locatie":"","HTTP status":"","Controle datum":datetime.now(timezone.utc).isoformat()
    }
    if reg["status"] not in ("A",""):
        result.update({"URL status":"AFGEKEURD","Reden":"Bedrijf niet actief of niet gevonden in SIRENE"})
        return result
    if reg["naf"] != "68.31Z":
        result.update({"URL status":"AFGEKEURD","Reden":"NAF-code is niet 68.31Z (makelaarsactiviteiten)"})
        return result
    if not url:
        result.update({"URL status":"TWIJFEL","Reden":"Geen website-URL aangeleverd; eerst URL opsporen"})
        return result
    if blocked(url):
        result.update({"URL status":"AFGEKEURD","Reden":"URL is een directory, platform of sociaal netwerk"})
        return result
    final, http, body = fetch_site(url)
    result["HTTP status"] = http
    if not final:
        result.update({"URL status":"TWIJFEL","Reden":"Website niet inhoudelijk controleerbaar: "+http})
        return result
    result["URL definitief"] = final
    title = ""
    try:
        rr = S.get(final,timeout=5); ss=BeautifulSoup(rr.text[:500000],"html.parser")
        title=ss.title.get_text(" ",strip=True) if ss.title else ""
    except Exception: pass
    result["Website titel"] = title
    co = norm(company); tokens=[t for t in co.split() if len(t)>=4 and t not in {"agence","immobilier","immobiliere","immobilieres","societe","groupe","france","services","gestion","cabinet","sarl","sas","sasu"}]
    name_hits=[t for t in set(tokens) if t in body]
    siren_hit=bool(siren and len(siren)==9 and siren in body)
    identity = siren_hit or (bool(tokens) and len(name_hits)>=1 and len(name_hits)/max(1,len(set(tokens)))>=0.60)
    result["Bewijs bedrijfsidentiteit"] = ("SIREN op website" if siren_hit else
        f"Naamwoorden {len(name_hits)}/{len(set(tokens))}: {', '.join(name_hits)}")
    city_n, pc_n = norm(city), norm(postcode)
    loc_city=bool(city_n and len(city_n)>=4 and city_n in body)
    loc_pc=bool(postcode and postcode in body)
    loc_reg=bool(reg["address"] and norm(reg["address"])[:30] in body)
    location=loc_pc or loc_city or loc_reg
    result["Bewijs locatie"] = "postcode" if loc_pc else ("gemeente" if loc_city else ("SIRENE-adres" if loc_reg else "geen locatiebewijs"))
    terms=[t for t in ESTATE_TERMS if norm(t) in body]
    negative=[t for t in NON_AGENCY_TERMS if norm(t) in body]
    estate=bool(terms) and len(terms)>=2
    result["Bewijs vastgoedactiviteit"] = ", ".join(terms[:8])
    if identity and location and estate and not (len(negative)>=3 and len(terms)<3):
        result.update({"URL status":"GOEDGEKEURD","Reden":"Bedrijfsidentiteit, locatie en meerdere vastgoedactiviteiten bevestigd","URL definitief":final})
    elif not identity:
        result.update({"URL status":"AFGEKEURD","Reden":"Geen overtuigend bewijs dat deze website bij dit bedrijf hoort"})
    elif not estate:
        result.update({"URL status":"AFGEKEURD","Reden":"Website toont onvoldoende bewijs van makelaarsactiviteiten"})
    else:
        result.update({"URL status":"TWIJFEL","Reden":"Makelaarsactiviteit en identiteit mogelijk, maar locatie niet bevestigd"})
    time.sleep(delay)
    return result
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",required=True);p.add_argument("--output-dir",default="cci_v5_phase1")
    p.add_argument("--max-companies",type=int,default=25);p.add_argument("--delay",type=float,default=0.5)
    a=p.parse_args()
    files=sorted(glob.glob(a.input))
    if not files: raise SystemExit("Geen invoerbestanden gevonden")
    df=pd.concat([pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files],ignore_index=True)
    required=["SIREN","Bedrijfsnaam","Gemeente","Postcode","Website"]
    if any(c not in df.columns for c in required): raise SystemExit("Verplichte kolommen ontbreken")
    unique=df.drop_duplicates("SIREN").copy()
    # Pilot is restricted to companies with a supplied URL; no speculative URL search in phase 1.
    unique=unique[unique["Website"].astype(str).str.strip()!=""]
    # Select real, active estate agencies first; the source export also contains unrelated companies.
    eligible=[]
    scanned=0
    for _, row in unique.iterrows():
        if len(eligible) >= a.max_companies or scanned >= 1500: break
        scanned += 1
        reg=registry(str(row.get("SIREN","")).strip())
        if reg.get("status") == "A" and reg.get("naf") == "68.31Z":
            eligible.append((row,reg))
        if scanned % 100 == 0:
            print(f"REGISTRY_SCAN scanned={scanned} eligible={len(eligible)}",flush=True)
    records=[]
    for i,(row,reg) in enumerate(eligible,1):
        rec=validate(row,a.delay,reg);records.append(rec)
        print(f"PHASE1 {i}/{len(eligible)} {rec['SIREN']} {rec['Bedrijfsnaam']} => {rec['URL status']} ({rec['Reden']})",flush=True)
    out=pd.DataFrame(records)
    import os
    os.makedirs(a.output_dir,exist_ok=True)
    for status,name in [("GOEDGEKEURD","01_url_goedgekeurd.csv"),("TWIJFEL","02_url_twijfel.csv"),("AFGEKEURD","03_url_afgekeurd.csv")]:
        out[out["URL status"]==status].to_csv(os.path.join(a.output_dir,name),index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    out.to_csv(os.path.join(a.output_dir,"00_volledige_controle.csv"),index=False,sep=";",encoding="utf-8-sig")
    print("SUMMARY",out["URL status"].value_counts().to_dict(),"registry_rows_scanned",scanned,flush=True)
if __name__=="__main__": main()
