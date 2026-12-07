#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V12: agency qualification and verified generic business inboxes only."""
import argparse, csv, glob, os, re, time, unicodedata
from urllib.parse import urlparse, urljoin, parse_qs
import pandas as pd
import requests
from bs4 import BeautifulSoup

S=requests.Session()
S.headers.update({"User-Agent":"PRREPL-CCI-Agency-Research/1.3 (public business contact verification)","Accept-Language":"fr-FR,fr;q=0.9,en;q=0.5"})
EMAIL_RE=re.compile(r"(?i)(?<![\w.+-])[\w.+-]{1,64}@[\w.-]+\.[a-z]{2,24}")
BLOCK={"facebook.com","instagram.com","linkedin.com","pagesjaunes.fr","societe.com","pappers.fr","fnaim.fr","seloger.com","bienici.com","leboncoin.fr","youtube.com","google.com","bing.com","duckduckgo.com","brave.com","yahoo.com","annuaire-entreprises.data.gouv.fr","mappy.com","qwant.com","apps.apple.com","play.google.com","wikipedia.org","welcometothejungle.com","net1901.org","lesentreprises.com","118000.fr","welipro.com","viadeo.com","yelp.com","tripadvisor.com","kompass.com","verif.com","manageo.fr","entreprises.lefigaro.fr","ecosia.org","startpage.com","mojeek.com","mastodon.social","microsoftedge.microsoft.com","microsoft.com","support.microsoft.com","learn.microsoft.com","explore.microsoft.com","britannica.com","wikiwand.com","wordhippo.com","dictionary.cambridge.org","merriam-webster.com","reddit.com","x.com","twitter.com","tiktok.com","pinterest.com","dailymotion.com","crunchbase.com","rocketreach.co","wiza.co","signalhire.com","zoominfo.com","glassdoor.com","indeed.com"}
GENERIC={"contact","contacts","accueil","agence","agences","bonjour","info","informations","administratif","administration","secretariat","secretaire","standard","bureau","location","locations","transaction","transactions","vente","ventes","commercial","commerciale","commerciales","direction","gestion","gestionlocative","compta","comptabilite","support","webmaster","hello","office","team","equipe","reservation","reservations","booking","service","services","facturation","billing","estimation","estimations","syndic","immobilier","immobiliere"}
FREE={"gmail.com","googlemail.com","outlook.com","hotmail.com","live.com","yahoo.fr","yahoo.com","wanadoo.fr","orange.fr","free.fr","sfr.fr","laposte.net","icloud.com","aol.com"}
ESTATE=("agence immobiliere","agent immobilier","transaction immobiliere","vente immobiliere","achat immobilier","location immobiliere","estimation immobiliere","biens immobiliers","annonces immobilieres","carte professionnelle","carte t","honoraires")
# A manually verified regression fixture from the earlier audit, not a generated guess.
KNOWN_DOMAINS={"951022912":"https://www.a-p-immobilier.fr/"}

def norm(v):
    x=unicodedata.normalize("NFKD",str(v or ""))
    x="".join(c for c in x if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+"," ",x).strip()
def clean_url(v):
    v=str(v or "").strip()
    if not v:return ""
    if v.startswith("//"):v="https:"+v
    if not v.startswith(("http://","https://")):v="https://"+v
    return v if urlparse(v).hostname and "." in urlparse(v).hostname else ""
def host(u):return (urlparse(u).hostname or "").lower().removeprefix("www.")
def blocked(u):
    h=host(u)
    return any(h==d or h.endswith("."+d) for d in BLOCK)
def fetch_page(u):
    try:
        r=S.get(u,timeout=7,allow_redirects=True)
        r.raise_for_status()
        if "html" not in r.headers.get("Content-Type","").lower() or len(r.content)>3500000:return "",None
        so=BeautifulSoup(r.content[:2500000],"html.parser")
        for z in so(["script","style","noscript","svg"]):z.decompose()
        return r.url,so
    except Exception:return "",None

def api_company(row):
    siren=re.sub(r"\D","",str(row.get("SIREN","")))
    queries=[siren, str(row.get("Bedrijfsnaam","")).strip()+" "+str(row.get("Gemeente","")).strip()]
    for q in queries:
        try:
            r=S.get("https://recherche-entreprises.api.gouv.fr/search",params={"q":q,"per_page":10},timeout=8)
            r.raise_for_status(); data=r.json()
            for item in data.get("results",[]):
                if str(item.get("siren",""))==siren:
                    return item, "SIREN_EXACT"
        except Exception as e:
            print("API_RECHERCHE "+type(e).__name__+" q="+q[:60],flush=True)
        time.sleep(.15)
    return None,"NOT_CONFIRMED"

def api_fields(item):
    if not item:return {}
    siege=item.get("siege") or {}
    dirigeants=item.get("dirigeants") or []
    return {
      "API denomination":item.get("nom_complet") or item.get("nom_raison_sociale") or "",
      "API SIREN":item.get("siren",""),
      "API etat":item.get("etat_administratif",""),
      "API NAF":item.get("activite_principale",""),
      "API adresse":" ".join(str(siege.get(k,"")) for k in ("numero_voie","type_voie","libelle_voie","code_postal","libelle_commune")).strip(),
      "API dirigeants":" | ".join(" ".join(str(d.get(k,"")) for k in ("prenom","nom","qualite")) for d in dirigeants)[:800],
      "API fiche": "https://annuaire-entreprises.data.gouv.fr/entreprise/"+str(item.get("siren",""))
    }

def agency_type(item):
    naf=str((item or {}).get("activite_principale","")).replace(".","").upper()
    if naf=="6831Z": return "AGENCE_TRANSACTION"
    if naf=="6832A": return "GESTION_IMMOBILIERE_A_VALIDER"
    return "EXCLURE_NAF_"+(naf or "INCONNU")

def extract_search_links(q):
    out=[]
    def add(u,title="",engine=""):
        u=clean_url(u)
        if u and not blocked(u):out.append({"url":u,"title":title,"engine":engine,"query":q})
    # Keep only providers that were responsive in the pilot logs.
    # Slow/blocked providers (Ecosia, Mojeek, Google, DDG) caused repeated
    # HTTP errors and long connection timeouts on GitHub runners.
    providers=[
      ("bing-rss","https://www.bing.com/search",{"format":"rss","q":q}),
      ("startpage","https://www.startpage.com/sp/search",{"query":q}),
    ]
    for engine,url,params in providers:
        try:
            r=S.get(url,params=params,timeout=6);r.raise_for_status()
            if engine=="bing-rss":
                import xml.etree.ElementTree as ET
                root=ET.fromstring(r.content)
                for it in root.findall(".//item"):add(it.findtext("link",""),it.findtext("title",""),engine)
            else:
                so=BeautifulSoup(r.text,"html.parser")
                for a in so.select("a[href]"):
                    href=a.get("href","")
                    if engine=="ddg" and "duckduckgo.com" in (urlparse(href).hostname or ""):
                        href=parse_qs(urlparse(href).query).get("uddg",[href])[0]
                    if href.startswith("http"):
                        title=a.get_text(" ",strip=True)
                        add(href,title,engine)
            print("SEARCH_PROVIDER "+engine+" ok",flush=True)
        except Exception as e: print("SEARCH_PROVIDER "+engine+" "+type(e).__name__,flush=True)
    unique={}
    for x in out:
        h=host(x["url"])
        if h:
            if h not in unique:unique[h]=x
            else:unique[h]["engine"]+=","+x["engine"]
    return list(unique.values())

def tokens(name):
    skip={"agence","immobilier","immobiliere","immobiliers","groupe","sarl","sas","sasu","eurl","societe","de","du","des","la","le","les","et"}
    return [t for t in norm(name).split() if len(t)>2 and t not in skip]

def score_site(row,c):
    final,so=fetch_page(c["url"])
    if so is None:return {**c,"Final URL":"","Score":0,"Verified":False,"Reason":"site inaccessible","Title":""}
    title=so.title.get_text(" ",strip=True) if so.title else ""
    body=norm(title+" "+so.get_text(" ",strip=True)[:50000])
    name_tokens=tokens(row.get("Bedrijfsnaam",""))
    hit=sum(t in body for t in name_tokens)
    domain_hit=sum(t in norm(host(final or c["url"])) for t in name_tokens)
    siren=re.sub(r"\D","",str(row.get("SIREN","")))
    siren_hit=bool(siren and re.search(r"(?<!\d)"+re.escape(siren)+r"(?!\d)",body))
    city=norm(row.get("Gemeente",""))
    city_hit=bool(city and any(t in body for t in city.split() if len(t)>3))
    estate=[x for x in ESTATE if norm(x) in body]
    # One clear estate-agency signal is enough when company identity is strong.
    identity=siren_hit or hit>=2 or (hit>=1 and city_hit)
    verified=identity and len(estate)>=1 and (city_hit or hit>=2 or siren_hit)
    score=hit*5+domain_hit*7+int(siren_hit)*15+int(city_hit)*3+len(estate)*3
    return {**c,"Final URL":final or c["url"],"Score":score,"Verified":verified,"Reason":";".join((["SIREN"] if siren_hit else [])+(["company name"] if hit>=2 else [])+(["domain match"] if domain_hit else [])+(["city"] if city_hit else [])+(["estate content"] if estate else [])),"Title":title}

_nominatim_last = 0.0
def osm_website_candidates(row):
    """Second discovery route: public OSM business listings, throttled to Nominatim's 1 req/sec policy."""
    global _nominatim_last
    company=str(row.get("Bedrijfsnaam","")).strip()
    city=str(row.get("Gemeente","")).strip()
    pc=str(row.get("Postcode","")).strip()
    if not company:return []
    wait=max(0.0,1.1-(time.monotonic()-_nominatim_last))
    if wait:time.sleep(wait)
    q=" ".join(x for x in (company,city,pc,"France") if x)
    try:
        r=S.get("https://nominatim.openstreetmap.org/search",params={
            "q":q,"format":"jsonv2","addressdetails":1,"extratags":1,
            "namedetails":1,"limit":5,"countrycodes":"fr"
        },timeout=10)
        _nominatim_last=time.monotonic()
        r.raise_for_status()
        out=[]
        for item in r.json():
            tags=item.get("extratags") or {}
            names=" ".join([str(item.get("name",""))]+[str(v) for v in (item.get("namedetails") or {}).values()])
            name_tokens=tokens(company)
            hits=sum(t in norm(names) for t in name_tokens)
            address=item.get("address") or {}
            loc=norm(" ".join(str(address.get(k,"")) for k in ("city","town","village","municipality","county","postcode")))
            city_hit=bool(city and any(t in loc for t in norm(city).split() if len(t)>3))
            pc_hit=bool(pc and pc in loc)
            estate_tag=(tags.get("office")=="estate_agent" or tags.get("shop")=="estate_agent")
            if not (estate_tag or hits>=2 or (hits>=1 and (city_hit or pc_hit))):continue
            website=clean_url(tags.get("website") or tags.get("contact:website") or tags.get("url") or "")
            if not website or blocked(website):continue
            out.append({"url":website,"title":names,"engine":"openstreetmap_nominatim",
                        "query":q,"osm_type":item.get("osm_type",""),
                        "osm_id":item.get("osm_id",""),"osm_office":tags.get("office",""),
                        "osm_shop":tags.get("shop",""),"osm_name_hits":hits,
                        "osm_city_match":city_hit,"osm_postcode_match":pc_hit})
        return out
    except Exception as e:
        print("OSM_NOMINATIM "+type(e).__name__+" "+company[:50],flush=True)
        return []

def discover(row):
    siren=str(row.get("SIREN",""))
    candidates=[]
    known=KNOWN_DOMAINS.get(siren)
    supplied=clean_url(row.get("Website",""))
    for u,src in [(known,"verified_regression_fixture"),(supplied,"source_csv")]:
        if u and not blocked(u):candidates.append({"url":u,"title":"","engine":src,"query":src})
    company=str(row.get("Bedrijfsnaam","")).strip()
    city=str(row.get("Gemeente","")).strip()
    pc=str(row.get("Postcode","")).strip()
    address=str(row.get("Adresse","") or row.get("address","")).strip()
    # Three high-intent queries instead of eight broad queries per company.
    queries=[f'"{company}" "{city}" agence immobiliere site officiel contact',
             f'"{company}" {siren} immobilier contact',
             f'"{company}" "contact@" OR "accueil@" OR "info@" OR "agence@"']
    for q in queries:
        candidates.extend(extract_search_links(q));time.sleep(.2)
    # Independent route to an agency's own domain via public OSM place listings.
    candidates.extend(osm_website_candidates(row))
    unique={}
    for c in candidates:
        h=host(c["url"])
        if h:
            if h not in unique:unique[h]=c
            else:
                unique[h]["engine"]+=","+c["engine"]
                for key in ("osm_type","osm_id","osm_office","osm_shop","osm_name_hits","osm_city_match","osm_postcode_match"):
                    if key in c:unique[h][key]=c[key]
    scored=[score_site(row,c) for c in unique.values()]
    scored.sort(key=lambda x:(x["Verified"],x["Score"]),reverse=True)
    best=next((x for x in scored if x["Verified"]),None)
    return best["Final URL"] if best else "",scored

def emails_on_site(row,website):
    """Return only published generic office inboxes; never infer or collect personal mailboxes."""
    if not website:return []
    root,so=fetch_page(website)
    if so is None:return []
    urls=[root or website]
    for a in so.find_all("a",href=True):
        label=norm(a.get_text(" ",strip=True)+" "+a["href"])
        if any(k in label for k in ("contact","equipe","agence","mentions legales","coordonnees","nous joindre")):
            u=urljoin(root or website,a["href"])
            if host(u)==host(root or website) and u not in urls:urls.append(u)
    found={}
    for u in urls[:10]:
        _,p=fetch_page(u)
        if p is None:continue
        txt=p.get_text(" ",strip=True)
        emails=[]
        for a in p.select('a[href^="mailto:"]'):
            em=a["href"][7:].split("?")[0].strip().lower()
            if EMAIL_RE.fullmatch(em):emails.append(em)
        emails.extend(em.lower() for em in EMAIL_RE.findall(txt))
        for em in emails:
            local,domain=em.split("@",1)
            local_norm=re.sub(r"[^a-z0-9]+",".",local.lower()).strip(".")
            parts=set(local_norm.split("."))
            if not (local_norm in GENERIC or parts & GENERIC):continue
            if domain!=host(root or website) and domain not in FREE:continue
            if any(x in local for x in ("noreply","no-reply","privacy","abuse","postmaster")):continue
            found.setdefault(em,[]).append(u)
    return [{"SIREN":row.get("SIREN",""),"Bedrijfsnaam":row.get("Bedrijfsnaam",""),
             "Email":em,"Type":"ALGEMEEN_VERIFIE","Website":root or website,
             "Source URL":sources[0]} for em,sources in found.items()]

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",required=True);p.add_argument("--output-dir",default="cci_v10_results")
    p.add_argument("--max-companies",type=int,default=500);p.add_argument("--offset",type=int,default=0)
    a=p.parse_args()
    files=sorted(glob.glob(a.input))
    frames=[pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files]
    df=pd.concat(frames,ignore_index=True)
    df=df[df["SIREN"].astype(str).str.fullmatch(r"\d{9}") & df["Bedrijfsnaam"].astype(str).str.strip().ne("")]
    df=df.drop_duplicates("SIREN",keep="first")
    if a.offset < 0: raise ValueError("--offset must be >= 0")
    selected=df.iloc[a.offset:a.offset+a.max_companies].copy()
    os.makedirs(a.output_dir,exist_ok=True)
    company_rows=[];api_rows=[];candidate_rows=[];email_rows=[];crm_rows=[]
    def save_checkpoint():
        # Atomic per-company checkpoint: if GitHub stops the job, completed
        # records remain available for the artifact upload step.
        outputs=[("01_bedrijven.csv",company_rows),("02_officiele_bedrijfsgegevens.csv",api_rows),
                 ("03_website_kandidaten.csv",candidate_rows),("04_emails.csv",email_rows),("05_crm_updates.csv",crm_rows)]
        for filename,data in outputs:
            target=os.path.join(a.output_dir,filename)
            temp=target+".tmp"
            pd.DataFrame(data).to_csv(temp,sep=";",index=False,encoding="utf-8-sig")
            os.replace(temp,target)
    print(f"V12 START input_rows={sum(len(x) for x in frames)} unique_siren={len(df)} offset={a.offset} selected={len(selected)}",flush=True)
    for i,(_,row) in enumerate(selected.iterrows(),1):
        item,api_status=api_company(row)
        api_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"API status":api_status,**api_fields(item)})
        kind=agency_type(item)
        if kind.startswith("EXCLURE"):
            company_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"Gemeente":row.get("Gemeente",""),"Persoon":row.get("Persoon",""),"API status":api_status,"Type organisme":kind,"Website":"","Websites geverifieerd":0,"E-mails":0,"Status":"EXCLUDED_NOT_CONFIRMED_AS_AGENCY"})
            crm_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"API status":api_status,**api_fields(item),"Type organisme":kind,"Website":"","Website status":"NIET VAN TOEPASSING - GEEN MAKELAAR","E-mail algemeen (geverifieerd)":"","E-mail status":"NIET VAN TOEPASSING - GEEN MAKELAAR","Bron e-mail":"","Verificatie bedrijfsactiviteit":"GEEN MAKELAAR VOLGENS NAF","CRM status":"UITGESLOTEN - GEEN MAKELAAR VOLGENS NAF"})
            save_checkpoint()
            print(f"V12 {i}/{len(selected)} {row['SIREN']} api={api_status} naf={kind} excluded CHECKPOINT_SAVED",flush=True)
            continue
        website,sites=discover(row)
        candidate_rows.extend([{ "SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],**x} for x in sites])
        found=emails_on_site(row,website)
        email_rows.extend(found)
        company_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"Gemeente":row.get("Gemeente",""),"Persoon":row.get("Persoon",""),"API status":api_status,"Type organisme":kind,"Website":website,"Websites geverifieerd":sum(bool(x["Verified"]) for x in sites),"E-mails":len(found),"Status":"WEBSITE+EMAIL" if found else ("WEBSITE" if website else "API_ONLY" if item else "UNRESOLVED")})
        crm_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"API status":api_status,**api_fields(item),"Type organisme":kind,"Website":website,"Website status":"GEVERIFIEERD" if website else "NOG NIET GEVONDEN","E-mail algemeen (geverifieerd)":"; ".join(sorted({x["Email"] for x in found})),"E-mail status":"GEVERIFIEERD" if found else "NOG GEEN GEVONDEN","Bron e-mail":"; ".join(sorted({x["Source URL"] for x in found})),"Verificatie bedrijfsactiviteit":"MAKELAAR BEVESTIGD" if kind=="AGENCE_TRANSACTION" else "VASTGOEDBEHEER - APART TE BEOORDELEN","CRM status":"KLAAR VOOR CONTACT" if found and kind=="AGENCE_TRANSACTION" else ("MAKELAAR BEVESTIGD - EMAIL NOG ZOEKEN" if kind=="AGENCE_TRANSACTION" else "VASTGOEDBEHEER - APART TE BEOORDELEN")})
        save_checkpoint()
        print(f"V12 {i}/{len(selected)} {row['SIREN']} api={api_status} candidates={len(sites)} website={website or '-'} emails={len(found)} CHECKPOINT_SAVED",flush=True)
        time.sleep(.1)
    print("V12 SUMMARY companies=%d api_confirmed=%d websites=%d emails=%d"%(len(company_rows),sum(x["API status"]=="SIREN_EXACT" for x in api_rows),sum(bool(x["Website"]) for x in company_rows),len(email_rows)),flush=True)
if __name__=="__main__":main()
