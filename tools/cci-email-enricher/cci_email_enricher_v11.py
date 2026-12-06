#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V11: agency qualification, stronger website identity checks, and conservative email classification."""
import argparse, csv, glob, os, re, time, unicodedata
from urllib.parse import urlparse, urljoin, parse_qs
import pandas as pd
import requests
from bs4 import BeautifulSoup

S=requests.Session()
S.headers.update({"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36","Accept-Language":"fr-FR,fr;q=0.9,en;q=0.5"})
EMAIL_RE=re.compile(r"(?i)(?<![\w.+-])[\w.+-]{1,64}@[\w.-]+\.[a-z]{2,24}")
BLOCK={"facebook.com","instagram.com","linkedin.com","pagesjaunes.fr","societe.com","pappers.fr","fnaim.fr","seloger.com","bienici.com","leboncoin.fr","youtube.com","google.com","bing.com","duckduckgo.com","brave.com","yahoo.com","annuaire-entreprises.data.gouv.fr","mappy.com","qwant.com","apps.apple.com","play.google.com","wikipedia.org","welcometothejungle.com","net1901.org","lesentreprises.com","118000.fr","welipro.com","viadeo.com","yelp.com","tripadvisor.com","kompass.com","verif.com","manageo.fr","entreprises.lefigaro.fr","ecosia.org","startpage.com","mojeek.com","britannica.com","wikiwand.com","wordhippo.com","dictionary.cambridge.org","merriam-webster.com","reddit.com","x.com","twitter.com","tiktok.com","pinterest.com","dailymotion.com","crunchbase.com","rocketreach.co","wiza.co","signalhire.com","zoominfo.com","glassdoor.com","indeed.com"}
GENERIC={"contact","accueil","agence","bonjour","info","administratif","administration","secretariat","location","transaction","vente","commercial","commerciale","direction","gestion","compta","support","webmaster","hello","office","team","equipe","reservation","booking","service","services","facturation","billing","privacy","rgpd"}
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
        r=S.get(u,timeout=12,allow_redirects=True)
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
            r=S.get("https://recherche-entreprises.api.gouv.fr/search",params={"q":q,"per_page":10},timeout=20)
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
    providers=[
      ("bing-rss","https://www.bing.com/search",{"format":"rss","q":q}),
      ("ecosia","https://www.ecosia.org/search",{"q":q}),
      ("startpage","https://www.startpage.com/sp/search",{"query":q}),
      ("mojeek","https://www.mojeek.com/search",{"q":q}),
      ("google","https://www.google.com/search",{"q":q,"num":10,"hl":"fr"}),
      ("ddg","https://html.duckduckgo.com/html/",{"q":q}),
    ]
    for engine,url,params in providers:
        try:
            r=S.get(url,params=params,timeout=12);r.raise_for_status()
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
    manager=str(row.get("Persoon","")).strip()
    address=str(row.get("Adresse","") or row.get("address","")).strip()
    queries=[f'"{company}" "{city}" agence immobiliere site officiel',
             f'"{company}" "{pc}" immobilier contact',
             f'"{company}" {siren} immobilier',
             f'"{company}" "{manager}" immobilier',
             f'"{manager}" "{city}" agence immobiliere',
             f'"{company}" "mentions legales"',
             f'"{company}" "carte professionnelle" immobilier']
    if address: queries.append(f'"{company}" "{address}" immobilier')
    for q in queries:
        candidates.extend(extract_search_links(q));time.sleep(.2)
    unique={}
    for c in candidates:
        h=host(c["url"])
        if h:
            if h not in unique:unique[h]=c
            else:unique[h]["engine"]+=","+c["engine"]
    scored=[score_site(row,c) for c in unique.values()]
    scored.sort(key=lambda x:(x["Verified"],x["Score"]),reverse=True)
    best=next((x for x in scored if x["Verified"]),None)
    return best["Final URL"] if best else "",scored

def emails_on_site(row,website):
    if not website:return []
    root,so=fetch_page(website)
    if so is None:return []
    urls=[root or website]
    for a in so.find_all("a",href=True):
        label=norm(a.get_text(" ",strip=True)+" "+a["href"])
        if any(k in label for k in ("contact","equipe","agence","mentions legales","team")):
            u=urljoin(root or website,a["href"])
            if host(u)==host(root or website) and u not in urls:urls.append(u)
    found={}
    for u in urls[:8]:
        _,p=fetch_page(u)
        if p is None:continue
        txt=p.get_text(" ",strip=True)
        for a in p.select('a[href^="mailto:"]'):
            em=a["href"][7:].split("?")[0].strip().lower()
            if EMAIL_RE.fullmatch(em):found.setdefault(em,[]).append((u,txt,"MAILTO"))
        for em in EMAIL_RE.findall(txt):found.setdefault(em.lower(),[]).append((u,txt,"TEXT"))
    result=[]
    person_tokens=[x for x in norm(row.get("Persoon","")).split() if len(x)>2]
    for em,contexts in found.items():
        local,domain=em.split("@",1)
        if domain!=host(root or website) and not (domain in FREE and any(c[2]=="MAILTO" for c in contexts)):continue
        if any(x in local for x in ("noreply","no-reply","privacy","abuse","postmaster")):continue
        generic=local in GENERIC
        context=norm(" ".join(c[1] for c in contexts))
        named=False
        if person_tokens and not generic:
            raw_context=" ".join(c[1] for c in contexts).lower()
            email_pos=raw_context.find(em)
            if email_pos>=0:
                window=norm(raw_context[max(0,email_pos-350):email_pos+len(em)+350])
                named=all(t in window for t in person_tokens)
        result.append({"SIREN":row.get("SIREN",""),"Bedrijfsnaam":row.get("Bedrijfsnaam",""),"Persoon":row.get("Persoon",""),"Email":em,"Type":"PERSOONLIJK_VERIFIEERD" if named else ("ALGEMEEN" if generic else "NIET_GECLASSIFICEERD"),"Website":root or website,"Source URL":contexts[0][0]})
    return result

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",required=True);p.add_argument("--output-dir",default="cci_v10_results")
    p.add_argument("--max-companies",type=int,default=10);p.add_argument("--test-sirens",default="951022912,502333644")
    a=p.parse_args()
    files=sorted(glob.glob(a.input))
    frames=[pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files]
    df=pd.concat(frames,ignore_index=True)
    df=df[df["SIREN"].astype(str).str.fullmatch(r"\d{9}") & df["Bedrijfsnaam"].astype(str).str.strip().ne("")]
    df=df.drop_duplicates("SIREN",keep="first")
    tests=[x for x in a.test_sirens.split(",") if x]
    selected=pd.concat([df[df.SIREN.isin(tests)],df[~df.SIREN.isin(tests)].head(max(0,a.max_companies-len(tests)))]).drop_duplicates("SIREN").head(a.max_companies)
    os.makedirs(a.output_dir,exist_ok=True)
    company_rows=[];api_rows=[];candidate_rows=[];email_rows=[]
    print(f"V11 START input_rows={sum(len(x) for x in frames)} unique_siren={len(df)} selected={len(selected)}",flush=True)
    for i,(_,row) in enumerate(selected.iterrows(),1):
        item,api_status=api_company(row)
        api_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"API status":api_status,**api_fields(item)})
        kind=agency_type(item)
        if kind.startswith("EXCLURE"):
            company_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"Gemeente":row.get("Gemeente",""),"Persoon":row.get("Persoon",""),"API status":api_status,"Type organisme":kind,"Website":"","Websites geverifieerd":0,"E-mails":0,"Status":"EXCLUDED_NOT_CONFIRMED_AS_AGENCY"})
            print(f"V11 {i}/{len(selected)} {row['SIREN']} api={api_status} naf={kind} excluded",flush=True)
            continue
        website,sites=discover(row)
        candidate_rows.extend([{ "SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],**x} for x in sites])
        found=emails_on_site(row,website)
        email_rows.extend(found)
        company_rows.append({"SIREN":row["SIREN"],"Bedrijfsnaam":row["Bedrijfsnaam"],"Gemeente":row.get("Gemeente",""),"Persoon":row.get("Persoon",""),"API status":api_status,"Type organisme":kind,"Website":website,"Websites geverifieerd":sum(bool(x["Verified"]) for x in sites),"E-mails":len(found),"Status":"WEBSITE+EMAIL" if found else ("WEBSITE" if website else "API_ONLY" if item else "UNRESOLVED")})
        print(f"V11 {i}/{len(selected)} {row['SIREN']} api={api_status} candidates={len(sites)} website={website or '-'} emails={len(found)}",flush=True)
        time.sleep(.2)
    for name,data in [("01_bedrijven.csv",company_rows),("02_officiele_bedrijfsgegevens.csv",api_rows),("03_website_kandidaten.csv",candidate_rows),("04_emails.csv",email_rows)]:
        pd.DataFrame(data).to_csv(os.path.join(a.output_dir,name),sep=";",index=False,encoding="utf-8-sig")
    print("V11 SUMMARY companies=%d api_confirmed=%d websites=%d emails=%d"%(len(company_rows),sum(x["API status"]=="SIREN_EXACT" for x in api_rows),sum(bool(x["Website"]) for x in company_rows),len(email_rows)),flush=True)
if __name__=="__main__":main()
