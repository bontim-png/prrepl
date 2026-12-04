#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""One-row-per-agency email enrichment: named personal email first, generic fallback second.
Pandas string columns are written as text to keep CSV schema stable."""
import argparse, glob, json, os, re, sqlite3, time
from datetime import datetime, timezone
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser
import pandas as pd
import requests
from bs4 import BeautifulSoup

EMAIL = re.compile(r"(?i)(?<![\w.+%-])[A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?(?:\.[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?)+")
PHONE = re.compile(r"(?<!\w)(?:\+33|0)[1-9](?:[ .-]?\d{2}){4}(?!\w)")
GENERIC = {"contact","accueil","agence","info","bonjour","direction","commercial","transaction","location","gestion","administratif","secretariat","office"}
EXCLUDE = ("noreply","no-reply","newsletter","privacy","dpo","rgpd","webmaster","abuse","postmaster","recrutement","jobs","careers")
SKIP = ("facebook.com","linkedin.com","instagram.com","societe.com","pappers.fr","pagesjaunes.fr","fnaim.fr")
WORDS = ("contact","equipe","équipe","team","about","a-propos","agence","mentions-legales","legal","direction","dirigeant")
ALIASES = {
 "website":["Website","Site web","Site internet","URL","url_site","site"],
 "company":["Bedrijfsnaam","Dénomination","Denomination","Entreprise","Raison sociale","Nom entreprise","Company","Agence"],
 "first":["Persoon","Contact prénom","Prénom","Prenom","First name"],
 "last":["Contact nom","Nom contact","Last name"],
 "directors":["Dirigeants (noms + ID CCI)","Dirigeants (noms)","Dirigeant(s) CCI","Dirigeant","Nom(s) dirigeant CCI","Nom dirigeant","Directeur agence"],
 "city":["Gemeente","Commune","Ville","City"],
 "postcode":["Postcode","Code postal","CP"]}
S=requests.Session()
S.headers["User-Agent"]="CCI-Agency-Contact-Research/1.0 (public business contact pages)"
ROBOTS={}

def ncol(s):
    s=str(s).lower()
    for a,b in (("é","e"),("è","e"),("ê","e"),("à","a"),("ç","c"),("ù","u"),("ô","o")): s=s.replace(a,b)
    return re.sub("[^a-z0-9]","",s)

def findcol(cols,key):
    d={ncol(c):c for c in cols}
    for a in ALIASES[key]:
        if ncol(a) in d: return d[ncol(a)]
    return None

def cleanurl(v):
    v=str(v or "").strip()
    if not v: return ""
    if v.startswith(("http://","https://")): return v
    return "https://"+v if " " not in v and "." in v else ""

def discover(company,city,pc):
    key=os.getenv("SERPER_API_KEY","").strip()
    if not key or not company: return ""
    try:
        r=S.post("https://google.serper.dev/search",headers={"X-API-KEY":key,"Content-Type":"application/json"},
          json={"q":" ".join(x for x in [company,city,pc,"agence immobilière site officiel"] if x),"gl":"fr","hl":"fr","num":5},timeout=25)
        r.raise_for_status()
        for x in r.json().get("organic",[]):
            u=x.get("link",""); host=urlparse(u).netloc.lower()
            if u.startswith("http") and not any(z in host for z in SKIP): return u
    except Exception as e: print("Website search warning:",company,e)
    return ""

def same(a,b):
    x=urlparse(a).netloc.lower().removeprefix("www."); y=urlparse(b).netloc.lower().removeprefix("www.")
    return bool(x and y and (x==y or x.endswith("."+y) or y.endswith("."+x)))

def canfetch(base,target):
    p=urlparse(base); origin=p.scheme+"://"+p.netloc
    if origin not in ROBOTS:
        try:
            r=S.get(origin+"/robots.txt",timeout=8)
            if r.status_code in (404,410): ROBOTS[origin]=None
            elif r.status_code in (401,403): ROBOTS[origin]="DENY"
            elif r.ok:
                rp=RobotFileParser(); rp.parse(r.text.splitlines()); ROBOTS[origin]=rp
            else: ROBOTS[origin]="HOME"
        except Exception: ROBOTS[origin]="HOME"
    rule=ROBOTS[origin]
    if rule is None: return True
    if rule=="DENY": return False
    if rule=="HOME": return target.rstrip("/") == base.rstrip("/")
    return rule.can_fetch(S.headers["User-Agent"],target)

def getpage(u):
    try:
        r=S.get(u,timeout=18,allow_redirects=True)
        if r.status_code in (403,429,503): return None,"blocked_"+str(r.status_code)
        r.raise_for_status()
        if "html" not in r.headers.get("Content-Type","").lower(): return None,"not_html"
        return r,"ok"
    except requests.RequestException as e: return None,"fetch_error_"+type(e).__name__

def extract(html,u):
    soup=BeautifulSoup(html,"html.parser"); txt=soup.get_text(" ",strip=True); emails=set(EMAIL.findall(txt)); links=[]
    for a in soup.select('a[href^="mailto:"]'): emails.update(EMAIL.findall(a.get("href","").split(":",1)[-1].split("?",1)[0]))
    for tag in soup.find_all("script",attrs={"type":"application/ld+json"}): emails.update(EMAIL.findall(tag.get_text(" ",strip=True)))
    for a in soup.find_all("a",href=True):
        v=urljoin(u,a["href"].strip()); label=(a.get_text(" ",strip=True)+" "+a["href"]).lower()
        if v.startswith(("http://","https://")) and same(u,v) and any(w in label for w in WORDS): links.append(v.split("#",1)[0])
    phones=set(PHONE.findall(txt))
    phones.update(a.get("href","").split(":",1)[-1] for a in soup.select('a[href^="tel:"]'))
    return emails,list(dict.fromkeys(links)),phones

def crawl(site,maxpages,delay):
    site=cleanurl(site)
    if not site: return {"status":"no_website","emails":[],"phones":[],"pages":[],"final":""}
    r,status=getpage(site)
    if r is None:
        p=urlparse(site); alt=p._replace(netloc=(p.netloc[4:] if p.netloc.startswith("www.") else "www."+p.netloc)).geturl()
        r,status=getpage(alt)
    if r is None: return {"status":status,"emails":[],"phones":[],"pages":[],"final":""}
    final=r.url; todo=[final]; seen=set(); emails=[]; phones=set(); pages=[]
    while todo and len(seen)<maxpages:
        u=todo.pop(0)
        if u in seen or not same(final,u) or not canfetch(final,u): continue
        seen.add(u); page,_=getpage(u)
        if page is None: continue
        es,ls,ps=extract(page.text,page.url)
        emails.extend({"email":e.lower(),"source":page.url} for e in es); phones.update(ps); pages.append(page.url)
        for link in ls:
            if link not in seen and link not in todo and len(seen)+len(todo)<maxpages: todo.append(link)
        time.sleep(delay)
    return {"status":"ok" if pages else "no_public_pages","emails":emails,"phones":sorted(phones),"pages":pages,"final":final}

def contacts(first,last,directors):
    names=[]
    if first.strip() or last.strip(): names.append(" ".join(x for x in (first.strip(),last.strip()) if x))
    for x in re.split(r"[;|/\n]+",directors or ""):
        x=x.strip(" ,")
        if x and x not in names: names.append(x)
    return names

def classify(email,site,tokens):
    email=email.strip(".,;:()[]{}<>\"'").lower()
    if not EMAIL.fullmatch(email): return None
    local,domain=email.split("@",1)
    if any(x in local for x in EXCLUDE): return None
    own=same(site,"https://"+domain)
    matches=[t for t in tokens if re.sub("[^a-z]","",t) in re.sub("[^a-z]","",local)]
    if matches: return {"email":email,"type":"personnel_nominatif_publie","score":96 if own else 78,"why":"Naam contact matcht lokaal deel"}
    if local in GENERIC or any(local.startswith(x) for x in GENERIC):
        return {"email":email,"type":"generique_agence","score":90 if own else 68,"why":"Gepubliceerde algemene mailbox"}
    if own: return {"email":email,"type":"autre_email_domaine_agence","score":72,"why":"Ander gepubliceerd adres op eigen domein"}
    return {"email":email,"type":"email_tiers_a_verifier","score":35,"why":"Adres op afwijkend domein"}

def main():
    p=argparse.ArgumentParser(description="Personal email first, general agency email fallback")
    p.add_argument("--input",required=True,help="CSV/XLSX path or wildcard for multiple CSV parts")
    p.add_argument("--output",default="agences_emails_enrichies.csv")
    p.add_argument("--sheet"); p.add_argument("--limit",type=int,default=0); p.add_argument("--start-row",type=int,default=1)
    p.add_argument("--max-pages",type=int,default=10); p.add_argument("--delay",type=float,default=1.5); p.add_argument("--cache",default="cci_email_cache.sqlite")
    a=p.parse_args()
    input_files=sorted(glob.glob(a.input))
    if not input_files and os.path.isfile(a.input): input_files=[a.input]
    if not input_files: raise FileNotFoundError("Geen invoerbestanden gevonden: "+a.input)
    frames=[]
    for filename in input_files:
        ext=os.path.splitext(filename)[1].lower()
        if ext==".csv":
            part=pd.read_csv(filename,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False)
        elif ext in (".xlsx",".xls"):
            xls=pd.ExcelFile(filename); sheet=a.sheet or xls.sheet_names[0]
            part=pd.read_excel(filename,sheet_name=sheet,dtype=str).fillna("")
        else: raise ValueError("Niet-ondersteund bestandstype: "+filename)
        print("Ingelezen: {} ({} regels)".format(filename,len(part)))
        frames.append(part)
    df=pd.concat(frames,ignore_index=True).fillna("")
    print("Totaal: {} regels uit {} bestand(en)".format(len(df),len(input_files)))
    cols={k:findcol(df.columns,k) for k in ALIASES}
    outs=["Auto - contactpersonen te zoeken","Auto - website kandidaat","Auto - persoonlijk e-mail","Auto - algemeen e-mail","Auto - gekozen e-mail",
      "Auto - e-mailtype gekozen","Auto - prioriteit/status","Auto - score","Auto - bron e-mail","Auto - alle gepubliceerde e-mails",
      "Auto - telefoons","Auto - crawl status","Auto - pagina's onderzocht","Auto - reden selectie","Auto - datum onderzoek"]
    for c in outs:
        if c not in df.columns: df[c]=""
    db=sqlite3.connect(a.cache); db.execute("CREATE TABLE IF NOT EXISTS cache(domain TEXT PRIMARY KEY,payload TEXT NOT NULL,updated TEXT NOT NULL)")
    start=max(0,a.start_row-1); end=len(df) if a.limit<=0 else min(len(df),start+a.limit)
    for i in range(start,end):
        row=df.iloc[i]; val=lambda k:str(row.get(cols[k],"") or "") if cols[k] else ""
        company,city,pc=val("company"),val("city"),val("postcode")
        people=contacts(val("first"),val("last"),val("directors"))
        tokens=[]
        for person in people:
            tokens += [t for t in re.findall(r"[A-Za-zÀ-ÿ'-]+",person.lower()) if len(t)>=3]
        tokens=list(dict.fromkeys(tokens))
        df.at[i,"Auto - contactpersonen te zoeken"]="; ".join(people)
        site=cleanurl(val("website")) or discover(company,city,pc); df.at[i,"Auto - website kandidaat"]=site
        if not site:
            df.at[i,"Auto - prioriteit/status"]="WEBSITE_NIET_GEVONDEN"; df.at[i,"Auto - crawl status"]="no_website"; continue
        domain=urlparse(site).netloc.lower(); cached=db.execute("SELECT payload FROM cache WHERE domain=?",(domain,)).fetchone()
        result=json.loads(cached[0]) if cached else crawl(site,a.max_pages,a.delay)
        if not cached:
            db.execute("INSERT OR REPLACE INTO cache VALUES(?,?,?)",(domain,json.dumps(result,ensure_ascii=False),datetime.now(timezone.utc).isoformat())); db.commit()
        ranked=[]
        for item in result["emails"]:
            c=classify(item["email"],result.get("final") or site,tokens)
            if c: c["source"]=item["source"]; ranked.append(c)
        unique={}
        for c in ranked:
            if c["email"] not in unique or c["score"]>unique[c["email"]]["score"]: unique[c["email"]]=c
        ranked=sorted(unique.values(),key=lambda x:x["score"],reverse=True)
        personal=next((x for x in ranked if x["type"]=="personnel_nominatif_publie"),None)
        general=next((x for x in ranked if x["type"]=="generique_agence"),None)
        other=next((x for x in ranked if x["type"]=="autre_email_domaine_agence"),None)
        chosen=personal or general or other
        df.at[i,"Auto - persoonlijk e-mail"]=personal["email"] if personal else ""
        df.at[i,"Auto - algemeen e-mail"]=general["email"] if general else ""
        df.at[i,"Auto - gekozen e-mail"]=chosen["email"] if chosen else ""
        df.at[i,"Auto - e-mailtype gekozen"]=chosen["type"] if chosen else "non_trouve"
        df.at[i,"Auto - prioriteit/status"]="PERSOONLIJK_GEVONDEN" if personal else "ALGEMEEN_FALLBACK" if general else "ANDER_EMAIL_CONTROLEREN" if other else "GEEN_EMAIL_GEVONDEN"
        df.at[i,"Auto - score"]=str(chosen["score"]) if chosen else ""; df.at[i,"Auto - bron e-mail"]=chosen["source"] if chosen else ""
        df.at[i,"Auto - alle gepubliceerde e-mails"]=" | ".join(x["email"] for x in ranked)
        df.at[i,"Auto - telefoons"]=" | ".join(result["phones"]); df.at[i,"Auto - crawl status"]=result["status"]
        df.at[i,"Auto - pagina's onderzocht"]=" | ".join(result["pages"]); df.at[i,"Auto - reden selectie"]=chosen["why"] if chosen else "Geen passend publiek e-mailadres op onderzochte pagina's"
        df.at[i,"Auto - datum onderzoek"]=datetime.now().strftime("%Y-%m-%d %H:%M")
        print(f"[{i+1}/{len(df)}] {company}: {df.at[i,'Auto - prioriteit/status']}")
        if (i-start+1)%25==0:
            if a.output.lower().endswith(".csv"): df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig")
            else: df.to_excel(a.output,index=False,sheet_name="Prospects")
    if a.output.lower().endswith(".csv"): df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig")
    else: df.to_excel(a.output,index=False,sheet_name="Prospects")
    db.close(); print("Klaar:",a.output)

if __name__=="__main__": main()
