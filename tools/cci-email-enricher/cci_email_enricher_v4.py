#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI enrichment V4: multi-source search, directory-to-official-site bridge, public contact crawl."""
import argparse,csv,glob,json,random,re,sqlite3,time
from datetime import datetime,timezone
from urllib.parse import urlparse,urljoin,quote_plus,parse_qs,urlsplit
import xml.etree.ElementTree as ET
import requests,pandas as pd
from bs4 import BeautifulSoup
from urllib.robotparser import RobotFileParser

EMAIL_RE=re.compile(r"(?i)\b[A-Z0-9.!#$%&'*+/=?^_{|}~-]+@[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?(?:\.[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?)+\b")
PHONE_RE=re.compile(r"(?<!\d)(?:\+33|0)[ .-]?[1-9](?:[ .-]?\d{2}){4}(?!\d)")
S=requests.Session()
S.headers.update({"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36","Accept-Language":"fr-FR,fr;q=0.9,en;q=0.6","Accept":"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"})
ROBOTS={}
SOURCES=("bing_rss","google_html","mojeek_html")
DIRECTORIES=("le-site-de.com","kompass.com","flatway.fr","immoplanete.fr","pappers.fr","societe.com","verif.com","annuaire-entreprises.data.gouv.fr","agenceimmo-france.fr","pagesjaunes.fr","fnaim.fr")
BLOCKED=("facebook.com","instagram.com","linkedin.com","youtube.com","tiktok.com","wikipedia.org","societe.com","pappers.fr","verif.com","pagesjaunes.fr","fnaim.fr","seloger.com","bienici.com","leboncoin.fr")
COMMON={"agence","agences","immobilier","immobiliere","immobilieres","immobiliers","sarl","sas","sasu","eurl","entreprise","groupe","france","societe","cabinet","transaction","gestion","services","conseil","conseils","patrimoine"}

def norm(v): return re.sub(r"\s+"," ",str(v or "")).strip()
def clean_url(v):
    v=norm(v)
    if not v:return ""
    if not v.startswith(("http://","https://")):v="https://"+v
    p=urlparse(v)
    return v if p.netloc and "." in p.netloc else ""
def host(url): return urlparse(url).netloc.lower().removeprefix("www.")
def is_blocked(h): return any(h==x or h.endswith("."+x) for x in BLOCKED)
def same_domain(a,b):
    x,y=host(a),host(b)
    return bool(x and y and (x==y or x.endswith("."+y) or y.endswith("."+x)))
def get(url,params=None,timeout=18):
    r=S.get(url,params=params,timeout=min(timeout,10),allow_redirects=True);r.raise_for_status();return r
def parse_rss(content):
    out=[]
    try:
        root=ET.fromstring(content)
        for it in root.findall(".//item"):
            u=norm(it.findtext("link"))
            if u:out.append({"url":u,"title":norm(it.findtext("title")),"snippet":BeautifulSoup(norm(it.findtext("description")),"html.parser").get_text(" ",strip=True)})
    except ET.ParseError:pass
    return out
def unwrap(u):
    if u.startswith("//"):u="https:"+u
    p=urlsplit(u)
    if p.path=="/url" and (not p.netloc or p.netloc.endswith("google.com")):return parse_qs(p.query).get("q",parse_qs(p.query).get("url",[""]))[0]
    if "duckduckgo.com" in p.netloc and p.path.startswith("/l/"):return parse_qs(p.query).get("uddg",[""])[0]
    return u
def parse_html(html,source):
    soup=BeautifulSoup(html,"html.parser")
    selectors={"google_html":["div.MjjYud a","div.g a","a"],"mojeek_html":[".results-standard a.ob",".results a","a"],"ddg_html":["a.result__a","a"],"yahoo_rss":["h3 a","a"]}.get(source,["a"])
    out=[];seen=set()
    for sel in selectors:
        for a in soup.select(sel):
            u=unwrap(a.get("href",""));t=norm(a.get_text(" ",strip=True));h=host(u)
            if not t or len(t)<4 or not u.startswith(("http://","https://")) or not h or is_blocked(h) or h in seen:continue
            if any(x in h for x in ("google.com","bing.com","yahoo.com","mojeek.com","duckduckgo.com")):continue
            seen.add(h);out.append({"url":u,"title":t,"snippet":""})
        if out and sel!="a":break
    return out[:30]
def search_one(q,src):
    if src=="bing_rss":return parse_rss(get("https://www.bing.com/search",{"q":q,"format":"rss","setlang":"fr"}).text)
    if src=="yahoo_rss":
        r=get("https://search.yahoo.com/rss",{"p":q});return parse_rss(r.text) or parse_html(r.text,src)
    if src=="google_html":return parse_html(get("https://www.google.com/search",{"q":q,"num":10,"gbv":1,"hl":"fr"}).text,src)
    if src=="mojeek_html":return parse_html(get("https://www.mojeek.com/search",{"q":q}).text,src)
    if src=="ddg_html":return parse_html(get("https://html.duckduckgo.com/html/",{"q":q}).text,src)
    return []
def registry(siren):
    if not re.fullmatch(r"\d{9}",norm(siren)):return {}
    try:
        j=get("https://recherche-entreprises.api.gouv.fr/search",{"q":siren,"per_page":10},20).json()
        x=next((x for x in j.get("results",[]) if str(x.get("siren",""))==siren),None)
        if not x:return {"status":"not_found"}
        z=x.get("siege") or {}
        return {"status":x.get("etat_administratif",""),"name":x.get("nom_complet") or x.get("nom_raison_sociale") or "","naf":x.get("activite_principale") or "","address":" ".join(str(z.get(k,"")) for k in ("numero_voie","type_voie","libelle_voie","code_postal","libelle_commune")).strip()}
    except Exception as e:return {"status":"api_error","error":type(e).__name__}
def relevance(item,company,city,pc,siren,person):
    txt=(item.get("title","")+" "+item.get("snippet","")+" "+item.get("url","")).lower()
    toks=[t for t in re.findall(r"[a-z0-9]{3,}",company.lower()) if t not in COMMON]
    hits=sum(t in txt for t in set(toks));score=hits*4
    if siren and siren in txt:score+=12
    if pc and pc in txt:score+=4
    ct=[t for t in re.findall(r"[a-z0-9]{3,}",city.lower()) if t not in COMMON]
    if any(t in txt for t in ct):score+=2
    if person and any(t in txt for t in re.findall(r"[a-z0-9]{3,}",person.lower()) if t not in COMMON):score+=2
    if "immobilier" in txt or "agence immobili" in txt:score+=2
    return score,hits
def directory_bridge(url,company,city,pc,siren):
    found=[]
    try:
        r=get(url,timeout=15);s=BeautifulSoup(r.text,"html.parser");body=norm(s.get_text(" ",strip=True)).lower()
        toks=[t for t in re.findall(r"[a-z0-9]{3,}",company.lower()) if t not in COMMON]
        rel=sum(t in body for t in toks)+(3 if siren and siren in body else 0)+(2 if pc and pc in body else 0)
        if rel<1:return []
        published=set(EMAIL_RE.findall(body))
        for a in s.select('a[href^="mailto:"]'):
            published.update(EMAIL_RE.findall(a.get("href","").split(":",1)[-1].split("?",1)[0]))
        emails=sorted({x.lower() for x in published})
        for a in s.find_all("a",href=True):
            u=clean_url(urljoin(r.url,a["href"]));h=host(u);label=norm(a.get_text(" ",strip=True)).lower()
            if not u or h==host(r.url) or is_blocked(h) or any(h==d or h.endswith("."+d) for d in DIRECTORIES):continue
            if any(k in label for k in ("site internet","site web","website","visiter le site","internet")) or "carte_visite" in u.lower():
                found.append({"url":u,"title":label or company,"snippet":body[:900],"bridge":r.url,"directory_emails":emails})
        if not found and emails:
            found.append({"url":"","title":company,"snippet":body[:900],"bridge":r.url,"directory_emails":emails})
    except Exception:pass
    return found
def find_website(company,city,pc,siren,person,delay):
    queries=[f'"{company}" "{pc}" "{city}" agence immobilière',f'"{company}" "{siren}"']

    cand={};errs=[];stats={};directory_emails=set();directory_sources=set();seen_directories=set()
    for q in queries:
        for src in SOURCES:
            try:
                results=search_one(q,src);stats[src]=stats.get(src,0)+len(results)
                for it in results[:8]:
                    u=clean_url(it.get("url",""))
                    if not u:continue
                    h=host(u);sc,hits=relevance(it,company,city,pc,siren,person)
                    if any(h==d or h.endswith("."+d) for d in DIRECTORIES):
                        if u in seen_directories or len(seen_directories)>=2: continue
                        seen_directories.add(u)
                        for b in directory_bridge(u,company,city,pc,siren):
                            directory_emails.update(b.get("directory_emails",[]))
                            if b.get("directory_emails"):directory_sources.add(u)
                            bh=host(b["url"]);bs,bhcount=relevance(b,company,city,pc,siren,person)
                            if b.get("url") and (bhcount or (siren and siren in b["snippet"])):
                                cand[bh]={"website":b["url"],"score":max(sc,bs,6),"source":src+" via directory","bridge":u,"directory_emails":b.get("directory_emails",[])}
                            elif b.get("directory_emails"):
                                cand["email:"+host(u)]={"website":"","score":max(sc,6),"source":src+" directory email","bridge":u,"directory_emails":b["directory_emails"]}
                    elif not is_blocked(h) and (hits>=1 or (siren and siren in it.get("snippet",""))):
                        rec={"website":u,"score":sc,"source":src,"bridge":""}
                        if h not in cand or sc>cand[h]["score"]:cand[h]=rec
                time.sleep(delay)
            except Exception as e:errs.append(src+":"+type(e).__name__+":"+str(e)[:100])
        if cand and max(v["score"] for v in cand.values())>=12:break
    if not cand and directory_emails:cand["directory-email-only"]={"website":"","score":0,"source":"published directory email","bridge":next(iter(directory_sources),"")}
    if not cand:return {"website":"","score":0,"source":"NO_MATCH | "+";".join(errs[:8]),"bridge":"","providers":json.dumps(stats),"directory_emails":[],"directory_sources":[]}
    best=sorted(cand.values(),key=lambda x:(bool(x.get("website")),x["score"]),reverse=True)[0]
    best["directory_emails"]=sorted(directory_emails);best["directory_sources"]=sorted(directory_sources)
    return {**best,"providers":json.dumps(stats)}
def robots_ok(base,target):
    origin=urlparse(base).scheme+"://"+urlparse(base).netloc
    if origin not in ROBOTS:
        try:
            r=S.get(origin+"/robots.txt",timeout=8)
            if r.status_code in (404,410):ROBOTS[origin]=None
            elif r.status_code in (401,403):ROBOTS[origin]="DENY"
            elif r.ok:
                rp=RobotFileParser();rp.parse(r.text.splitlines());ROBOTS[origin]=rp
            else:ROBOTS[origin]="HOME"
        except Exception:ROBOTS[origin]="HOME"
    x=ROBOTS[origin]
    if x is None:return True
    if x=="DENY":return False
    if x=="HOME":return target.rstrip("/")==base.rstrip("/")
    return x.can_fetch(S.headers["User-Agent"],target)
def crawl(site,max_pages,delay):
    if not site:return {"status":"no_website","emails":[],"phones":[],"pages":[]}
    try:
        r=get(site,timeout=20)
        if "html" not in r.headers.get("Content-Type","").lower():return {"status":"not_html","emails":[],"phones":[],"pages":[]}
    except Exception as e:return {"status":"fetch_error_"+type(e).__name__,"emails":[],"phones":[],"pages":[]}
    base=r.url;queue=[base];seen=set();emails={};phones=set();pages=[]
    while queue and len(seen)<max_pages:
        u=queue.pop(0)
        if u in seen or not same_domain(base,u) or not robots_ok(base,u):continue
        seen.add(u)
        try:
            p=get(u,timeout=18)
            if "html" not in p.headers.get("Content-Type","").lower():continue
        except Exception:continue
        s=BeautifulSoup(p.text,"html.parser");txt=s.get_text(" ",strip=True);pages.append(p.url)
        es=set(EMAIL_RE.findall(txt))
        for a in s.select('a[href^="mailto:"]'):es.update(EMAIL_RE.findall(a.get("href","").split(":",1)[-1].split("?",1)[0]))
        for tag in s.find_all("script",attrs={"type":"application/ld+json"}):es.update(EMAIL_RE.findall(tag.get_text(" ",strip=True)))
        for e in es:emails.setdefault(e.lower(),p.url)
        phones.update(PHONE_RE.findall(txt))
        for a in s.find_all("a",href=True):
            target=urljoin(p.url,a["href"].strip()).split("#",1)[0];label=(a.get_text(" ",strip=True)+" "+a["href"]).lower()
            if same_domain(base,target) and any(k in label for k in ("contact","equipe","équipe","team","agence","mentions","legal","about","a-propos")) and target not in seen and target not in queue:queue.append(target)
        time.sleep(delay)
    return {"status":"ok" if pages else "no_public_pages","emails":[{"email":e,"source":u} for e,u in emails.items()],"phones":sorted(phones),"pages":pages}
def main():
    p=argparse.ArgumentParser();p.add_argument("--input",required=True);p.add_argument("--output",required=True);p.add_argument("--max-companies",type=int,default=100);p.add_argument("--max-pages",type=int,default=4);p.add_argument("--delay",type=float,default=0.3);p.add_argument("--cache",default="cci_enrichment_v4.sqlite");a=p.parse_args()
    files=sorted(glob.glob(a.input))
    if not files:raise FileNotFoundError("Geen CSV-invoer gevonden: "+a.input)
    df=pd.concat([pd.read_csv(f,sep=";",dtype=str,encoding="utf-8-sig",keep_default_na=False,low_memory=False) for f in files],ignore_index=True).fillna("")
    req=["SIREN","Bedrijfsnaam","Gemeente","Postcode","Persoon"]
    if any(c not in df.columns for c in req):raise RuntimeError("Verplichte kolommen ontbreken")
    fields=["V4 - website kandidaat","V4 - website bron","V4 - website score","V4 - directory bridge","V4 - crawl status","V4 - e-mails website","V4 - externe e-mails controle","V4 - telefoons website","V4 - bronpagina's","V4 - zoekproviders resultaten","V4 - SIRENE status","V4 - SIRENE NAF","V4 - SIRENE naam","V4 - onderzoek datum"]
    for c in fields:df[c]=""
    df["V4 - onderzoek datum"]=datetime.now(timezone.utc).isoformat()
    db=sqlite3.connect(a.cache);db.execute("CREATE TABLE IF NOT EXISTS company_cache_v4(siren TEXT PRIMARY KEY,payload TEXT NOT NULL)")
    groups=df.groupby("SIREN",sort=False).groups;companies=[]
    for siren,ix in groups.items():
        row=df.loc[list(ix)[0]]
        if norm(row.get("Ne pas contacter","")).lower() in ("oui","yes","true","1"):continue
        companies.append((siren,ix))
    random.Random(20261205).shuffle(companies);companies=companies[:a.max_companies]
    sites=emails_n=0
    for n,(siren,indices) in enumerate(companies,1):
        ix=list(indices);row=df.loc[ix[0]];company=norm(row["Bedrijfsnaam"]);city=norm(row["Gemeente"]);pc=norm(row["Postcode"]);person=norm(row["Persoon"])
        cached=db.execute("SELECT payload FROM company_cache_v4 WHERE siren=?",(siren,)).fetchone()
        if cached:res=json.loads(cached[0])
        else:
            reg=registry(siren);site=clean_url(row.get("Website",""))
            c={"website":site,"score":100,"source":"Input Website","bridge":"","providers":"{}"} if site else find_website(company,city,pc,siren,person,a.delay)
            cr=crawl(c.get("website",""),a.max_pages,a.delay);res={"registry":reg,"candidate":c,"crawl":cr}
            db.execute("INSERT OR REPLACE INTO company_cache_v4 VALUES(?,?)",(siren,json.dumps(res,ensure_ascii=False)));db.commit()
        reg=res["registry"];c=res["candidate"];cr=res["crawl"];df.loc[ix,"V4 - SIRENE status"]=reg.get("status","");df.loc[ix,"V4 - SIRENE NAF"]=reg.get("naf","");df.loc[ix,"V4 - SIRENE naam"]=reg.get("name","")
        df.loc[ix,"V4 - website kandidaat"]=c.get("website","");df.loc[ix,"V4 - website bron"]=c.get("source","");df.loc[ix,"V4 - website score"]=str(c.get("score",0));df.loc[ix,"V4 - directory bridge"]=c.get("bridge","")
        df.loc[ix,"V4 - crawl status"]=cr.get("status","");df.loc[ix,"V4 - zoekproviders resultaten"]=c.get("providers","")
        sh=host(c.get("website",""));own=[];ext=[]
        for x in cr.get("emails",[]):
            e=x["email"].lower();eh=e.rsplit("@",1)[-1]
            (own if sh and (eh==sh or sh.endswith("."+eh) or eh.endswith("."+sh)) else ext).append(e)
        ext.extend(c.get("directory_emails",[]))
        df.loc[ix,"V4 - e-mails website"]=" | ".join(sorted(set(own)));df.loc[ix,"V4 - externe e-mails controle"]=" | ".join(sorted(set(ext)));df.loc[ix,"V4 - telefoons website"]=" | ".join(cr.get("phones",[]));df.loc[ix,"V4 - bronpagina's"]=" | ".join(sorted(set([x["source"] for x in cr.get("emails",[])]+c.get("directory_sources",[]))))
        sites+=bool(c.get("website"));emails_n+=bool(own)
        print(f"V4 {n}/{len(companies)} {siren} {company}: site={bool(c.get('website'))} own_emails={len(own)} crawl={cr.get('status')} NAF={reg.get('naf','')}",flush=True)
        if n%5==0:df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    db.close();df.to_csv(a.output,index=False,sep=";",encoding="utf-8-sig",quoting=csv.QUOTE_MINIMAL)
    print(f"V4_DONE rows={len(df)} companies_processed={len(companies)} websites={sites} companies_with_domain_email={emails_n}",flush=True)
if __name__=="__main__":main()
