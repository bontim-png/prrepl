#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V14: Playwright-based, source-backed discovery of generic French agency inboxes."""
import argparse, csv, glob, html, os, re, time, unicodedata, json
from collections import deque
from io import BytesIO
from urllib.parse import urlparse, urljoin, parse_qs, unquote
import pandas as pd
import requests
from bs4 import BeautifulSoup
from pypdf import PdfReader
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeout

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
TIMEOUT = 12000
MAX_PAGES, MAX_PDFS, MAX_PDF = 9, 4, 7_000_000
GENERIC = {"contact","contacts","info","infos","accueil","agence","agences","bonjour","secretariat","standard","bureau","location","locations","transaction","transactions","vente","ventes","commercial","commerciale","direction","gestion","gestionlocative","support","office","equipe","reservation","reservations","service","services","facturation","estimation","estimations","syndic","immobilier","immobiliere","property","hello","mail"}
EMAIL_RE = re.compile(r"(?i)(?<![a-z0-9._%+\-])[a-z0-9.!#$%&'*+/=?^_{|}~\-]+@[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?)+")
BAD = {"noreply","no-reply","privacy","dpo","rgpd","abuse","postmaster","webmaster","presse","press","recrutement","jobs","rh","compta","comptabilite","billing","facturation"}
BLOCK = {"facebook.com","instagram.com","linkedin.com","youtube.com","tiktok.com","pinterest.com","x.com","twitter.com","societe.com","pappers.fr","google.com","bing.com","duckduckgo.com","startpage.com","qwant.com","reddit.com","wikipedia.org","tripadvisor.com","indeed.com","glassdoor.com"}
SIGNALS = ("agence immobiliere","agent immobilier","transaction immobiliere","carte professionnelle","carte t","honoraires","bareme","estimation immobiliere","annonces immobilieres","vente immobiliere","location immobiliere")
S = requests.Session()
S.headers.update({"User-Agent":UA,"Accept-Language":"fr-FR,fr;q=0.9,en;q=0.5"})
API_LAST = 0.0

def log(s): print(s, flush=True)
def digits(s): return re.sub(r"\D","",str(s or ""))
def norm(s):
    s=unicodedata.normalize("NFKD",str(s or ""))
    s="".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+"," ",s.lower()).strip()
def urlfix(u):
    u=html.unescape(str(u or "").strip())
    if not u: return ""
    if u.startswith("//"): u="https:"+u
    if not u.startswith(("http://","https://")): u="https://"+u
    p=urlparse(u)
    return u if p.hostname and "." in p.hostname else ""
def dom(u): return (urlparse(u).hostname or "").lower().removeprefix("www.")
def blocked(u):
    d=dom(u)
    return any(d==x or d.endswith("."+x) for x in BLOCK)
def same(a,b):
    x,y=dom(a),dom(b)
    return bool(x and y and (x==y or x.endswith("."+y) or y.endswith("."+x)))
def get(u, timeout=15):
    try:
        r=S.get(u,timeout=timeout,allow_redirects=True)
        r.raise_for_status()
        return r
    except Exception as e:
        log("HTTP_FAIL "+type(e).__name__+" "+u[:100])
        return None

def api_match(row):
    global API_LAST
    siren=digits(row.get("SIREN"))
    if len(siren)!=9: return None,"INVALID_SIREN"
    delay=max(0,1.05-(time.monotonic()-API_LAST))
    if delay: time.sleep(delay)
    for attempt in range(4):
        try:
            r=S.get("https://recherche-entreprises.api.gouv.fr/search",params={"q":siren,"per_page":10},timeout=15)
            API_LAST=time.monotonic()
            if r.status_code==429:
                time.sleep(2*(attempt+1)); continue
            r.raise_for_status()
            for item in r.json().get("results",[]):
                if digits(item.get("siren"))==siren: return item,"SIREN_EXACT"
            return None,"SIREN_NOT_FOUND"
        except Exception as e:
            log("API_RETRY "+str(attempt+1)+" "+type(e).__name__)
            time.sleep(2*(attempt+1))
    return None,"API_NOT_CONFIRMED"
def naf(item): return str((item or {}).get("activite_principale","")).replace(".","").upper()
def classification(item):
    n=naf(item)
    return "AGENCE_TRANSACTION" if n in {"6831Z","6831Y"} else ("GESTION_IMMOBILIERE_A_VALIDER" if n in {"6832A","6832H"} else "EXCLURE_"+(n or "NAF_INCONNU"))

def unwrap(h):
    h=html.unescape(h or "")
    p=urlparse(h)
    if "bing.com" in (p.hostname or "") and p.path.startswith("/ck/a"):
        return parse_qs(p.query).get("u",[""])[0]
    if "duckduckgo.com" in (p.hostname or ""):
        return parse_qs(p.query).get("uddg",[""])[0]
    return h

def browser_search(page, query):
    from urllib.parse import quote
    providers = [
      ("bing", "https://www.bing.com/search?q="+quote(query)),
      ("ddg", "https://html.duckduckgo.com/html/?q="+quote(query))
    ]
    for provider,url in providers:
        try:
            page.goto(url,wait_until="domcontentloaded",timeout=TIMEOUT)
            page.wait_for_timeout(1200)
            title=(page.title() or "").lower()
            body=(page.locator("body").inner_text(timeout=3000) or "")[:2500].lower()
            if any(x in title+" "+body for x in ("captcha","unusual traffic","robot check","access denied")):
                log("SEARCH_BLOCKED "+provider); continue
            markup=page.content()
            soup=BeautifulSoup(markup,"html.parser")
            anchors=[]
            selectors = ["li.b_algo h2 a","a.result__a","a[data-testid='result-title-a']","h2 a"]
            for selector in selectors:
                anchors += soup.select(selector)
            if not anchors:
                # Search providers frequently alter markup; inspect all external anchors
                # and retain only links with a meaningful visible title.
                for a in soup.select("a[href]"):
                    label=a.get_text(" ",strip=True)
                    href=a.get("href","")
                    if len(label)>8 and href.startswith("http"):
                        anchors.append(a)
            found=[]
            seen=set()
            for a in anchors:
                h=urlfix(unwrap(a.get("href","")))
                label=a.get_text(" ",strip=True)
                if h and not blocked(h) and len(label)>2 and dom(h) not in seen:
                    seen.add(dom(h))
                    found.append({"url":h,"title":label[:180],"provider":provider,"query":query})
            # Fallback to Bing's public RSS endpoint when Chromium's result DOM changes.
            if provider=="bing":
                try:
                    rr=S.get("https://www.bing.com/search",params={"format":"rss","q":query},timeout=12)
                    rr.raise_for_status()
                    root=__import__("xml.etree.ElementTree",fromlist=["ElementTree"]).fromstring(rr.content)
                    for item in root.findall(".//item"):
                        h=urlfix(item.findtext("link",""))
                        label=item.findtext("title","")
                        snippet=BeautifulSoup(item.findtext("description",""),"html.parser").get_text(" ",strip=True)
                        if h and not blocked(h):
                            found.append({"url":h,"title":label[:180],"snippet":snippet[:500],"provider":"bing_rss","query":query})
                except Exception as e:
                    log("BING_RSS_FAIL "+type(e).__name__)
            log("SEARCH_RESULTS "+provider+" count="+str(len(found))+" query="+query[:65])
            if found: return found
        except Exception as e:
            log("BROWSER_SEARCH_FAIL "+provider+" "+type(e).__name__)
    return []

def candidate_relevant(row,c):
    names=[str(row.get("Bedrijfsnaam",""))]+list(row.get("_aliases",[]) or [])
    words=[x for x in norm(" ".join(names)).split() if len(x)>2 and x not in {"agence","immobilier","immobiliere","sarl","sas","sasu","societe","groupe"}]
    searchable=norm(c.get("title","")+" "+c.get("url","")+" "+c.get("snippet",""))
    siren=digits(row.get("SIREN"))
    if siren and siren in digits(c.get("title","")+" "+c.get("snippet","")): return True
    hits=sum(w in searchable for w in words)
    city=norm(row.get("Gemeente",""))
    cityhit=bool(city and any(w in searchable for w in city.split() if len(w)>3))
    return hits>=2 or (hits>=1 and cityhit)

def pappers_aliases(row,page):
    profile=urlfix(row.get("URL source bedrijf","") or row.get("URL source entreprise",""))
    if not profile or "pappers.fr/entreprise/" not in profile:
        slug=re.sub(r"[^a-z0-9]+","-",unicodedata.normalize("NFKD",str(row.get("Bedrijfsnaam",""))).encode("ascii","ignore").decode().lower()).strip("-")
        profile=f"https://www.pappers.fr/entreprise/{slug}-{digits(row.get('SIREN'))}"
    try:
        page.goto(profile,wait_until="domcontentloaded",timeout=TIMEOUT)
        page.wait_for_timeout(600)
        profile_html=page.content()
    except Exception as e:
        log("PAPPERS_BROWSER_FAIL "+type(e).__name__)
        return []
    soup=BeautifulSoup(profile_html[:3000000],"html.parser")
    text=soup.get_text(" ",strip=True)
    if any(x in norm(text[:2500]) for x in ("verification de securite en cours","un instant","checking your browser","access denied")):
        log("PAPPERS_CHALLENGE "+digits(row.get("SIREN")))
        return []
    aliases=[]
    h1=soup.find("h1")
    h1text=h1.get_text(" ",strip=True) if h1 else ""
    for value in (h1text, soup.title.get_text(" ",strip=True) if soup.title else ""):
        match=re.search(r"\(([^()]{3,80})\)",value)
        if match: aliases.append(match.group(1))
    match=re.search(r"Nom commercial\s*:?\s*([A-Z0-9À-ÿ &'’.-]{3,60}?)(?:\s+\d+\s+établissement|\s+Carte|\s+Dirigeants|\s+Date de création|$)",text,re.I)
    if match: aliases.append(match.group(1))
    cleaned=[]
    legal=norm(row.get("Bedrijfsnaam",""))
    junk={"informations juridiques","activite","etablissements","dirigeants et representants","les tricolores","un instant","www pappers fr"}
    for value in aliases:
        value=re.sub(r"\s+"," ",value).strip(" -:|")
        nv=norm(value)
        if nv and nv not in junk and nv!=legal and len(nv)>3 and value not in cleaned:
            cleaned.append(value)
    row["_aliases"]=cleaned
    log("PAPPERS_PROFILE "+digits(row.get("SIREN"))+" aliases="+str(cleaned[:5]))
    return cleaned

def discover(row, page):
    out=[]
    source=urlfix(row.get("Website",""))
    if source and not blocked(source):
        out.append({"url":source,"title":"URL présente dans la source CCI","provider":"source_csv","query":""})
    aliases=pappers_aliases(row,page)
    name=str(row.get("Bedrijfsnaam","")).strip()
    city=str(row.get("Gemeente","")).strip()
    siren=digits(row.get("SIREN"))
    qs=[f'"{name}" "{city}" agence immobilière', f'"{name}" "{city}" contact',
        f'"{siren}" "{city}" immobilier contact', f'site:pappers.fr/entreprise/ "{siren}"']
    for alias in aliases[:3]:
        qs.append(f'"{alias}" "{city}" immobilier contact')
    for q in qs:
        out.extend(browser_search(page,q))
        time.sleep(.5)
    ded={}
    for c in out:
        d=dom(c["url"])
        if d and d not in ded and (c["provider"]=="source_csv" or candidate_relevant(row,c)):
            ded[d]=c
    result=list(ded.values())[:6]
    log("CANDIDATES "+str(len(result))+" "+str([x["url"] for x in result[:4]]))
    return result

def decode_cf(s):
    try:
        k=int(s[:2],16)
        return "".join(chr(int(s[i:i+2],16)^k) for i in range(2,len(s),2))
    except: return ""
def extract_emails(text,soup=None):
    vals=set(EMAIL_RE.findall(text or ""))
    if soup:
        for a in soup.select('a[href^="mailto:"]'):
            x=unquote(a.get("href","")[7:].split("?")[0]).strip()
            if EMAIL_RE.fullmatch(x): vals.add(x)
        for n in soup.select("[data-cfemail]"):
            x=decode_cf(n.get("data-cfemail",""))
            if EMAIL_RE.fullmatch(x): vals.add(x)
    t=(text or "").replace("[at]","@").replace("(at)","@").replace("[dot]",".").replace("(dot)",".")
    t=re.sub(r"\s+(?:at|arobase)\s+","@",t,flags=re.I)
    vals.update(EMAIL_RE.findall(t))
    return {x.strip(".,;:()[]<>").lower() for x in vals}
def is_generic(email,row=None):
    local=email.rsplit("@",1)[0].lower()
    if any(x in local for x in BAD): return False
    # Shared branch inboxes often use the city as local-part (e.g. nortsurerdre@brand.fr).
    compact=re.sub(r"[^a-z0-9]","",local)
    city=re.sub(r"[^a-z0-9]","",norm(row.get("Gemeente",""))) if row is not None else ""
    if city and len(city)>4 and compact==city: return True
    # Deliberately strict: no firstname.lastname, contact.john or named employee addresses.
    return local in GENERIC or compact in GENERIC or bool(re.fullmatch(r"(contact|info|agence|accueil|location|gestion|transaction|vente|bonjour)[0-9]{0,3}",compact))

def identity(row,url,title,text):
    names=[str(row.get("Bedrijfsnaam",""))]+list(row.get("_aliases",[]) or [])
    name=norm(" ".join(names))
    city=norm(row.get("Gemeente",""))
    siren=digits(row.get("SIREN"))
    body=norm(title+" "+text[:65000])
    words=[w for w in name.split() if len(w)>2 and w not in {"agence","immobilier","immobiliere","sarl","sas","sasu","societe"}]
    hits=sum(w in body for w in words)
    cityhit=bool(city and any(w in body for w in city.split() if len(w)>3))
    sirenhit=bool(siren and siren in digits(text))
    signal=any(norm(x) in body for x in SIGNALS)
    score=hits*5+int(cityhit)*4+int(sirenhit)*20+int(signal)*5
    verified=(sirenhit or hits>=2 or (hits>=1 and cityhit)) and signal
    return score,verified,{"name_hits":hits,"city":cityhit,"siren":sirenhit,"agency_signal":signal}

def read_page(page,url,row):
    try:
        page.goto(url,wait_until="domcontentloaded",timeout=TIMEOUT)
        page.wait_for_timeout(450)
        final=page.url
        if not same(final,url): return None
        htmlsrc=page.content()
        soup=BeautifulSoup(htmlsrc[:2_500_000],"html.parser")
        for z in soup(["script","style","noscript","svg"]): z.decompose()
        text=soup.get_text(" ",strip=True)
        title=soup.title.get_text(" ",strip=True) if soup.title else ""
        score,ok,sig=identity(row,final,title,text)
        links=[]
        for a in soup.select("a[href]"):
            h=urljoin(final,a.get("href",""))
            label=norm(a.get_text(" ",strip=True)+" "+a.get("href",""))
            if h.lower().split("?")[0].endswith(".pdf"): links.append((h,"PDF"))
            elif same(h,final) and any(k in label for k in ("contact","equipe","agence","mentions","legal","honoraires","bareme","tarif","coordonnees","nous joindre","qui sommes","a propos")): links.append((h,"PAGE"))
        return {"url":final,"title":title,"text":text,"emails":extract_emails(text,soup),"links":links,"score":score,"ok":ok,"signals":sig}
    except PlaywrightTimeout:
        log("PAGE_TIMEOUT "+url[:100]); return None
    except Exception as e:
        log("PAGE_FAIL "+type(e).__name__+" "+url[:100]); return None

def read_pdf(url,row):
    r=get(url)
    if not r or len(r.content)>MAX_PDF: return None
    try:
        text="\\n".join((p.extract_text() or "") for p in PdfReader(BytesIO(r.content)).pages[:25])
        score,ok,sig=identity(row,url,"",text)
        return {"url":url,"title":os.path.basename(urlparse(url).path),"text":text,"emails":extract_emails(text),"links":[],"score":score,"ok":ok,"signals":sig}
    except Exception as e:
        log("PDF_FAIL "+type(e).__name__); return None

def sitemap_urls(seed):
    root=urlparse(seed); found=[]
    for path in ("/robots.txt","/sitemap.xml","/sitemap_index.xml"):
        r=get(f"{root.scheme}://{root.netloc}{path}")
        if not r: continue
        if path=="/robots.txt":
            found += [x.split(":",1)[1].strip() for x in r.text.splitlines() if x.lower().startswith("sitemap:")]
        else:
            try: found += [x.text.strip() for x in BeautifulSoup(r.content,"xml").find_all("loc") if x.text]
            except: pass
    return [u for u in found if any(k in u.lower() for k in ("contact","mention","legal","honor","bareme","tarif","agence","equipe"))][:15]

def inspect_site(row,seed,page):
    pages=[]; evidence=[]
    if urlparse(seed).path.lower().split("?")[0].endswith(".pdf"):
        p=read_pdf(seed,row)
        if p and p["ok"]:
            evidence += [(e,p["url"],"PDF",p["score"],p["signals"]) for e in p["emails"] if is_generic(e,row)]
        return ([p] if p else []),evidence
    queue=deque([(seed,"HOME")])
    queue.extend((u,"SITEMAP") for u in sitemap_urls(seed))
    seen=set(); pdfs=[]
    while queue and len(seen)<MAX_PAGES:
        u,kind=queue.popleft()
        if u in seen or not same(u,seed): continue
        seen.add(u)
        p=read_page(page,u,row)
        if not p: continue
        p["kind"]="CONTACT_OR_LEGAL" if any(k in norm(u) for k in ("contact","mention","legal","honor","bareme","tarif")) else "HTML"
        pages.append(p)
        if p["ok"]:
            evidence += [(e,p["url"],p["kind"],p["score"],p["signals"]) for e in p["emails"] if is_generic(e,row)]
        for h,k in p["links"]:
            if k=="PDF" and len(pdfs)<MAX_PDFS: pdfs.append(h)
            elif h not in seen and len(queue)<MAX_PAGES*2: queue.append((h,k))
    for u in dict.fromkeys(pdfs):
        p=read_pdf(u,row)
        if p:
            p["kind"]="PDF"; pages.append(p)
            if p["ok"]:
                evidence += [(e,p["url"],"PDF",p["score"],p["signals"]) for e in p["emails"] if is_generic(e,row)]
    return pages,evidence

def process(row,page):
    company,status=api_match(row)
    code=naf(company)
    cls=classification(company)
    if cls!="AGENCE_TRANSACTION": return status,code,cls,[],[]
    candidates=discover(row,page); site_rows=[]; all_ev=[]
    for c in candidates:
        pages,ev=inspect_site(row,c["url"],page)
        site_rows.append({"candidate_url":c["url"],"candidate_title":c["title"],"discovery_source":c["provider"],"query":c["query"],"pages_checked":len(pages),"site_verified":any(p["ok"] for p in pages),"score":max([p["score"] for p in pages] or [0]),"pages":" | ".join(p["url"] for p in pages)})
        all_ev.extend(ev)
    grouped={}
    for e,u,k,score,sig in all_ev: grouped.setdefault(e,[]).append((u,k,score,str(sig)))
    found=[{"email":e,"evidence":v} for e,v in grouped.items()]
    return status,code,cls,site_rows,found

def save(out,companies,emails,evidence,sites):
    os.makedirs(out,exist_ok=True)
    for filename,rows in [("01_company_status.csv",companies),("02_verified_general_emails.csv",emails),("03_email_evidence.csv",evidence),("04_site_candidates.csv",sites)]:
        tmp=os.path.join(out,filename+".tmp")
        pd.DataFrame(rows).to_csv(tmp,index=False,sep=";",encoding="utf-8-sig")
        os.replace(tmp,os.path.join(out,filename))

def load_cci_rows(pattern):
    files=sorted(glob.glob(pattern))
    if not files: raise RuntimeError("No CCI CSV files matched: "+pattern)
    frames=[]
    for f in files:
        with open(f,encoding="utf-8-sig") as h: sample=h.read(8192)
        try: sep=csv.Sniffer().sniff(sample,delimiters=";,\\t").delimiter
        except Exception: sep=";"
        df=pd.read_csv(f,sep=sep,dtype=str,keep_default_na=False,encoding="utf-8-sig",low_memory=False)
        df["_source_file"]=os.path.basename(f); df["_source_row"]=range(2,len(df)+2); frames.append(df)
    raw=pd.concat(frames,ignore_index=True)
    if not {"siren","siret"}.issubset(raw.columns): raise RuntimeError("Expected siren and siret columns")
    raw["_siren"]=raw["siren"].map(digits)
    raw["_naf_old"]=raw.get("activitePrincipaleUniteLegale",pd.Series("",index=raw.index)).map(lambda x:re.sub(r"[^0-9A-Z]","",str(x).upper()))
    raw["_naf25"]=raw.get("activitePrincipaleNAF25Etablissement",pd.Series("",index=raw.index)).map(lambda x:re.sub(r"[^0-9A-Z]","",str(x).upper()))
    raw=raw[(raw["_siren"].str.len()==9)&((raw["_naf_old"]=="6831Z")|(raw["_naf25"]=="6831Y"))].copy()
    name_cols=("denominationUniteLegale","denominationUsuelleEtablissement","enseigne1Etablissement","enseigne2Etablissement","enseigne3Etablissement")
    raw["_company_name"]=raw.apply(lambda r: next((str(r.get(c,"")).strip() for c in name_cols if str(r.get(c,"")).strip()),""),axis=1)
    raw["_city"]=raw.get("libelleCommuneEtablissement",pd.Series("",index=raw.index)).astype(str)
    raw["_is_hq"]=raw.get("etablissementSiege",pd.Series("",index=raw.index)).astype(str).str.lower().isin(("true","1","oui"))
    return files,raw

def main():
    ap=argparse.ArgumentParser(); ap.add_argument("--input",required=True); ap.add_argument("--output-dir",default="cci_v14_results")
    ap.add_argument("--limit",type=int,default=10); ap.add_argument("--offset",type=int,default=0)
    ap.add_argument("--random-seed",type=int,default=20261207); ap.add_argument("--siren",default="")
    args=ap.parse_args()
    if args.limit<1 or args.offset<0: raise ValueError("limit > 0 and offset >= 0 required")
    files,raw=load_cci_rows(args.input)
    usable=raw[raw["_company_name"].str.strip().ne("")].copy()
    reps=usable.sort_values(["_is_hq","_source_file","_source_row"],ascending=[False,True,True]).drop_duplicates("_siren",keep="first").reset_index(drop=True)
    if args.siren:
        reps=reps[reps["_siren"]==digits(args.siren)].reset_index(drop=True)
        if reps.empty: raise RuntimeError("SIREN not found among eligible agency rows")
    else: reps=reps.sample(frac=1,random_state=args.random_seed).reset_index(drop=True)
    total=len(reps); batch=reps.iloc[args.offset:args.offset+args.limit]
    if batch.empty: raise RuntimeError(f"Batch empty: offset={args.offset}, total={total}")
    log(f"V14 START files={len(files)} source_rows={len(raw)} unique_companies={total} offset={args.offset} limit={args.limit}")
    companies=[]; emails=[]; evidence=[]; sites=[]; enrich={}
    with sync_playwright() as pw:
        browser=pw.chromium.launch(headless=True,args=["--no-sandbox"]); context=browser.new_context(user_agent=UA,locale="fr-FR",ignore_https_errors=True)
        page=context.new_page(); page.set_default_timeout(7000)
        for i,(_,src) in enumerate(batch.iterrows(),1):
            siren=src["_siren"]; name=src["_company_name"]; city=src["_city"]
            row={"SIREN":siren,"Bedrijfsnaam":name,"Gemeente":city,"Website":""}
            log(f"COMPANY {i}/{len(batch)} {siren} {name}")
            try:
                status,naf_code,cls,site_rows,found=process(row,page)
                verified=sorted([x for x in site_rows if x.get("site_verified")],key=lambda x:x.get("score",0),reverse=True)
                website=verified[0]["candidate_url"] if verified else ""
                enrich[siren]={"website":website,"emails":[x["email"] for x in found],"classification":cls}
                for c in site_rows: sites.append({"SIREN":siren,"Bedrijfsnaam":name,**c})
                for item in found:
                    emails.append({"SIREN":siren,"Bedrijfsnaam":name,"NAF":naf_code,"Email":item["email"],"Type":"ALGEMEEN_ZAKELIJK","Verification":"PUBLISHED_ON_MATCHED_COMPANY_SOURCE","Evidence count":len(item["evidence"])})
                    for u,k,score,sig in item["evidence"]: evidence.append({"SIREN":siren,"Bedrijfsnaam":name,"Email":item["email"],"Source URL":u,"Source type":k,"Identity score":score,"Identity signals":sig})
                companies.append({"SIREN":siren,"Bedrijfsnaam":name,"Gemeente":city,"API status":status,"NAF":naf_code,"Classification":cls,"Website":website,"Website verified":bool(website),"Website candidates":len(site_rows),"Verified sites":len(verified),"General inboxes found":len(found),"CRM status":"KLAAR VOOR CONTACT" if found else ("MAKELAAR BEVESTIGD - EMAIL NOG ZOEKEN" if cls=="AGENCE_TRANSACTION" else "NIET ALS MAKELAAR BEVESTIGD")})
            except Exception as e:
                log(f"ERROR {siren} {type(e).__name__}: {e}"); enrich[siren]={"website":"","emails":[],"classification":"ERROR"}
                companies.append({"SIREN":siren,"Bedrijfsnaam":name,"Gemeente":city,"API status":"ERROR","Classification":"ERROR","Error":str(e)[:250],"Website":"","Website verified":False,"General inboxes found":0})
        browser.close()
    save(args.output_dir,companies,emails,evidence,sites)
    chosen=set(batch["_siren"]); establishments=[]
    for _,src in raw[raw["_siren"].isin(chosen)].iterrows():
        siren=src["_siren"]; info=enrich.get(siren,{})
        establishments.append({"SIREN":siren,"SIRET":src.get("siret",""),"Source file":src["_source_file"],"Source row":src["_source_row"],"Company name":src["_company_name"],"Municipality":src["_city"],"Head office":src.get("etablissementSiege",""),"NAF 2008":src.get("activitePrincipaleUniteLegale",""),"NAF 2025":src.get("activitePrincipaleNAF25Etablissement",""),"Verified website":info.get("website",""),"Published general business emails":" | ".join(info.get("emails",[])),"Enrichment status":info.get("classification","NOT_PROCESSED")})
    pd.DataFrame(establishments).to_csv(os.path.join(args.output_dir,"05_enriched_establishments.csv"),index=False,sep=";",encoding="utf-8-sig")
    manifest={"source_files":files,"source_agency_rows":len(raw),"unique_companies":total,"offset":args.offset,"limit":args.limit,"processed_companies":len(batch),"next_offset":args.offset+len(batch),"has_more":args.offset+len(batch)<total,"source_row_count_in_batch":len(establishments)}
    with open(os.path.join(args.output_dir,"batch_manifest.json"),"w",encoding="utf-8") as h: json.dump(manifest,h,ensure_ascii=False,indent=2)
    log("SUMMARY "+json.dumps(manifest,ensure_ascii=False))

if __name__=="__main__": main()
