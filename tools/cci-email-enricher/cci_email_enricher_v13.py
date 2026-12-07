#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCI V13: source-led discovery of published generic agency inboxes."""
import argparse,csv,glob,html,os,re,time,unicodedata
from collections import deque
from urllib.parse import urlparse,urljoin,parse_qs,unquote
from io import BytesIO
import xml.etree.ElementTree as ET
import pandas as pd,requests
from bs4 import BeautifulSoup
from pypdf import PdfReader

S=requests.Session()
S.headers.update({"User-Agent":"Mozilla/5.0 (compatible; PRREPL-CCI-V13/1.0; public business contact research)","Accept-Language":"fr-FR,fr;q=0.9,en;q=0.5"})
TIMEOUT=(4,10); MAX_HTML=2500000; MAX_PDF=7000000; MAX_PAGES=8; MAX_PDFS=4
GENERIC={"contact","contacts","accueil","agence","agences","bonjour","info","infos","information","informations","administratif","administration","secretariat","secretaire","standard","bureau","location","locations","transaction","transactions","vente","ventes","commercial","commerciale","direction","gestion","gestionlocative","compta","comptabilite","support","office","equipe","reservation","reservations","booking","service","services","facturation","billing","estimation","estimations","syndic","immobilier","immobiliere","property","hello","mail","web"}
BAD={"noreply","no-reply","privacy","dpo","rgpd","abuse","postmaster","webmaster","presse","press","recrutement","jobs","rh"}
BLOCK={"facebook.com","instagram.com","linkedin.com","youtube.com","tiktok.com","pinterest.com","x.com","twitter.com","societe.com","pappers.fr","google.com","bing.com","duckduckgo.com","startpage.com","qwant.com","ecosia.org","mojeek.com","reddit.com","wikipedia.org","tripadvisor.com","mastodon.social","history.com","britannica.com","sofatutor.com","dailymotion.com","merriam-webster.com","wikimedia.org","indeed.com","glassdoor.com"}
SIGNALS=("agence immobiliere","agent immobilier","transaction immobiliere","carte professionnelle","carte t","honoraires","bareme","estimation immobiliere","annonces immobilieres","vente immobiliere","achat immobilier","location immobiliere")
PROVIDERS=("bing","startpage")

def log(x): print(x,flush=True)
def norm(x):
 x=unicodedata.normalize("NFKD",str(x or "")); x="".join(c for c in x if not unicodedata.combining(c))
 return re.sub(r"[^a-z0-9]+"," ",x.lower()).strip()
def digits(x): return re.sub(r"\D","",str(x or ""))
def urlfix(u):
 u=html.unescape(str(u or "").strip())
 if not u:return ""
 if u.startswith("//"):u="https:"+u
 if not u.startswith(("http://","https://")):u="https://"+u
 p=urlparse(u); return u if p.hostname and "." in p.hostname else ""
def dom(u): return (urlparse(u).hostname or "").lower().removeprefix("www.")
def blocked(u):
 d=dom(u); return any(d==x or d.endswith("."+x) for x in BLOCK)
def same(a,b):
 x,y=dom(a),dom(b); return bool(x and y and (x==y or x.endswith("."+y) or y.endswith("."+x)))
def fetch(u,stream=False):
 try:
  r=S.get(u,timeout=TIMEOUT,allow_redirects=True,stream=stream); r.raise_for_status(); return r
 except Exception as e:
  log("FETCH_FAIL "+type(e).__name__+" "+u[:100]); return None

API_LAST=0.0
def api_match(row):
 global API_LAST
 s=digits(row.get("SIREN"))
 if len(s)!=9:return None,"INVALID_SIREN"
 wait=max(0.0,1.05-(time.monotonic()-API_LAST))
 if wait:time.sleep(wait)
 for attempt in range(3):
  try:
   r=S.get("https://recherche-entreprises.api.gouv.fr/search",params={"q":s,"per_page":10},timeout=TIMEOUT)
   API_LAST=time.monotonic()
   if r.status_code==429:
    time.sleep(2*(attempt+1));continue
   r.raise_for_status()
   for x in r.json().get("results",[]):
    if digits(x.get("siren"))==s:return x,"SIREN_EXACT"
   return None,"SIREN_NOT_FOUND"
  except Exception as e:
   code=getattr(getattr(e,"response",None),"status_code","")
   log("API_FAIL "+type(e).__name__+" status="+str(code)+" "+s)
   time.sleep(1.5*(attempt+1))
 return None,"API_NOT_CONFIRMED"
def naf_code(item):return str((item or {}).get("activite_principale","")).replace(".","").upper()
def classification(item):
 n=naf_code(item)
 return "AGENCE_TRANSACTION" if n=="6831Z" else ("GESTION_IMMOBILIERE_A_VALIDER" if n=="6832A" else "EXCLURE_"+(n or "NAF_INCONNU"))

def add(out,u,title,provider,q):
 u=urlfix(u)
 if u and not blocked(u):out.append({"url":u,"title":(title or "")[:200],"provider":provider,"query":q})
def search(q):
 out=[]
 for p in PROVIDERS:
  try:
   if p=="bing":
    r=S.get("https://www.bing.com/search",params={"format":"rss","q":q},timeout=TIMEOUT);r.raise_for_status()
    root=ET.fromstring(r.content)
    for it in root.findall(".//item"):add(out,it.findtext("link",""),it.findtext("title",""),p,q)
   else:
    endpoint={"startpage":"https://www.startpage.com/sp/search","qwant":"https://www.qwant.com/","ddg":"https://html.duckduckgo.com/html/"}[p]
    params={"query":q} if p=="startpage" else {"q":q}
    r=S.get(endpoint,params=params,timeout=TIMEOUT);r.raise_for_status(); soup=BeautifulSoup(r.text,"html.parser")
    for a in soup.select("a[href]"):
     h=a.get("href","")
     if p=="ddg" and "duckduckgo.com/l/?" in h:h=parse_qs(urlparse(h).query).get("uddg",[""])[0]
     if h.startswith("http"):add(out,h,a.get_text(" ",strip=True),p,q)
  except Exception as e:log("SEARCH_FAIL "+p+" "+type(e).__name__)
 ded={}
 for x in out:
  d=dom(x["url"])
  if d and d not in ded:ded[d]=x
 return list(ded.values())

def queries(row):
 name=str(row.get("Bedrijfsnaam","")).strip(); city=str(row.get("Gemeente","")).strip(); s=digits(row.get("SIREN"))
 return [f'"{name}" "{city}" agence immobiliere contact email',
         f'"{name}" "{city}" filetype:pdf (bareme OR honoraires OR tarifs OR contact)',
         f'"{name}" "{s}" email OR contact OR mentions legales']
def relevant_candidate(row,c):
 title=norm(c.get("title","")+" "+c.get("url",""))
 name_words=norm(row.get("Bedrijfsnaam","")).split()
 toks=[t for t in name_words if len(t)>2 and t not in {"agence","immobilier","immobiliere","immobilieres","sarl","sas","sasu","societe","groupe","mon","projet"}]
 hits=sum(t in title for t in toks)
 city=norm(row.get("Gemeente",""))
 city_hit=bool(city and any(t in title for t in city.split() if len(t)>3))
 initials="".join(t for t in name_words if len(t)==1)
 acronym_hit=bool(len(initials)>=2 and initials in re.sub(r"[^a-z0-9]","",title))
 return hits>=2 or (hits>=1 and city_hit) or (len(toks)==1 and hits>=1) or acronym_hit
def candidates(row):
 out=[]; u=urlfix(row.get("Website",""))
 if u:add(out,u,"CCI source URL","source_csv","")
 for q in queries(row):out.extend(search(q));time.sleep(.15)
 ded={}
 for x in out:
  d=dom(x["url"])
  if d and d not in ded and (x["provider"]=="source_csv" or relevant_candidate(row,x)):ded[d]=x
 return list(ded.values())

def identity(row,url,title,text):
 name=norm(row.get("Bedrijfsnaam","")); city=norm(row.get("Gemeente","")); s=digits(row.get("SIREN"))
 body=norm(title+" "+text[:50000]); toks=[t for t in name.split() if len(t)>2 and t not in {"agence","immobilier","immobiliere","sarl","sas","sasu","societe"}]
 nh=sum(t in body for t in toks); dh=sum(t in norm(dom(url)) for t in toks)
 ch=bool(city and any(t in body for t in city.split() if len(t)>3))
 sh=bool(s and s in digits(text))
 sig=any(norm(z) in body for z in SIGNALS)
 score=nh*5+dh*4+int(ch)*4+int(sh)*20+int(sig)*5
 return score,(sh or nh>=2 or (nh>=1 and ch)) and sig,{"name_hits":nh,"city":ch,"siren":sh,"agency_signal":sig}

EMAIL=re.compile(r"(?i)(?<![\w.+-])[\w.+-]{1,64}@[a-z0-9.-]+\.[a-z]{2,24}")
def cfdecode(s):
 try:
  k=int(s[:2],16);return "".join(chr(int(s[i:i+2],16)^k) for i in range(2,len(s),2))
 except:return ""
def extract(text,soup=None):
 vals=set(EMAIL.findall(text or ""))
 if soup:
  for a in soup.select('a[href^="mailto:"]'):
   x=unquote(a.get("href","")[7:].split("?")[0]).strip()
   if EMAIL.fullmatch(x):vals.add(x)
  for n in soup.select("[data-cfemail]"):
   x=cfdecode(n.get("data-cfemail",""))
   if EMAIL.fullmatch(x):vals.add(x)
 t=(text or "").replace("[at]","@").replace("(at)","@").replace("[dot]",".").replace("(dot)",".")
 t=re.sub(r"\s+(?:at|arobase)\s+","@",t,flags=re.I)
 vals.update(EMAIL.findall(t))
 return {x.strip(".,;:()[]<>").lower() for x in vals}
def generic(e):
 local=e.rsplit("@",1)[0].lower(); parts=set(re.split(r"[^a-z0-9]+",local))-{"","mail"}
 return not (parts&BAD) and (local in GENERIC or bool(parts&GENERIC) or any(local.startswith(x) and local[len(x):].isdigit() for x in ("contact","agence","accueil","info","location","gestion")))

def page(u,row):
 r=fetch(u)
 if not r:return None
 ct=r.headers.get("Content-Type","").lower()
 if "html" not in ct and not r.url.lower().split("?")[0].endswith((".html",".htm","/")):return None
 soup=BeautifulSoup(r.content[:MAX_HTML],"html.parser")
 for z in soup(["script","style","noscript","svg"]):z.decompose()
 text=soup.get_text(" ",strip=True); title=soup.title.get_text(" ",strip=True) if soup.title else ""
 score,ok,sig=identity(row,r.url,title,text)
 links=[]
 for a in soup.select("a[href]"):
  h=urljoin(r.url,a.get("href","")); label=norm(a.get_text(" ",strip=True)+" "+a.get("href",""))
  if h.lower().split("?")[0].endswith(".pdf"):links.append((h,"PDF"))
  elif same(h,r.url) and any(k in label for k in ("contact","equipe","agence","mentions","legal","honoraires","bareme","tarif","coordonnees","nous joindre","qui sommes","a propos","cgv","conditions")):links.append((h,"PAGE"))
 kind="CONTACT_OR_LEGAL" if any(k in norm(r.url) for k in ("contact","mention","legal","honor","bareme","tarif")) else "HTML"
 return {"url":r.url,"title":title,"text":text,"emails":extract(text,soup),"links":links,"score":score,"ok":ok,"signals":sig,"kind":kind}
def pdf(u,row):
 r=fetch(u,True)
 if not r:return None
 try:
  b=bytearray()
  for ch in r.iter_content(65536):
   b.extend(ch)
   if len(b)>MAX_PDF:return None
  text="\n".join((p.extract_text() or "") for p in PdfReader(BytesIO(bytes(b))).pages[:20])
  score,ok,sig=identity(row,u,"",text)
  return {"url":r.url,"title":os.path.basename(urlparse(u).path),"text":text,"emails":extract(text),"links":[],"score":score,"ok":ok,"signals":sig,"kind":"PDF"}
 except Exception as e:log("PDF_FAIL "+type(e).__name__);return None
def sitemap(seed):
 out=[]; root=urlparse(seed)
 for path in ("/robots.txt","/sitemap.xml","/sitemap_index.xml"):
  r=fetch(f"{root.scheme}://{root.netloc}{path}")
  if not r:continue
  if path=="/robots.txt":
   out += [x.split(":",1)[1].strip() for x in r.text.splitlines() if x.lower().startswith("sitemap:")]
  else:
   try:out += [x.text.strip() for x in ET.fromstring(r.content).iter() if x.tag.lower().endswith("loc") and x.text]
   except:pass
 return [u for u in out if any(k in u.lower() for k in ("contact","mention","legal","honor","bareme","tarif","agence","equipe"))][:20]
def inspect(row,seed):
 if urlparse(seed).path.lower().split("?")[0].endswith(".pdf"):
  p=pdf(seed,row)
  if not p:return [],[]
  ev=[(e,p["url"],"PDF",p["score"],p["signals"]) for e in p["emails"] if p["ok"] and generic(e)]
  return [p],ev
 q=deque([(seed,"SEED")]); q.extend((u,"SITEMAP") for u in sitemap(seed))
 seen=set(); pdfs=[]; evidence=[]; pages=[]
 while q and len(seen)<MAX_PAGES:
  u,origin=q.popleft()
  if u in seen or not same(u,seed):continue
  seen.add(u); p=page(u,row)
  if not p:continue
  pages.append(p)
  if p["ok"]:
   for e in p["emails"]:
    if generic(e):evidence.append((e,p["url"],p["kind"],p["score"],p["signals"]))
  for h,k in p["links"]:
   if k=="PDF":
    if len(pdfs)<MAX_PDFS:pdfs.append(h)
   elif h not in seen and len(q)<MAX_PAGES*2:q.append((h,k))
 for u in pdfs:
  p=pdf(u,row)
  if p:
   pages.append(p)
   if p["ok"]:
    for e in p["emails"]:
     if generic(e):evidence.append((e,p["url"],"PDF",p["score"],p["signals"]))
 return pages,evidence
def research(row):
 item,status=api_match(row); cls=classification(item); naf=naf_code(item)
 if cls!="AGENCE_TRANSACTION":return status,naf,cls,[],[]
 cs=candidates(row); site_rows=[]; all_ev=[]
 for c in cs[:5]:
  pages,ev=inspect(row,c["url"])
  verified=any(p["ok"] for p in pages)
  site_rows.append({"candidate_url":c["url"],"candidate_title":c["title"],"discovery_source":c["provider"],"query":c["query"],"pages_checked":len(pages),"site_verified":verified,"score":max([p["score"] for p in pages] or [0]),"pages":" | ".join(p["url"] for p in pages)})
  all_ev.extend(ev)
 ded={}
 for e,u,k,s,sig in all_ev:ded.setdefault(e,[]).append((u,k,s,str(sig)))
 emails=[{"Email":e,"evidence":v} for e,v in ded.items()]
 return status,naf,cls,site_rows,emails

def read_source(pattern):
 files=sorted(glob.glob(pattern))
 if not files:raise RuntimeError("Geen bronbestanden: "+pattern)
 fs=[]
 for f in files:
  with open(f,encoding="utf-8-sig") as h:sample=h.read(8192)
  try:sep=csv.Sniffer().sniff(sample,delimiters=";,\t").delimiter
  except:sep=";"
  fs.append(pd.read_csv(f,sep=sep,dtype=str,keep_default_na=False,encoding="utf-8-sig",low_memory=False))
 df=pd.concat(fs,ignore_index=True)
 if "SIREN" not in df or "Bedrijfsnaam" not in df:raise RuntimeError("SIREN/Bedrijfsnaam kolom ontbreekt")
 df=df[df.SIREN.map(lambda x:len(digits(x))==9)&df.Bedrijfsnaam.str.strip().ne("")].copy()
 country_col=next((c for c in ("Land","Pays","Country") if c in df.columns),None)
 if country_col: df=df[df[country_col].str.strip().str.upper().isin(("FRANCE","FR","FRA"))].copy()
 df["SIREN"]=df.SIREN.map(digits)
 return df.drop_duplicates("SIREN",keep="first").reset_index(drop=True),files
def checkpoint(out,companies,emails,evidence,sites):
 os.makedirs(out,exist_ok=True)
 for name,rows in [("01_company_status.csv",companies),("02_verified_general_emails.csv",emails),("03_email_evidence.csv",evidence),("04_site_candidates.csv",sites)]:
  target=os.path.join(out,name);tmp=target+".tmp"
  pd.DataFrame(rows).to_csv(tmp,index=False,sep=";",encoding="utf-8-sig");os.replace(tmp,target)
def main():
 p=argparse.ArgumentParser()
 p.add_argument("--input",required=True);p.add_argument("--output-dir",default="cci_v13_results")
 p.add_argument("--limit",type=int,default=10);p.add_argument("--offset",type=int,default=0);p.add_argument("--random-seed",type=int,default=20261207);a=p.parse_args()
 if a.limit<1 or a.offset<0:raise ValueError("limit > 0 en offset >= 0 vereist")
 df,files=read_source(a.input)
 if a.random_seed is not None: df=df.sample(frac=1,random_state=a.random_seed).reset_index(drop=True)
 batch=df.iloc[a.offset:a.offset+a.limit]
 log(f"V13 START files={len(files)} unique={len(df)} random_seed={a.random_seed} offset={a.offset} limit={a.limit}")
 companies=[];emails=[];evidence=[];sites=[]
 for i,(_,row) in enumerate(batch.iterrows(),1):
  siren=digits(row.SIREN);name=row.Bedrijfsnaam;log(f"COMPANY {i}/{len(batch)} {siren} {name}")
  try:
   status,naf,cls,cs,found=research(row)
   for c in cs:sites.append({"SIREN":siren,"Bedrijfsnaam":name,**c})
   for f in found:
    emails.append({"SIREN":siren,"Bedrijfsnaam":name,"NAF":naf,"Email":f["Email"],"Type":"ALGEMEEN_ZAKELIJK","Verification":"PUBLISHED_ON_MATCHED_PAGE","Evidence count":len(f["evidence"])})
    for u,k,s,sig in f["evidence"]:evidence.append({"SIREN":siren,"Bedrijfsnaam":name,"Email":f["Email"],"Source URL":u,"Source type":k,"Identity score":s,"Identity signals":sig})
   companies.append({"SIREN":siren,"Bedrijfsnaam":name,"Gemeente":row.get("Gemeente",""),"API status":status,"NAF":naf,"Classification":cls,"Website candidates":len(cs),"General inboxes found":len(found),"CRM status":"KLAAR VOOR CONTACT" if found else ("MAKELAAR BEVESTIGD - EMAIL NOG ZOEKEN" if cls=="AGENCE_TRANSACTION" else "NIET ALS MAKELAAR BEVESTIGD")})
   checkpoint(a.output_dir,companies,emails,evidence,sites)
   log(f"DONE {siren} NAF={naf} sites={len(cs)} inboxes={len(found)} CHECKPOINT_SAVED")
  except Exception as e:
   log(f"ERROR {siren} {type(e).__name__}: {e}")
   companies.append({"SIREN":siren,"Bedrijfsnaam":name,"API status":"ERROR","Classification":"ERROR","Error":str(e)[:250],"General inboxes found":0})
   checkpoint(a.output_dir,companies,emails,evidence,sites)
  time.sleep(.4)
 log(f"SUMMARY companies={len(companies)} agencies={sum(x.get('Classification')=='AGENCE_TRANSACTION' for x in companies)} emails={len(emails)}")
if __name__=="__main__":main()
