"""Archive source evidence and audit the 35 species listed with Eilema caniola in Larsen 2020."""
import argparse,hashlib,json,sys,time,subprocess
from pathlib import Path
from datetime import datetime,timezone
from concurrent.futures import ThreadPoolExecutor
import requests
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from review_watch_selection import baseline,add_updates
NAMES='Apterona helicoidella, Apatura ilia, Pungeleria capreolaria, Nyctobrya muralis, Idaea rusticata, Scopula virgulata, Horisme radicaria, Heliomata glarearia, Macaria artesiaria, Isturgia arenacearia, Aspitates ochrearia, Epirranthis diversata, Aplasta ononaria, Thetidia smaragdaria, Phaiogramma etruscaria, Gnophos obfuscata, Cerura erminea, Eutelia adulatrix, Rhyparia purpurata, Eilema caniola, Simplicia rectalis, Eublemma purpurina, Thysanoplusia orichalcea, Chrysodeixis acuta, Syngrapha microgamma, Aedia funesta, Cucullia lucifuga, Spodoptera cilium, Caradrina kadenii, Caradrina flavirena, Lithophane leautieri, Aporophyla australis, Conisania luteago, Hadena irregularis, Mythimna alopecuri'.split(', ')
URLS={
'dahl2016':('Dahl 2016: Eilema caniola im Ruhrgebiet und am Niederrhein, pp.146–148','https://www.ag-rh-w-lepidopterologen.de/_mGala-16_Thea/wp-content/uploads/Melanargia-28H4.pdf'),
'sh2022':('Schleswig-Holstein: Rote Liste Schmetterlinge Band 2, Anmerkung 153','https://umweltanwendungen.schleswig-holstein.de/Bestellsysteme/pdf/schmetterlinge/rl_schmetterlingebd2_2022.pdf'),
'wagner':('Wolfgang Wagner: European Lepidoptera and their ecology – Eilema caniola','https://www.pyrgus.de/Eilema_caniola_en.html'),
'sanetra2024':('Sanetra et al. 2024: Disentangling how urbanisation influences moth diversity in grasslands','https://resjournals.onlinelibrary.wiley.com/doi/full/10.1111/icad.12713'),
'lepi':('Lepiforum: Eilema caniola – Bildbelege, Bestimmung und Verbreitung','https://lepiforum.org/wiki/page/Eilema_caniola'),
'dk2020':('Erik Steen Larsen 2020: Fund af nye storsommerfugle for den danske fauna siden 2005, Lepidoptera 11(10), p.347; Inhaltsverzeichnis','https://www.lepidoptera.dk/lepidoptera.php?vol=11'),
'check2021':('Aarvik et al. 2021: Additions and corrections to the Nordic-Baltic Checklist','https://www.entomologiskforening.no/wp-content/uploads/2025/06/Aarvik-et-al-2021.pdf'),
}
def main():
 ap=argparse.ArgumentParser();ap.add_argument('--stage',type=Path,required=True);a=ap.parse_args();stage=a.stage.resolve()
 if stage.parent!=Path('/proj/boston/beta/wcr/stage') or not stage.name.startswith('watch-pilot-'):raise ValueError('Beta stage required')
 stage.mkdir(exist_ok=True);raw=stage/'source';raw.mkdir(mode=0o700,exist_ok=True)
 stamp=datetime.now(timezone.utc).isoformat();checked=stamp[:10]
 def fetch(item):
  sid,(title,url)=item;path=raw/(sid+('.pdf' if '.pdf' in url else '.html'))
  try:
   if not path.exists():
    r=requests.get(url,timeout=50,headers={'User-Agent':'WCR-beta-source-review/1.0 (beta.waldeck.se)'});r.raise_for_status()
    if 'please wait while' in r.text[:2000].lower() or 'just a moment' in r.text[:2000].lower():raise ValueError('Challenge page; source not retrieved')
    path.write_bytes(r.content)
   if path.suffix=='.pdf':subprocess.run(['pdftotext','-layout',str(path),str(path.with_suffix('.txt'))],check=True)
   return dict(id=sid,title=title,url=url,path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest(),checked_at=checked,retrieved_at=stamp)
  except Exception as e:return dict(id=sid,title=title,url=url,checked_at=checked,unavailable=str(type(e).__name__))
 sources=list(ThreadPoolExecutor(max_workers=4).map(fetch,URLS.items()))
 (stage/'source-manifest.json').write_text(json.dumps({'sources':sources},ensure_ascii=False,indent=2))
 old=json.loads(Path('/proj/boston/beta/wcr/wcr/frontend/dist/watch-pilot/pilot-data.json').read_text());visible={p['scientific_name'] for p in old['profiles']+old['references']}
 prior=Path('/proj/boston/beta/wcr/stage/watch-pilot-20261101/source/review');rows=baseline((prior/'checklist-2017.txt').read_text())
 for f in ['update-2021','update-2025']:add_updates(rows,(prior/(f+'.txt')).read_text(),f+'.pdf')
 # Explicit nomenclatural equivalents, never approximate name matching.
 aliases={'Pungeleria capreolaria':'Puengeleria capreolaria','Rhyparia purpurata':'Diacrisia purpurata'}
 def api(path,params):
  key=hashlib.sha256(json.dumps([path,params],sort_keys=True).encode()).hexdigest();p=raw/(key+'.json')
  if not p.exists():
   
   for attempt in range(5):
    time.sleep(1)
    r=requests.get('https://api.gbif.org/v1/'+path,params=params,timeout=30)
    if r.status_code==429 or r.status_code>=500:
     time.sleep(min(30, max(5,int(r.headers.get('Retry-After','5')))));continue
    r.raise_for_status();p.write_text(json.dumps(dict(url=r.url,data=r.json(),retrieved_at=stamp)));break
   if not p.exists():raise RuntimeError('Source service unavailable: '+path)
  return json.loads(p.read_text())
 def audit(name):
  checklist=rows.get(name,rows.get(aliases.get(name,''),{}));row=dict(scientific_name=name,checklist=checklist,visible=name in visible,checked_at=checked)
  if row['visible']:row['classification']='already_visible';return row
  if 'S' in checklist.get('countries',[]):row['classification']='swedish_checklist_record';return row
  match=api('species/match',dict(name=name,strict='true'))
  m=match['data'];row['match']=m;row['evidence_urls']=[match['url']]
  if m.get('matchType')!='EXACT' or m.get('rank')!='SPECIES' or m.get('order')!='Lepidoptera':row['classification']='taxon_review';return row
  key=m.get('acceptedUsageKey',m['usageKey']);row['gbif_key']=key
  se=api('occurrence/search',dict(taxonKey=key,country='SE',occurrenceStatus='PRESENT',limit=0));row['sweden_raw_count']=se['data']['count'];row['evidence_urls'].append(se['url'])
  front=api('occurrence/search',dict(taxonKey=key,country=['DK','DE','PL','LT','LV','EE'],decimalLatitude='53,60',year='2015,'+checked[:4],occurrenceStatus='PRESENT',hasCoordinate='true',hasGeospatialIssue='false',limit=0))
  row['recent_neighbour_raw_count']=front['data']['count'];row['evidence_urls'].append(front['url'])
  dk=api('occurrence/search',dict(taxonKey=key,country='DK',occurrenceStatus='PRESENT',limit=0));row['denmark_raw_count']=dk['data']['count'];row['evidence_urls'].append(dk['url'])
  row['classification']='swedish_records_to_review' if row['sweden_raw_count'] else 'candidate_needs_ecology_status_review' if row['recent_neighbour_raw_count'] else 'historical_or_sparse_front_review'
  return row
 results=[]
 for name in NAMES:
  result=audit(name);results.append(result);print(name,result['classification'],flush=True)
 audit_doc=dict(checked_at=checked,source_url=URLS['dk2020'][1],source_title=URLS['dk2020'][0],scope='All 35 species in the 2020 contents listing; names Epirranthus/Lithophana/Thysonoplusia normalized explicitly to Epirranthis/Lithophane/Thysanoplusia',limitations=['Contents listing is not the full paper. Danish presence is not proof of breeding or establishment since 2020.','GBIF counts include all licenses and unreviewed determinations; Swedish positives require review, zero is not proof of absence.','New candidate queue is not an automatic addition to the map.'],results=results)
 (stage/'danish-cohort-review.json').write_text(json.dumps(audit_doc,ensure_ascii=False,indent=2))
 for row in results:print(row['scientific_name'],row['classification'],row.get('sweden_raw_count'),row.get('recent_neighbour_raw_count'),flush=True)
 print('SOURCES',[(s['id'],s.get('unavailable','saved')) for s in sources],flush=True)
if __name__=='__main__':main()
