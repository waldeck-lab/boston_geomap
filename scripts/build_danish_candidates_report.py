"""Publish the nine-species desk review as beta report content only; preserve map/app data."""
import collections,hashlib,html,json,shutil
from pathlib import Path
ROOT=Path('/proj/boston/beta/wcr/stage/watch-pilot-danish-review-20261219')
BASE=Path('/proj/boston/beta/wcr/stage/watch-pilot-caniola-20261219/dist')
GEO=Path(__file__).resolve().parents[1]
def read(p):return json.loads(p.read_text())
def write(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def build():
 data=read(GEO/'data/watch/danish-candidates-review-20261219.json');manifest=read(ROOT/'source-manifest.json');sources={s['id']:s for s in manifest['sources']}
 assert len(data['reviews'])==9 and sum(bool(r['proposed_high_interest']) for r in data['reviews'])==1
 used=set()
 for r in data['reviews']:
  for field in ['distribution','habitat','hosts','phenology']:
   assert r[field]['text'] and r[field]['sources']
   for sid in r[field]['sources']:
    s=sources[sid];assert s.get('review_status')!='excluded_taxon_mismatch'
    assert s.get('path') and sha(Path(s['path']))==s['sha256'],sid
    used.add(sid)
 data['sources']=[{k:s[k] for k in ['id','title','url','sha256','checked_at','archive_kind','review_status','reason'] if k in s} for sid,s in sources.items() if sid in used]
 data['rejected_sources']=[{k:s[k] for k in ['id','title','url','sha256','checked_at','review_status','reason'] if k in s} for s in sources.values() if s.get('review_status')=='excluded_taxon_mismatch']
 write(GEO/'data/watch/danish-candidates-review-20261219.json',data)
 if (ROOT/'dist').exists():raise ValueError('Refuse to replace an existing report publication')
 shutil.copytree(BASE,ROOT/'dist');pub=ROOT/'dist/watch-pilot'
 write(pub/'danish-candidates-review.json',data)
 esc=html.escape
 def cite(ids):
  return ' · '.join('<a href="'+esc(sources[s]['url'],quote=True)+'" target="_blank" rel="noopener noreferrer">'+esc(sources[s]['title'])+'</a>' for s in ids)
 nav=''.join('<li><a href="#'+r['scientific_name'].lower().replace(' ','-')+'"><i>'+esc(r['scientific_name'])+'</i></a> — '+esc(r['decision'])+'</li>' for r in data['reviews'])
 cards=[]
 for r in data['reviews']:
  sections=[]
  for field,label in [('distribution','Utbredning och förändring'),('habitat','Biotop / habitat'),('hosts','Larvföda'),('phenology','Fenologi')]:
   f=r[field];sections.append('<section><h3>'+label+'</h3><p>'+esc(f['text'])+'</p><p class="sources">'+cite(f['sources'])+'</p></section>')
  cards.append('<article id="'+r['scientific_name'].lower().replace(' ','-')+'"><h2><i>'+esc(r['scientific_name'])+'</i></h2><p class="family">'+esc(r['family'])+'</p><p class="badge">'+esc(r['decision'])+'</p>'+''.join(sections)+'<section class="hypothesis"><h3>Svenskt sökförslag · hypotes</h3><p>'+esc(r['swedish_search_hypothesis'])+'</p></section><details><summary>Osäkerheter och nästa kontroll</summary><ul>'+''.join('<li>'+esc(c)+'</li>' for c in r['caveats'])+'</ul></details><p><a href="#top">Till översikten ↑</a></p></article>')
 page='<!doctype html><html lang="sv"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Nio danska bevakningskandidater · WCR beta</title><style>body{font:16px/1.6 system-ui;color:#203447;background:#f2f5f8;max-width:1000px;margin:2rem auto;padding:0 1rem}a{color:#176585}h1,h2,h3{line-height:1.25}h1{font-size:2rem}h3{margin-bottom:.4rem}p{margin-top:.4rem}article{background:#fff;border:1px solid #dce4ec;border-radius:16px;margin:1.8rem 0;padding:1.6rem;scroll-margin-top:1rem}.badge{display:inline-block;background:#e8effb;padding:.4rem .8rem;border-radius:8px}.family,.sources{font-size:.85rem;color:#526577}.hypothesis{background:#fff7df;padding:.7rem 1rem;border-radius:8px}li{margin:.5rem 0}details{margin-top:1rem}nav{background:#fff;padding:1rem 1.5rem;border-radius:12px}@media(max-width:600px){article{padding:1rem}h1{font-size:1.5rem}}</style><main id="top"><p><a href="index.html">← På väg hit</a> · <a href="danish-cohort-review.html">Alla 35 granskade arter</a></p><h1>Nio danska bevakningskandidater</h1><p>Granskat '+data['checked_at']+'. '+esc(data['scope'])+'</p><nav aria-label="Artöversikt"><ul>'+nav+'</ul></nav><details><summary>Granskningens avgränsningar</summary><ul>'+''.join('<li>'+esc(x)+'</li>' for x in data['limitations'])+'</ul></details>'+''.join(cards)+'<p><a href="danish-candidates-review.json">Granskningsdata och källfingeravtryck (JSON)</a></p></main></html>'
 (pub/'danish-candidates-review.html').write_text(page)
 cohort=read(pub/'danish-cohort-review.json')
 for row in cohort['results']:
  match=next((r for r in data['reviews'] if r['scientific_name']==row['scientific_name']),None)
  if match:row.update(deep_review_version=data['version'],deep_review_decision=match['decision'],deep_review_url='danish-candidates-review.html#'+match['scientific_name'].lower().replace(' ','-'),proposed_high_interest=match['proposed_high_interest'],map_profile_added=False)
 write(pub/'danish-cohort-review.json',cohort)
 old_html=(pub/'danish-cohort-review.html').read_text();insert='<p><strong>Fördjupningen är klar:</strong> <a href="danish-candidates-review.html">Bedömningar av de nio kvarvarande kandidaterna – habitat, fenologi, sökförslag och källor</a>. Tabellen nedan bevarar första screeningens klassificering; ny bedömning finns i fördjupningen.</p>'
 old_html=old_html.replace('<table>',insert+'<table>',1);(pub/'danish-cohort-review.html').write_text(old_html)
 changed={'watch-pilot/danish-cohort-review.html','watch-pilot/danish-cohort-review.json'}
 for f in BASE.rglob('*'):
  if f.is_file() and str(f.relative_to(BASE)) not in changed:assert sha(f)==sha(ROOT/'dist'/f.relative_to(BASE)),str(f)
 assert read(pub/'pilot-data.json')==read(BASE/'watch-pilot/pilot-data.json')
 assert read(pub/'timeline/manifest.json')==read(BASE/'watch-pilot/timeline/manifest.json')
 (ROOT/'previous-static-target.txt').write_text(str(BASE)+'\n')
 result=dict(version=data['version'],reviewed=9,proposed_high_interest=['Idaea rusticata'],new_map_profiles=0,all_species_map_timeline_and_application_bytes_preserved=True,source_count=len(used),rejected_mismatched_source='Idaea rusticata Wagner URL returned Idaea atlantica',previous_static=str(BASE))
 write(ROOT/'verification.json',result);print(json.dumps(result,ensure_ascii=False,indent=2))
if __name__=='__main__':build()
