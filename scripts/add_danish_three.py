"""Add three approved source-reviewed profiles to an isolated beta knowledge/static snapshot."""
import argparse,collections,csv,hashlib,html,json,re,shutil,sqlite3,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from geomap.watch_store import connect,profile,inventory,source,import_expansion_assessments
from geomap.watch_scope import get_scope
VERSION='danish-three-20261219'
def read(p):return json.loads(Path(p).read_text())
def write(p,v):Path(p).write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def build(stage,baseline,seed):
 stage=stage.resolve();baseline=baseline.resolve();seed=seed.resolve();allowed=Path('/proj/boston/beta/wcr/stage')
 assert stage.parent==allowed and stage.name.startswith('watch-pilot-') and baseline.is_relative_to(allowed) and seed.is_relative_to(allowed)
 if (stage/'dist').exists() or (stage/'future-species.sqlite').exists():raise ValueError('Fresh beta output required')
 root=Path(__file__).resolve().parents[1];batch=read(root/'data/watch'/f'{VERSION}.json');old=read(baseline/'watch-pilot/pilot-data.json')
 sources={s['id']:s for s in read(stage/'source-manifest.json')['sources']}
 audit=read(baseline/'watch-pilot/danish-cohort-review.json')
 new_ids={p['id'] for p in batch['profiles']};names={p['scientific_name'] for p in batch['profiles']}
 assert new_ids=={99,100,101} and len(names)==3
 assert not any(x['id'] in new_ids or x['scientific_name'] in names for x in old['profiles']+old['references'])
 required=set()
 for p in batch['profiles']:
  for f in p['facts']:required.update(f[2])
  required.update(s for _,_,s in p['hosts']);required.update(s for _,_,s in p['countries']);required.update(x[-1] for x in p['localities'])
  if p['swedish_name']:required.add(p['scientific_name'].lower().replace(' ','-')+'-nrm')
 for sid in required:
  s=sources[sid];assert s.get('review_status')!='excluded_taxon_mismatch' and s.get('path') and sha(s['path'])==s['sha256'],sid
 def cite(sid):return {k:sources[sid][k] for k in ['title','url','sha256','checked_at','archive_kind'] if k in sources[sid]}
 src=sqlite3.connect(seed.as_uri()+'?mode=ro',uri=True);dest=sqlite3.connect(stage/'future-species.sqlite');src.backup(dest);src.close();dest.close()
 db=connect(stage/'future-species.sqlite');new=[]
 with db:
  for sid in required:
   s=sources[sid];source(db,VERSION+'-'+sid,s['title'],s['url'],'Source rights retained; editorial factual summary only',VERSION,s['path'])
  for p in batch['profiles']:
   name=p['scientific_name'];uid=p['id'];slug=name.lower().replace(' ','-');a=next(x for x in audit['results'] if x['scientific_name']==name)
   assert a['sweden_raw_count']==0 and 'S' not in a['checklist']['countries'] and a['gbif_key']==p['gbif_key']
   t=read(stage/'timeline'/f'{uid}.json');assert t['complete_api_paging'] and not t['identity_conflicts'] and t['scientific_name']==name
   # This source review has no licensed point records; do not substitute literature coordinates.
   assert t['unique_records']==0 and not t['occurrences']
   assert not db.execute('SELECT id FROM candidates WHERE id=? OR scientific_name=?',(uid,name)).fetchone()
   db.execute('INSERT INTO candidates VALUES(?,?,?,?,?,?,?,?)',(uid,name,'watch_candidate','not_listed_in_reviewed_sources','source-reviewed; national expert review pending',p['limitations'],None,p['gbif_key']))
   evidence=dict(occurrence_scope='nordic-front',gbif_sweden_count=0,front_2015_2026_count=a['recent_neighbour_raw_count'],gbif_denmark_raw_count=a['denmark_raw_count'],checklist=a['checklist'],evidence_urls=a['evidence_urls']+[sources[s]['url'] for f in p['facts'] for s in f[2]],source_titles={s['url']:s['title'] for s in sources.values()},status_summary=p['status_summary'],review_scope_note=p['limitations'],national_record_policy='Raw GBIF counts are not independently verified specimens or proof of breeding.',licensed_query_records=0)
   db.execute('INSERT INTO candidate_assessments VALUES(?,?,?,?,?)',(uid,'watch_candidate',batch['checked_at'],p['rationale'],json.dumps(evidence,ensure_ascii=False)))
   if p['swedish_name']:db.execute('INSERT INTO vernacular_names VALUES(?,?,?,?,?)',(uid,p['swedish_name'],'sv',VERSION+'-'+slug+'-nrm',name))
   facts=[dict(category=c,text=text,status='documented',sources=[cite(s) for s in ids],checked_at=batch['checked_at']) for c,text,ids in p['facts']]
   db.execute('INSERT INTO knowledge_reviews VALUES(?,?,?)',(uid,VERSION,json.dumps(dict(version=VERSION,checked_at=batch['checked_at'],scope='Regional ecology and dates; Swedish search hypotheses remain separate',facts=facts,source_pages_reviewed=list({s['url']:s for f in facts for s in f['sources']}.values())),ensure_ascii=False)))
   if p.get('expansion'):
    e=dict(p['expansion']);e['sources']=[cite(s) for s in e.pop('source_ids')];ef=stage/'expansion-assessment.json';write(ef,dict(version=VERSION,assessments=[e]));assert import_expansion_assessments(db,ef)==1
   guideids=list(dict.fromkeys([s for f in p['facts'] for s in f[2]]))
   guide=dict(scientific_name=name,swedish_name=p['swedish_name'],review_status='Källgranskat; svenska sökplatser är hypoteser',
    sources=[dict(id=s,**cite(s)) for s in guideids],documented=[],
    swedish_hypotheses=[dict(kind='hypothesis',title=title,text=text,region='Sverige – redaktionellt sökförslag',source_ids=guideids) for title,text in p['hypotheses']],
    limitations=p['limitations'],follow_up='Dokumentera datum, plats, miljö, stadium, metod och bestämningsunderlag. Följ upp möjliga nya svenska fynd med specialistgranskning och ordinarie fyndrapportering.')
   db.execute('INSERT INTO search_guides VALUES(?,?,?)',(uid,VERSION,json.dumps(guide,ensure_ascii=False)))
   db.execute('INSERT INTO species_supplements VALUES(?,?,?)',(uid,VERSION,json.dumps(dict(scientific_name=name,source_url=sources[slug+'-lepi']['url'],checked_at=batch['checked_at'],summary_status='editorial_summary',availability=dict(habitat=True,hosts=True,search=True),notes=dict(habitat=[],hosts=[],search=[],locations=[],uncertainties=p['gaps'])),ensure_ascii=False)))
   for plant,rank,sid in p['hosts']:
    db.execute('INSERT INTO host_associations VALUES(?,?,?,?,?,?,?,?)',(uid,plant,rank,None,'Foreign published account; Swedish use unverified',VERSION+'-'+sid,'Dry oak leaves, not living foliage' if uid==101 else 'Published larval food example; not a Swedish primary host','source-reviewed'))
   db.execute('INSERT INTO habitat_requirements VALUES(?,?,?,?,?,?,?,?)',(uid,'published_description',next(f[1] for f in p['facts'] if f[0]=='habitat'),None,'Foreign regional account',VERSION+'-'+next(f[2][0] for f in p['facts'] if f[0]=='habitat'),'Reviewed habitat section; adult site is not automatically larval microhabitat','source-reviewed'))
   ph=p['phenology']
   for month in ph['months']:db.execute('INSERT INTO phenology VALUES(?,?,?,?,?,?,?)',(uid,'adult',month,ph['region'],ph['evidence_type'],VERSION+'-'+ph['source_id'],'Published adult period / field event examples; preserve regional scope'))
   if uid==101:db.execute('INSERT INTO ecological_requirements(candidate_id,property,value,region,source_id,source_field,review_status) VALUES(?,?,?,?,?,?,?)',(uid,'pupation_site','Between spun leaves at ground level','NRM account; Sweden unverified',VERSION+'-simplicia-rectalis-nrm','NRM adult species account updated2015','source-reviewed'))
   for code,label,sid in p['countries']:
    note=dict(id=f'{VERSION}-{uid}-{code}',country_code=code,label=label,precision='country',event_year=None,temporal_status='undated',claim='Källbelagd förekomst i landet. Konturen är en geografisk referens, inte ett exakt fynd, full utbredning eller daterad etablering.',sources=[cite(sid)],checked_at=batch['checked_at'],cartographic_role='geographic_reference_only')
    db.execute('INSERT INTO geographic_annotations VALUES(?,?,?)',(note['id'],uid,json.dumps(note,ensure_ascii=False)))
   for i,(code,label,anchor,year,claim,sid) in enumerate(p['localities']):
    note=dict(id=f'{VERSION}-{uid}-locality-{i}',country_code=code,label=label,precision='city',anchor=anchor,event_year=year,temporal_status='dated-locality-reference',claim=claim,sources=[cite(sid)],checked_at=batch['checked_at'],anchor_role='editorial_label_anchor_not_observation',cartographic_role='geographic_reference_only')
    db.execute('INSERT INTO geographic_annotations VALUES(?,?,?)',(note['id'],uid,json.dumps(note,ensure_ascii=False)))
   for ts in t['sources']:
    sid=VERSION+'-gbif-'+ts['sha256'][:20]
    db.execute('INSERT OR IGNORE INTO sources(id,title,url,license,version,sha256,retrieved_at) VALUES(?,?,?,?,?,?,?)',(sid,'GBIF: licensed bounded query '+name,ts['url'],'CC0/CC BY query; no eligible records',VERSION,ts['sha256'],ts['retrieved_at']))
   out=profile(db,uid);out.update(family=p['family'],family_source=dict(title='Exact GBIF species match, review2026-12-19',url=a['evidence_urls'][0]),image=p['image'],occurrence_scope=get_scope('nordic-front'));new.append(out)
  assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok' and not db.execute('PRAGMA foreign_key_check').fetchall()
 old['profiles']+=new;old['inventory'] += [r for r in inventory(db) if r['id'] in new_ids];old['sources'] += [dict(r) for r in db.execute('SELECT * FROM sources WHERE version=? ORDER BY id',(VERSION,))]
 old['generated_at']=batch['checked_at']+'T00:00:00+00:00';old['batch_review_note']='Three Danish-cohort profiles reviewed2026-12-19; previous profiles and timelines preserved.';db.close()
 shutil.copytree(baseline,stage/'dist');pub=stage/'dist/watch-pilot';write(pub/'pilot-data.json',old);write(stage/'pilot-export.json',old)
 im=read(pub/'images/manifest.json');im['images'] += [p['image'] for p in batch['profiles']];im['version']=VERSION;write(pub/'images/manifest.json',im)
 tm=read(pub/'timeline/manifest.json');tm['profiles']+=read(stage/'timeline/manifest.json')['profiles'];tm.setdefault('batch_updates',[]).append(dict(as_of=batch['checked_at'],candidate_ids=sorted(new_ids)));write(pub/'timeline/manifest.json',tm)
 for p in batch['profiles']:
  shutil.copy2(stage/'images'/p['image']['filename'],pub/p['image']['local_path']);shutil.copy2(stage/'timeline'/f"{p['id']}.json",pub/'timeline'/f"{p['id']}.json")
 # Preserve and extend the review trail when the prior host gap is resolved by a new source.
 report=read(pub/'danish-candidates-review.json');sr=next(r for r in report['reviews'] if r['scientific_name']=='Simplicia rectalis');before=sr['hosts']['text'];after=next(f[1] for p in batch['profiles'] if p['id']==101 for f in p['facts'] if f[0]=='hosts')
 sr['hosts']=dict(text=after,sources=['simplicia-rectalis-nrm']);sr['caveats']=[x for x in sr['caveats'] if 'Brist på larvekologiskt' not in x];sr['caveats'].append('NRM:s äldre uppgift om torra eklöv är nu införd; modern ekologisk komplettering och svensk validering återstår.')
 report.setdefault('updates',[]).append(dict(at=batch['checked_at'],scientific_name='Simplicia rectalis',field='hosts',before=before,after=after,source=cite('simplicia-rectalis-nrm')))
 report['sources'].append(dict(id='simplicia-rectalis-nrm',**cite('simplicia-rectalis-nrm')))
 for r in report['reviews']:
  if r['scientific_name'] in names:r['published_profile_id']=next(p['id'] for p in new if p['scientific_name']==r['scientific_name']);r['published_review_version']=VERSION
 write(pub/'danish-candidates-review.json',report)
 text=(pub/'danish-candidates-review.html').read_text();text=text.replace(html.escape(before),html.escape(after),1)
 marker='<main id="top">';notice='<p><strong>Uppdatering2026-12-19:</strong> Tre artprofiler är nu införda i beta. <a href="index.html?species=Idaea%20rusticata">Brunbandad lövmätare</a> · <a href="index.html?species=Aporophyla%20australis">Aporophyla australis</a> · <a href="index.html?species=Simplicia%20rectalis">Raklinjesprötfly</a>. <a href="'+html.escape(sources['simplicia-rectalis-nrm']['url'],quote=True)+'">NRM:s födouppgift för raklinjesprötfly</a> kompletterar den tidigare kunskapsluckan. Ursprung och ändring är sparade i granskningsdata.</p>'
 text=text.replace(marker,marker+notice,1);text=text.replace('Brist på larvekologiskt underlag kvarstår.','NRM:s äldre uppgift om torra eklöv är nu införd; modern ekologisk komplettering och svensk validering återstår.',1);(pub/'danish-candidates-review.html').write_text(text)
 for r in audit['results']:
  if r['scientific_name'] in names:r.update(classification='added_to_beta',published_profile_id=next(p['id'] for p in new if p['scientific_name']==r['scientific_name']),published_review_version=VERSION,map_profile_added=True)
 write(pub/'danish-cohort-review.json',audit)
 text=(pub/'danish-cohort-review.html').read_text()
 for p in batch['profiles']:
  pattern=r'<tr><td><a href="[^"]*"><i>'+re.escape(p['scientific_name'])+r'</i></a></td><td>[^<]*</td>'
  replacement='<tr><td><a href="index.html?species='+p['scientific_name'].replace(' ','%20')+'"><i>'+html.escape(p['scientific_name'])+'</i></a></td><td>Tillagd i beta</td>'
  text,n=re.subn(pattern,lambda m:replacement,text);assert n==1
 (pub/'danish-cohort-review.html').write_text(text)
 # Update NRM screen rows only for the two NRM-listed species and keep original screening.
 nrm=read(pub/'nrm-review.json')
 for r in nrm['results']:
  if r['page_name'] in names:
   r.setdefault('screening_status_before_publication',r['status']);r.update(status='already_visible',published_profile_id=next(p['id'] for p in new if p['scientific_name']==r['page_name']),published_review_version=VERSION,shown_as=r['page_name'])
 nrm['counts']=dict(collections.Counter(r['status'] for r in nrm['results']))
 write(pub/'nrm-review.json',nrm)
 with (pub/'nrm-review.csv').open('w',encoding='utf-8-sig',newline='') as stream:
  writer=csv.writer(stream,delimiter=';');writer.writerow(['scientific_name','swedish_name','family','status','screening_status','published_profile_id','sweden_raw_records','neighbour_raw_records','nrm_urls','evidence_urls'])
  for r in sorted(nrm['results'],key=lambda x:(x.get('family') or '',x['page_name'])):writer.writerow([r['page_name'],r.get('swedish_name',''),r.get('family',''),r['status'],r.get('screening_status_before_publication',''),r.get('published_profile_id',''),r.get('sweden_count'),r.get('recent_neighbour_count'),' | '.join(r['source_urls']),' | '.join(r['evidence_urls'])])
 (stage/'previous-static-target.txt').write_text(str(baseline)+'\n');verify(stage,baseline)
def verify(stage,baseline):
 pub=stage/'dist/watch-pilot';old=read(baseline/'watch-pilot/pilot-data.json');new=read(pub/'pilot-data.json');added=new['profiles'][-3:]
 assert new['profiles'][:-3]==old['profiles'] and new['references']==old['references'] and {x['id'] for x in added}=={99,100,101}
 assert [x['id'] for x in added if (x.get('expansion') or {}).get('high_interest')]==[99]
 for p in added:
  assert p['image']['sha256']==sha(pub/p['image']['local_path'])
  assert not p['occurrences'] and not read(pub/'timeline'/f"{p['id']}.json")['occurrences']
  assert p['geographic_notes'] and all(n['cartographic_role']=='geographic_reference_only' for n in p['geographic_notes'])
  assert all(f['sources'] and all(s.get('sha256') for s in f['sources']) for f in p['knowledge_review']['facts'])
  assert all(x['kind']=='hypothesis' and x['region'].startswith('Sverige') for x in p['search_guide']['swedish_hypotheses'])
 assert any('torra eklöv' in f['text'] for p in added if p['id']==101 for f in p['knowledge_review']['facts'] if f['category']=='hosts')
 changes={'watch-pilot/pilot-data.json','watch-pilot/timeline/manifest.json','watch-pilot/images/manifest.json','watch-pilot/danish-candidates-review.html','watch-pilot/danish-candidates-review.json','watch-pilot/danish-cohort-review.json','watch-pilot/danish-cohort-review.html','watch-pilot/nrm-review.json','watch-pilot/nrm-review.csv'}
 for f in baseline.rglob('*'):
  if f.is_file() and str(f.relative_to(baseline)) not in changes:assert sha(f)==sha(stage/'dist'/f.relative_to(baseline)),str(f)
 write(stage/'verification.json',dict(version=VERSION,profiles=len(new['profiles']),references=len(new['references']),preserved_profiles=len(old['profiles']),added=[p['scientific_name'] for p in added],high_interest_added=['Idaea rusticata'],licensed_point_records_added=0,geographic_references_added=sum(len(p['geographic_notes']) for p in added),images=3,unrelated_static_bytes_preserved=True))
 print(json.dumps(read(stage/'verification.json'),ensure_ascii=False,indent=2))
if __name__=='__main__':
 ap=argparse.ArgumentParser();ap.add_argument('--stage',type=Path,required=True);ap.add_argument('--baseline',type=Path,required=True);ap.add_argument('--seed',type=Path);ap.add_argument('--verify-only',action='store_true');a=ap.parse_args()
 if a.verify_only:verify(a.stage,a.baseline)
 else:build(a.stage,a.baseline,a.seed)
