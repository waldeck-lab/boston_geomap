"""Add a cited Eilema caniola profile to a fresh beta-only snapshot and static copy."""
import argparse,collections,hashlib,html,json,shutil,sqlite3,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from geomap.watch_store import connect,profile,inventory,source,import_expansion_assessments
from geomap.watch_scope import get_scope
VERSION='caniola-expansion-20261219'
def read(p):return json.loads(Path(p).read_text())
def write(p,v):Path(p).write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def build(stage,baseline,seed):
 stage=stage.resolve();baseline=baseline.resolve();seed=seed.resolve()
 allowed=Path('/proj/boston/beta/wcr/stage')
 if stage.parent!=allowed or not stage.name.startswith('watch-pilot-') or not baseline.is_relative_to(allowed) or not seed.is_relative_to(allowed):raise ValueError('Isolated beta paths required')
 if (stage/'dist').exists() or (stage/'future-species.sqlite').exists():raise ValueError('Fresh output required')
 root=Path(__file__).resolve().parents[1];p=read(root/'data/watch'/f'{VERSION}.json');uid=p['id'];name=p['scientific_name']
 old=read(baseline/'watch-pilot/pilot-data.json')
 assert not any(x['id']==uid or x['scientific_name']==name for x in old['profiles']+old['references'])
 audit=read(stage/'danish-cohort-review.json');a=next(x for x in audit['results'] if x['scientific_name']==name)
 assert a['sweden_raw_count']==0 and 'S' not in a['checklist']['countries'] and a['gbif_key']==p['gbif_key']
 sources={s['id']:s for s in read(stage/'source-manifest.json')['sources']}
 required={sid for f in p['facts'] for sid in f[2]}
 if any('sha256' not in sources[s] for s in required):raise ValueError('Missing source archive or clearly labelled browser review record')
 def cite(sid):return {k:sources[sid][k] for k in ['title','url','sha256','checked_at','archive_kind'] if k in sources[sid]}
 timeline=read(stage/'timeline'/f'{uid}.json')
 assert timeline['complete_api_paging'] and not timeline['identity_conflicts'] and timeline['scientific_name']==name
 assert all(o['country']!='SE' for o in timeline['occurrences'])
 src=sqlite3.connect(seed.as_uri()+'?mode=ro',uri=True);dbpath=stage/'future-species.sqlite';dest=sqlite3.connect(dbpath);src.backup(dest);src.close();dest.close()
 db=connect(dbpath)
 with db:
  assert not db.execute('SELECT id FROM candidates WHERE id=? OR scientific_name=?',(uid,name)).fetchone()
  for sid,s in sources.items():
   if 'path' in s:
    assert digest(s['path'])==s['sha256']
    source(db,VERSION+'-'+sid,s['title'],s['url'],'Source rights retained; factual editorial summary only',VERSION,s['path'])
  evidence=dict(occurrence_scope='nordic-front',gbif_sweden_count=0,front_2015_2026_count=a['recent_neighbour_raw_count'],gbif_denmark_raw_count=a['denmark_raw_count'],checklist=a['checklist'],evidence_urls=a['evidence_urls']+[s['url'] for s in sources.values()],source_titles={s['url']:s['title'] for s in sources.values()},status_summary=p['status_summary'],review_scope_note=p['limitations'],national_record_policy='Raw GBIF counts are not expert-verified determinations, independent specimens or proof of breeding.',user_establishment_report=dict(asserted_by='Jonas Waldeck',claim='Established in Denmark since 2020',review_status='attributed_user_report_not_independently_verified',included_as_confirmed_fact=False))
  db.execute('INSERT INTO candidates VALUES(?,?,?,?,?,?,?,?)',(uid,name,'watch_candidate','not_listed_in_reviewed_sources','source-reviewed; national expert review pending',p['limitations'],None,p['gbif_key']))
  db.execute('INSERT INTO candidate_assessments VALUES(?,?,?,?,?)',(uid,'watch_candidate',p['checked_at'],p['rationale'],json.dumps(evidence,ensure_ascii=False)))
  facts=[dict(category=c,text=t,status='documented',sources=[cite(s) for s in refs],checked_at=p['checked_at']) for c,t,refs in p['facts']]
  db.execute('INSERT INTO knowledge_reviews VALUES(?,?,?)',(uid,VERSION,json.dumps(dict(version=VERSION,checked_at=p['checked_at'],scope='Documented foreign facts separate from Swedish search hypotheses; Denmark breeding date unresolved',facts=facts,source_pages_reviewed=list({s['url']:s for f in facts for s in f['sources']}.values())),ensure_ascii=False)))
  exp=dict(p['expansion']);exp['sources']=[cite(s) for s in exp.pop('source_ids')]
  expfile=stage/'expansion-assessment.json';write(expfile,dict(version=VERSION,assessments=[exp]));import_expansion_assessments(db,expfile)
  guide=dict(scientific_name=name,swedish_name='',review_status='Källgranskat underlag; svenska sökplatser är hypoteser',
   sources=[dict(id=s,**cite(s)) for s in ['sh2022','wagner','sanetra2024','lepi']],
   documented=[dict(kind='documented',category='distribution',title='Nordlig expansion',text='Dokumenterad tysk expansion och publicerad dansk förekomst; se faktaunderlagets daterade källor.',region='Tyskland och Danmark',source_ids=['sh2022','lepi'])],
   swedish_hypotheses=[dict(kind='hypothesis',title=t,text=v,region='Sverige – redaktionellt sökförslag',source_ids=['sh2022','wagner']) for t,v in p['hypotheses']],
   limitations=p['limitations'],follow_up='Dokumentera fynd och bestämningsunderlag. Svenska sökhypoteser är inte belägg för förekomst.')
  db.execute('INSERT INTO search_guides VALUES(?,?,?)',(uid,VERSION,json.dumps(guide,ensure_ascii=False)))
  db.execute('INSERT INTO species_supplements VALUES(?,?,?)',(uid,VERSION,json.dumps(dict(scientific_name=name,source_url=sources['lepi']['url'],checked_at=p['checked_at'],summary_status='editorial_summary',availability=dict(habitat=True,hosts=True,search=True),notes=dict(habitat=[],hosts=[],search=[],locations=[],uncertainties=[p['limitations']])) ,ensure_ascii=False)))
  db.execute('INSERT INTO host_associations VALUES(?,?,?,?,?,?,?,?)',(uid,'Lichens and algae','functional food group',None,'Central Europe; no Swedish breeding demonstrated',VERSION+'-sh2022','larval food on roofs; note 153','source-reviewed'))
  db.execute('INSERT INTO habitat_requirements VALUES(?,?,?,?,?,?,?,?)',(uid,'substrate','Lichen/moss-covered roofs and rocky slopes',None,'Central Europe',VERSION+'-wagner','habitat section','source-reviewed'))
  for month in p['phenology']['adult_months']:
   db.execute('INSERT INTO phenology VALUES(?,?,?,?,?,?,?)',(uid,'adult',month,p['phenology']['region'],'Published regional ecological account',VERSION+'-wagner','May to early October; peaks June and September'))
  db.execute('INSERT INTO ecological_requirements(candidate_id,property,value,region,source_id,source_field,review_status) VALUES(?,?,?,?,?,?,?)',(uid,'overwintering_stage','larva','Central Europe',VERSION+'-wagner','Life cycle','source-reviewed'))
  for code,label,sid in [('DE','Tyskland','dahl2016'),('DK','Danmark','check2021')]:
   note=dict(id=f'caniola-{code}',country_code=code,label=label,precision='country',event_year=None,temporal_status='undated',claim='Dokumenterad förekomst i landet. Konturen är en geografisk referens och inte en exakt fyndpunkt, full utbredning eller daterad etablering.',sources=[cite(sid)],checked_at=p['checked_at'],cartographic_role='geographic_reference_only')
   db.execute('INSERT INTO geographic_annotations VALUES(?,?,?)',(note['id'],uid,json.dumps(note,ensure_ascii=False)))
  note=dict(id='caniola-lauenburg-2021',country_code='DE',label='Lauenburg · regionalt förstafynd 2021',precision='city',anchor=[10.556,53.374],event_year=2021,temporal_status='dated-locality-reference',claim='Lauenburg, 5 juni 2021, Jan-Peter Demelt. Fler fynd och en andra generation noterades samma år. Markören anger orten ungefärligt och är inte fyndets koordinat.',sources=[cite('sh2022')],checked_at=p['checked_at'],anchor_role='editorial_label_anchor_not_observation',cartographic_role='geographic_reference_only')
  db.execute('INSERT INTO geographic_annotations VALUES(?,?,?)',(note['id'],uid,json.dumps(note,ensure_ascii=False)))
  for ts in timeline['sources']:
   sid=VERSION+'-gbif-'+ts['sha256'][:20]
   db.execute('INSERT INTO sources(id,title,url,license,version,sha256,retrieved_at) VALUES(?,?,?,?,?,?,?)',(sid,'GBIF: avgränsad licensierad fyndsökning '+name,ts['url'],'Individual record CC0 1.0 / CC BY 4.0',VERSION,ts['sha256'],ts['retrieved_at']))
  sid=VERSION+'-gbif-'+timeline['sources'][0]['sha256'][:20]
  for o in timeline['occurrences']:
   if o['year']<2000 or o['date_precision']!='day' or '/' in o['event_date']:continue
   db.execute('INSERT INTO occurrences(occurrence_uid,candidate_id,country,latitude,longitude,uncertainty_m,event_date,year,month,life_stage,license,source_id,quality_flags) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(o['occurrence_uid'],uid,o['country'],o['latitude'],o['longitude'],o['uncertainty_m'],o['event_date'],o['year'],o['month'],o['life_stage'],o['license'],sid,'[]'))
   oid=db.execute('SELECT id FROM occurrences WHERE occurrence_uid=?',(o['occurrence_uid'],)).fetchone()[0]
   for key in o['gbif_keys'].split(','):db.execute('INSERT INTO occurrence_records VALUES(?,?,?,?,?)',('GBIF',key,oid,','.join(o['dataset_keys']),o['occurrence_uid']))
  assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok' and not db.execute('PRAGMA foreign_key_check').fetchall()
  out=profile(db,uid)
 image=stage/'images/eilema-caniola.jpg';meta=next(iter(read(stage/'source/commons-image.json')['query']['pages'].values()))['imageinfo'][0]
 assert meta['extmetadata']['LicenseShortName']['value']=='CC BY 2.0'
 im=dict(scientific_name=name,candidate_id=uid,filename=image.name,local_path='images/'+image.name,sha256=digest(image),bytes=image.stat().st_size,provider='Wikimedia Commons / Flickr',title='Hoary Footman – Eilema caniola',source_page=meta['descriptionurl'],original_source_url='https://www.flickr.com/photos/33398884@N03/50309673942/',original_source_label='Ben Sale, Flickr (3 August 2020)',original_url=meta['url'],download_url=meta['url'],reviewed_at=p['checked_at'],review_status='provider_identity_license_and_image_visually_reviewed',alt='Eilema caniola i vila, fotograferad av Ben Sale',selection_note='Tydlig sidobild av hel fjäril, identifierad som Eilema caniola av bildkällan; ingen oberoende genital- eller DNA-bestämning.',modifications='Originalets JPEG sparad oförändrad; ingen beskärning eller retusch.',identity_basis='Commons/Flickr taxon attribution and visual review',author='Ben Sale',license='CC BY 2.0',license_url='https://creativecommons.org/licenses/by/2.0/',credit='Ben Sale · CC BY 2.0 · Flickr / Wikimedia Commons')
 out.update(family=p['family'],family_source=dict(title='GBIF exact species match',url=a['evidence_urls'][0]),image=im,occurrence_scope=get_scope('nordic-front'))
 old['profiles'].append(out);old['inventory'] += [r for r in inventory(db) if r['id']==uid]
 old['sources'] += [dict(r) for r in db.execute('SELECT * FROM sources WHERE version=? ORDER BY id',(VERSION,))]
 old['generated_at']=p['checked_at']+'T00:00:00+00:00';old['batch_review_note']='Eilema caniola reviewed 2026-12-19; previous species profiles and histories preserved.'
 db.close()
 shutil.copytree(baseline,stage/'dist');public=stage/'dist/watch-pilot';write(public/'pilot-data.json',old);write(stage/'pilot-export.json',old)
 shutil.copy2(image,public/'images'/image.name);images=read(public/'images/manifest.json');images['images'].append(im);images['version']=VERSION;write(public/'images/manifest.json',images)
 manifest=read(public/'timeline/manifest.json');manifest['profiles']+=read(stage/'timeline/manifest.json')['profiles'];manifest.setdefault('batch_updates',[]).append(dict(as_of=p['checked_at'],candidate_ids=[uid]));write(public/'timeline/manifest.json',manifest);shutil.copy2(stage/'timeline'/f'{uid}.json',public/'timeline'/f'{uid}.json')
 # Public, portable audit without raw source pages or unlicensed occurrence coordinates.
 audit['results']=[dict(r,classification='added_to_beta',published_profile_id=uid) if r['scientific_name']==name else r for r in audit['results']]
 audit['omission_analysis']={'Eilema caniola':'The original candidate pool required a name in Lepidoptera–Plant Associations in Europe.csv. Eilema caniola is absent there, so checklist presence could not reach assessment. Missing host-matrix coverage is not biological exclusion.','other_cases':'Earlier queue already records map-license selection bias; all-license presence is screened independently here. No claim that every absent species shares the same cause.'}
 write(public/'danish-cohort-review.json',audit)
 labels={'already_visible':'Redan i vyn','added_to_beta':'Tillagd i beta','swedish_checklist_record':'Svenskt fynd i checklista','swedish_records_to_review':'Svenska råposter: granskning krävs','candidate_needs_ecology_status_review':'Bevakningskandidat: fördjupning krävs','historical_or_sparse_front_review':'Glest/historiskt underlag: granskning','taxon_review':'Taxon behöver granskas'}
 rows=[]
 for r in audit['results']:
  link='index.html?species='+r['scientific_name'].replace(' ','%20') if r['classification'] in ['already_visible','added_to_beta'] else 'https://www.gbif.org/species/'+str(r.get('gbif_key',''))
  rows.append('<tr><td><a href="'+html.escape(link,quote=True)+'"><i>'+html.escape(r['scientific_name'])+'</i></a></td><td>'+html.escape(labels[r['classification']])+'</td><td>'+str(r.get('sweden_raw_count','—'))+'</td><td>'+str(r.get('recent_neighbour_raw_count','—'))+'</td></tr>')
 report='<!doctype html><html lang="sv"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Danska bevakningsarter – källgranskning</title><style>body{font:16px/1.5 system-ui;max-width:1100px;margin:2rem auto;padding:0 1rem;color:#213547;background:#f5f7fa}table{border-collapse:collapse;width:100%;background:white}td,th{padding:.65rem;border-bottom:1px solid #ddd;text-align:left}a{color:#176585}h1{line-height:1.2}</style><p><a href="index.html">← På väg hit</a></p><h1>Danska bevakningsarter: 35 jämförda</h1><p>Granskat '+p['checked_at']+'. <a href="'+audit['source_url']+'">Larsen 2020, artikelns innehållsförteckning</a>. Svenska fynd i en checklista är inte samma sak som bofasthet. GBIF-råposter kräver bestämningskontroll; noll träffar bevisar inte frånvaro. Saknade kandidater får inga automatiska expansionsflaggor.</p><p><strong>Varför missades caniola?</strong> Det första urvalet krävde täckning i en värdväxtmatris. Arten saknas där och nådde därför inte granskningen. Den spärren är inte ett biologiskt skäl att utesluta en art.</p><table><thead><tr><th>Art</th><th>Bedömning</th><th>Svenska GBIF-råposter</th><th>Grannlandsråposter 2015–2026, 53–60°N</th></tr></thead><tbody>'+''.join(rows)+'</tbody></table><p><a href="danish-cohort-review.json">Källor, avgränsningar och granskningsdata (JSON)</a></p></html>'
 (public/'danish-cohort-review.html').write_text(report)
 (stage/'previous-static-target.txt').write_text(str(baseline)+'\n')
 verify(stage,baseline)
def verify(stage,baseline):
 public=stage/'dist/watch-pilot';old=read(baseline/'watch-pilot/pilot-data.json');new=read(public/'pilot-data.json')
 assert new['profiles'][:-1]==old['profiles'] and new['references']==old['references']
 p=new['profiles'][-1];assert p['scientific_name']=='Eilema caniola' and p['expansion']['high_interest'] and p['expansion']['status']=='documented_range_expansion'
 for f in p['knowledge_review']['facts']:assert f['sources'] and all(s.get('sha256') and s.get('url') for s in f['sources'])
 assert all(x['kind']=='hypothesis' and x['region'].startswith('Sverige') for x in p['search_guide']['swedish_hypotheses'])
 assert all(o['country']!='SE' for o in p['occurrences'])
 for path in baseline.rglob('*'):
  if path.is_file() and path.relative_to(baseline).as_posix() not in ['watch-pilot/pilot-data.json','watch-pilot/timeline/manifest.json','watch-pilot/images/manifest.json']:
   assert digest(path)==digest(stage/'dist'/path.relative_to(baseline)),str(path)
 report=read(public/'danish-cohort-review.json');assert len(report['results'])==35
 counts=dict(collections.Counter(r['classification'] for r in report['results']))
 summary=dict(version=VERSION,profiles=len(new['profiles']),references=len(new['references']),preserved_profiles=len(old['profiles']),new_species=p['scientific_name'],new_candidate_id=p['id'],timeline_unique_records=read(public/'timeline/98.json')['unique_records'],cohort_counts=counts,sqlite_integrity='passed',previous_static_target=str(baseline),unrelated_static_files='byte-preserved')
 write(stage/'publication-summary.json',summary);print(json.dumps(summary,ensure_ascii=False,indent=2))
if __name__=='__main__':
 ap=argparse.ArgumentParser();ap.add_argument('--stage',type=Path,required=True);ap.add_argument('--baseline',type=Path,required=True);ap.add_argument('--seed',type=Path);ap.add_argument('--verify-only',action='store_true');a=ap.parse_args()
 if a.verify_only:verify(a.stage,a.baseline)
 else:build(a.stage,a.baseline,a.seed)
