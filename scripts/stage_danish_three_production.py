"""Stage only the three user-approved watch profiles over the current production baseline."""
import hashlib,json,shutil,sqlite3
from pathlib import Path
ROOT=Path('/proj/boston/releases/v2-20261103T104355Z')
BETA=Path('/proj/boston/beta/wcr/stage/watch-pilot-danish-three-20261219')
OUT=ROOT/'patches/v2.0.6-danish-three'
LIVE=ROOT/'wcr/frontend/dist'
VERSION='danish-three-20261219'
IDS={99,100,101}
NAMES={'Idaea rusticata','Aporophyla australis','Simplicia rectalis'}
def read(p):return json.loads(p.read_text())
def write(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def stage():
 baseline=ROOT/'patches/v2.0.6-caniola/dist'
 assert LIVE.is_symlink() and LIVE.resolve()==baseline
 assert not OUT.exists()
 old=read(baseline/'watch-pilot/pilot-data.json');beta=read(BETA/'dist/watch-pilot/pilot-data.json')
 selected=[p for p in beta['profiles'] if p['id'] in IDS]
 assert len(selected)==3 and {p['scientific_name'] for p in selected}==NAMES
 assert not any(p['id'] in IDS or p['scientific_name'] in NAMES for p in old['profiles']+old['references'])
 assert {p['id'] for p in selected if (p.get('expansion') or {}).get('high_interest')}=={99}
 assert all(not p['occurrences'] and p['image'] and p['knowledge_review']['facts'] for p in selected)
 OUT.mkdir();shutil.copytree(baseline,OUT/'dist');pub=OUT/'dist/watch-pilot'
 old['profiles']+=selected;old['inventory'] += [p for p in beta['inventory'] if p['id'] in IDS]
 existing_sources={s['id'] for s in old['sources']}
 old['sources'] += [s for s in beta['sources'] if s['version']==VERSION and s['id'] not in existing_sources]
 old['generated_at']=beta['generated_at'];old.setdefault('content_updates',[]).append(dict(version=VERSION,candidate_ids=sorted(IDS),source_commit='73c9a4b',scope='Three approved species only; application/static baseline preserved'))
 write(pub/'pilot-data.json',old)
 expected_added=set()
 for directory in ['images','timeline']:
  m=read(pub/directory/'manifest.json');bm=read(BETA/'dist/watch-pilot'/directory/'manifest.json');key='images' if directory=='images' else 'profiles'
  additions=[p for p in bm[key] if p['candidate_id'] in IDS];assert len(additions)==3
  m[key]+=additions
  if directory=='images':m['version']=VERSION
  else:m.setdefault('batch_updates',[]).append(dict(as_of='2026-12-19',candidate_ids=sorted(IDS)))
  write(pub/directory/'manifest.json',m)
  for p in selected:
   filename=p['image']['filename'] if directory=='images' else str(p['id'])+'.json'
   origin=BETA/'dist/watch-pilot'/directory/filename
   if directory=='images':assert sha(origin)==p['image']['sha256']
   else:
    t=read(origin);assert t['candidate_id']==p['id'] and t['complete_api_paging'] and not t['occurrences']
   shutil.copy2(origin,pub/directory/filename);expected_added.add('watch-pilot/'+directory+'/'+filename)
 knowledge=OUT/'knowledge';knowledge.mkdir()
 seed=ROOT/'patches/v2.0.6-caniola/knowledge/future-species.sqlite'
 src=sqlite3.connect(seed.as_uri()+'?mode=ro',uri=True);db=sqlite3.connect(str(knowledge/'future-species.sqlite'),uri=True);src.backup(db);src.close()
 db.execute('PRAGMA foreign_keys=ON');db.execute('ATTACH DATABASE ? AS beta',((BETA/'future-species.sqlite').as_uri()+'?mode=ro',))
 before_ids={r[0] for r in db.execute('SELECT id FROM candidates')};assert not before_ids&IDS
 with db:
  db.execute('INSERT INTO sources SELECT * FROM beta.sources WHERE version=?',(VERSION,))
  db.execute('INSERT INTO candidates SELECT * FROM beta.candidates WHERE id IN (99,100,101)')
  for table in ['candidate_assessments','vernacular_names','search_guides','expansion_assessments','species_supplements','knowledge_reviews','geographic_annotations','host_associations','habitat_requirements','phenology','ecological_requirements','occurrences']:
   db.execute('INSERT INTO '+table+' SELECT * FROM beta.'+table+' WHERE candidate_id IN (99,100,101)')
  db.execute('INSERT INTO occurrence_records SELECT r.* FROM beta.occurrence_records r JOIN beta.occurrences o ON o.id=r.occurrence_id WHERE o.candidate_id IN (99,100,101)')
 assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok' and not db.execute('PRAGMA foreign_key_check').fetchall()
 assert {r[0] for r in db.execute('SELECT id FROM candidates')}==before_ids|IDS
 db.close()
 previous=read(baseline/'watch-pilot/pilot-data.json')
 assert old['profiles'][:-3]==previous['profiles'] and old['references']==previous['references']
 changed={'watch-pilot/pilot-data.json','watch-pilot/images/manifest.json','watch-pilot/timeline/manifest.json'}
 for f in baseline.rglob('*'):
  if f.is_file() and str(f.relative_to(baseline)) not in changed:assert sha(f)==sha(OUT/'dist'/f.relative_to(baseline)),str(f)
 added={str(f.relative_to(OUT/'dist')) for f in (OUT/'dist').rglob('*') if f.is_file() and not (baseline/f.relative_to(OUT/'dist')).exists()}
 assert added==expected_added,added
 manifest=dict(content_version=VERSION,source_commit='73c9a4b',previous_static=str(baseline),static=str(OUT/'dist'),profiles=len(old['profiles']),references=len(old['references']),preserved_profiles=len(previous['profiles']),approved_species=sorted(NAMES),new_high_interest=['Idaea rusticata'],verification='Additive profiles, citations and archival SQLite/FKs passed; all unrelated static bytes preserved',artifacts={str(f.relative_to(OUT)):sha(f) for f in OUT.rglob('*') if f.is_file()})
 write(OUT/'manifest.json',manifest);print(json.dumps({k:v for k,v in manifest.items() if k!='artifacts'},ensure_ascii=False,indent=2))
if __name__=='__main__':stage()
