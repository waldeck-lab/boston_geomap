"""Stage only the approved Eilema caniola profile over the current production static baseline."""
import hashlib,json,shutil,sqlite3
from pathlib import Path
ROOT=Path('/proj/boston/releases/v2-20261103T104355Z')
BETA=Path('/proj/boston/beta/wcr/stage/watch-pilot-caniola-20261219')
OUT=ROOT/'patches/v2.0.6-caniola'
LIVE=ROOT/'wcr/frontend/dist'
VERSION='caniola-expansion-20261219'
def read(p):return json.loads(p.read_text())
def write(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def stage():
 assert LIVE.is_symlink() and LIVE.resolve()==ROOT/'patches/v2.0.6-gender/dist'
 assert not OUT.exists()
 baseline=LIVE.resolve();OUT.mkdir();shutil.copytree(baseline,OUT/'dist')
 old=read(baseline/'watch-pilot/pilot-data.json');new=read(BETA/'dist/watch-pilot/pilot-data.json')
 p=next(x for x in new['profiles'] if x['scientific_name']=='Eilema caniola');assert p['id']==98
 assert all(x['scientific_name']!=p['scientific_name'] for x in old['profiles']+old['references'])
 old['profiles'].append(p);old['inventory'] += [r for r in new['inventory'] if r['id']==98]
 old['sources'] += [s for s in new['sources'] if s['version']==VERSION]
 old['generated_at']=new['generated_at'];old['content_updates']=old.get('content_updates',[])+[dict(version=VERSION,candidate_ids=[98],source_commit='8712d95',scope='Approved single-profile promotion; no beta application migration')]
 pub=OUT/'dist/watch-pilot';write(pub/'pilot-data.json',old)
 for directory in ['images','timeline']:
  m=read(pub/directory/'manifest.json');bm=read(BETA/'dist/watch-pilot'/directory/'manifest.json');key='images' if directory=='images' else 'profiles'
  item=next(x for x in bm[key] if x['candidate_id']==98);m[key].append(item)
  write(pub/directory/'manifest.json',m)
  filename='eilema-caniola.jpg' if directory=='images' else '98.json'
  shutil.copy2(BETA/'dist/watch-pilot'/directory/filename,pub/directory/filename)
 knowledge=OUT/'knowledge';knowledge.mkdir()
 seed=ROOT/'patches/v2.0.1/knowledge/future-species.sqlite'
 src=sqlite3.connect(seed.as_uri()+'?mode=ro',uri=True);db=sqlite3.connect(str(knowledge/'future-species.sqlite'),uri=True);src.backup(db);src.close()
 db.execute('PRAGMA foreign_keys=ON');db.execute('ATTACH DATABASE ? AS beta',((BETA/'future-species.sqlite').as_uri()+'?mode=ro',))
 with db:
  db.execute('INSERT INTO sources SELECT * FROM beta.sources WHERE version=?',(VERSION,))
  db.execute('INSERT INTO candidates SELECT * FROM beta.candidates WHERE id=98')
  for table in ['candidate_assessments','search_guides','expansion_assessments','species_supplements','knowledge_reviews','geographic_annotations','host_associations','habitat_requirements','phenology','ecological_requirements','occurrences']:
   db.execute('INSERT INTO '+table+' SELECT * FROM beta.'+table+' WHERE candidate_id=98')
  db.execute('INSERT INTO occurrence_records SELECT r.* FROM beta.occurrence_records r JOIN beta.occurrences o ON o.id=r.occurrence_id WHERE o.candidate_id=98')
 assert db.execute('PRAGMA integrity_check').fetchone()[0]=='ok' and not db.execute('PRAGMA foreign_key_check').fetchall()
 assert db.execute('SELECT count(*) FROM candidates WHERE id=98').fetchone()[0]==1
 db.close()
 previous=read(baseline/'watch-pilot/pilot-data.json')
 assert old['profiles'][:-1]==previous['profiles'] and old['references']==previous['references']
 changed={'watch-pilot/pilot-data.json','watch-pilot/images/manifest.json','watch-pilot/timeline/manifest.json'}
 for f in baseline.rglob('*'):
  if f.is_file() and str(f.relative_to(baseline)) not in changed:assert sha(f)==sha(OUT/'dist'/f.relative_to(baseline)),str(f)
 added={str(f.relative_to(OUT/'dist')) for f in (OUT/'dist').rglob('*') if f.is_file() and not (baseline/f.relative_to(OUT/'dist')).exists()}
 assert added=={'watch-pilot/timeline/98.json','watch-pilot/images/eilema-caniola.jpg'},added
 manifest=dict(content_version=VERSION,previous_static=str(baseline),static=str(OUT/'dist'),profiles=len(old['profiles']),references=len(old['references']),preserved_profiles=len(previous['profiles']),approved_species=['Eilema caniola'],verification='additive profile and archival SQLite/FKs passed; all unrelated static bytes preserved',artifacts={str(f.relative_to(OUT)):sha(f) for f in OUT.rglob('*') if f.is_file()})
 write(OUT/'manifest.json',manifest);print(json.dumps({k:v for k,v in manifest.items() if k!='artifacts'},ensure_ascii=False,indent=2))
if __name__=='__main__':stage()
