"""Archive ecology/status sources for the nine outstanding Danish-cohort species."""
import requests,json,hashlib,subprocess
from pathlib import Path
from datetime import datetime,timezone
from concurrent.futures import ThreadPoolExecutor
ROOT=Path('/proj/boston/beta/wcr/stage/watch-pilot-danish-review-20261219')
NAMES=['Idaea rusticata','Aspitates ochrearia','Phaiogramma etruscaria','Eutelia adulatrix','Simplicia rectalis','Spodoptera cilium','Caradrina flavirena','Aporophyla australis','Mythimna alopecuri']
URLS={name.lower().replace(' ','-')+'-lepi':('Lepiforum: '+name,'https://lepiforum.org/wiki/page/'+name.replace(' ','_')) for name in NAMES}
for name in NAMES:
 if name in ['Simplicia rectalis','Mythimna alopecuri']:continue
 path='Spodoptera' if name=='Spodoptera cilium' else name.replace(' ','_')
 URLS[name.lower().replace(' ','-')+'-wagner']=('Wolfgang Wagner: '+name,'https://www.pyrgus.de/'+path+'_en.html')
URLS.update({
 'rusticata-expansion2006':('Wirooks & Hirneisen 2006: Zur Arealerweiterung von Idaea rusticata, Melanargia18:209–213','https://www.ag-rh-w-lepidopterologen.de/_mGala-16_Thea/wp-content/uploads/Melanargia18H4.pdf'),
 'danish-notes':('Lepidopterologisk Forening: noter til kataloger','https://lepidoptera.dk/dklist/noter.php'),
 'latvia2022':('LIFE FOR SPECIES / University of Latvia: noteworthy 2022 finds','https://sarkanagramata.lu.lv/en/news/the-most-interesting-species-finds-in-the-field-work-season-of-2022/'),
 'uk-australis':('UKmoths: Aporophyla australis','https://www.ukmoths.org.uk/species/aporophyla-australis/'),
 'uk-flavirena':('UKmoths: Caradrina flavirena','https://www.ukmoths.org.uk/species/caradrina-flavirena/'),
 'uk-cilium':('UKmoths: Spodoptera cilium','https://www.ukmoths.org.uk/species/spodoptera-cilium/'),
 'australis-monitoring2015':('Baeten et al. 2015: monitoring moths in Grenspark De Zoom–Kalmthoutse Heide','https://grensparkkalmthoutseheide.com/en/wp-content/uploads/2020/04/2015-monitoring-moths-stijn-baeten-wout-de-rouck-joris-elst-dan-slootmaekers.pdf'),
 'israel-hadeninae2007':('Kravchenko et al. 2007: The Hadeninae of Israel, SHILAP35:441–454','https://www.redalyc.org/pdf/455/45514005.pdf'),
 'uk-rusticata':('UKmoths: Idaea rusticata','https://www.ukmoths.org.uk/species/idaea-rusticata/'),
 'durham-rusticata':('Durham Moths / VC66: Idaea rusticata','https://durhammoths.org/taxonomy/geometridae/idaea-rusticata'),
 'german-rectalis-redlist':('Rote-Liste-Zentrum: Simplicia rectalis, assessment2011','https://www.rote-liste-zentrum.de/en/detailseite/?species_uuid=ebec0708-8c04-41c3-ae3c-5dc7716296c9'),
 'belgium-ochrearia':('Catalogue of Lepidoptera of Belgium: Aspitates ochrearia','https://projects.biodiversity.be/lepidoptera/species/5565/')
})
def main():
 ROOT.mkdir(exist_ok=True);raw=ROOT/'source';raw.mkdir(mode=0o700,exist_ok=True)
 stamp=datetime.now(timezone.utc).isoformat()
 def fetch(item):
  sid,(title,url)=item;path=raw/(sid+('.pdf' if '.pdf' in url else '.html'))
  out=dict(id=sid,title=title,url=url,checked_at=stamp[:10])
  try:
   if not path.exists():
    r=requests.get(url,timeout=20,headers={'User-Agent':'WCR/2.0 (https://www.waldeck.se; jonas@waldeck.se)'});r.raise_for_status();path.write_bytes(r.content)
   out.update(path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest())
   if sid=='idaea-rusticata-wagner' and 'Idaea atlantica' in path.read_text():
    out.update(review_status='excluded_taxon_mismatch',reason='Requested rusticata URL returns a page about Idaea atlantica; not used for rusticata facts.')
   if path.suffix=='.pdf':subprocess.run(['pdftotext','-layout',str(path),str(path.with_suffix('.txt'))],check=True)
   else:
    from html.parser import HTMLParser
    class Text(HTMLParser):
     def __init__(self):super().__init__();self.parts=[];self.skip=0
     def handle_starttag(self,tag,attrs):
      if tag in ['script','style']:self.skip+=1
     def handle_endtag(self,tag):
      if tag in ['script','style']:self.skip=max(0,self.skip-1)
     def handle_data(self,data):
      if not self.skip:self.parts.append(data)
    t=Text();t.feed(path.read_text());path.with_suffix('.txt').write_text(' '.join(' '.join(t.parts).split()))
  except Exception as e:out['unavailable']=type(e).__name__
  return out
 entries=list(ThreadPoolExecutor(max_workers=4).map(fetch,URLS.items()))
 (ROOT/'source-manifest.json').write_text(json.dumps(dict(sources=entries),ensure_ascii=False,indent=2))
 print(json.dumps([(s['id'],s.get('unavailable','saved')) for s in entries],ensure_ascii=False))
if __name__=='__main__':main()
