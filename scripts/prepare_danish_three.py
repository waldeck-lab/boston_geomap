"""Prepare the three explicitly approved Danish-cohort profiles and image provenance."""
import hashlib,json,re
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
STAGE=Path('/proj/boston/beta/wcr/stage/watch-pilot-danish-three-20261219')
VERSION='danish-three-20261219'
def read(p):return json.loads(Path(p).read_text())
def write(p,v):Path(p).write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 review=read(ROOT/'data/watch/danish-candidates-review-20261219.json')
 sources=read('/proj/boston/beta/wcr/stage/watch-pilot-danish-review-20261219/source-manifest.json')['sources']
 sources=[s for s in sources if s.get('review_status')!='excluded_taxon_mismatch']
 for name in ['Idaea rusticata','Simplicia rectalis']:
  slug=name.lower().replace(' ','-');path=STAGE/'source'/(slug+'-nrm.html');im=read(STAGE/'source'/(slug+'-image.json'))
  sources.append(dict(id=slug+'-nrm',title='NRM: '+name,url=im['source_page'],path=str(path),sha256=sha(path),checked_at='2026-12-19'))
 profiles=[]
 config=[('Idaea rusticata',99,5147478,'brunbandad lövmätare','Geometridae'),('Aporophyla australis',100,1760857,'','Noctuidae'),('Simplicia rectalis',101,1778644,'raklinjesprötfly','Erebidae')]
 for name,uid,key,sv,family in config:
  slug=name.lower().replace(' ','-');r=next(x for x in review['reviews'] if x['scientific_name']==name)
  facts=[[category,r[field]['text'],r[field]['sources']] for field,category in [('distribution','distribution'),('habitat','habitat'),('hosts','hosts'),('phenology','search')]]
  p=dict(scientific_name=name,id=uid,gbif_key=key,swedish_name=sv,family=family,facts=facts,
   status_summary='Källgranskat bevakningsförslag. Svensk frånvaro är inte bevisad; nationell status och lokal etablering måste bedömas separat.',
   limitations='Svenska sökplatser är hypoteser och inte fyndlokaler. Utländska flygtider och födofynd är regionala underlag, inte säkra svenska kalender- eller värdväxtuppgifter. De licensierade fyndsökningarna gav inga återpublicerbara punkter i vald grannlandsfront; land- och ortsuppgifter visas separat, utan att räknas som observationer.',
   rationale=r['distribution']['text'],gaps=r['caveats'],hypotheses=[['Svenskt huvudförslag',r['swedish_search_hypothesis']]],hosts=[],countries=[],localities=[])
  if uid==99:
   p['expansion']=dict(scientific_name=name,high_interest=True,status='documented_range_expansion',direction='Norrut längs Rhen, österut från Nederländerna och norrut i Storbritannien',period='Tysk/nederländsk expansionshistorik publicerad 2006; Hannover 2017; nordligt brittiskt fynd 2023',reason='Wirooks & Hirneisen dokumenterar en regional arealutvidgning. Senare nordliga fältbelägg finns i Hannover och Durham; dansk förekomst är publicerad från Kruså 2010.',caveat='Underlagen visar regionala förändringar och inte en uppmätt sammanhängande front eller säker ankomstprognos för Sverige.',source_ids=['rusticata-expansion2006','idaea-rusticata-lepi','durham-rusticata','danish-notes'],checked_at='2026-12-19')
   p['facts'].append(['search','NRM anger vingbredd 19–21 mm och dansk debut 2010. Dokumentera båda vingparen och storleken; fotografisk likhet räcker inte ensam för ett möjligt svenskt förstafynd.',['idaea-rusticata-nrm']])
   p['hosts']=[['Hedera','genus','uk-rusticata'],['Clematis vitalba','species','uk-rusticata']]
   p['phenology']=dict(months=[7,8],region='Great Britain; published main adult flight period, not Sweden',source_id='uk-rusticata',evidence_type='published regional flight period')
   p['countries']=[['DE','Tyskland','idaea-rusticata-lepi'],['DK','Danmark','danish-notes'],['GB','Storbritannien','durham-rusticata']]
   p['localities']=[['DK','Kruså · danskt förstafynd 2010',[9.40,54.85],2010,'Dansk katalognot anger Kruså 2010 som förstafynd. Ortsankaret är ungefärligt och är inte fyndkoordinaten.','danish-notes'],['DE','Hannover–Leinhausen · 2017',[9.69,52.40],2017,'Vuxna honor insamlades vid stationsbelysning 26/29 juni 2017 enligt Lepiforum. Uppfödningsfoton har inte räknats som nya fältfynd. Ankaret anger stadsdelen ungefärligt.','idaea-rusticata-lepi']]
   p['hypotheses'] += [['Tid och metod','Pröva ljusfångst juni–augusti vid varma trädgårdar och buskiga ruderatmarker i sydvästra Skåne. Notera lokalt mikroklimat och vegetation. Brittisk huvudflygtid är juli–augusti; sena eller tidiga svenska fynd behöver bedömas för sig.'],['Larvsök kräver försiktighet','Dokumentera eventuella larver med substrat och uppfödning. Murgröna/klematis i litteraturen är födoexempel, inte ett krav på levande bestånd av just dessa växter på varje sökplats.']]
  elif uid==100:
   p['facts'].append(['search','UKmoths anger 36–42 mm och dokumenterar att fjärilen kommer till både ljus och sockerbete. Bestäm mot andra Aporophyla med tydliga bilder av fram- och bakvingar och specialiststöd vid tveksamhet.',['uk-australis']])
   p['hosts']=[['Poaceae','family','uk-australis'],['Silene maritima','source-name','uk-australis']]
   p['phenology']=dict(months=[8,9,10],region='Great Britain; published adult flight period, not Sweden',source_id='uk-australis',evidence_type='published regional flight period')
   p['countries']=[['DK','Danmark','check2021'],['BE','Belgien','australis-monitoring2015'],['GB','Storbritannien','uk-australis']]
   p['localities']=[['BE','Ruige Heide · 2014',[4.36,51.36],2014,'Grensparks rapport anger ett fynd i Ruige Heide 2014. Referensankaret anger trakten, inte insamlingspunkten; rapportens spridningsresonemang är en regional tolkning.','australis-monitoring2015']]
   p['hypotheses'] += [['Höstnätter vid kusten','Utgå från september–oktober och pröva både ljus och sockerbete vid gräs- och örtrika kustmarker. Skanör–Falsterbo, sydkusten och Kullabygden är geografiska försöksförslag, inte kända svenska förekomster.'],['Följ upp en möjlig population','Om återkommande vuxenfynd görs, sök larver i örtskiktet under sen vinter/vår och dokumentera föda. Ett vuxenfynd eller en möjlig införsel är inte i sig belägg för lokal reproduktion.']]
  else:
   p['facts'][2]=['hosts','NRM:s artblad anger främst torra eklöv som larvföda och förpuppning mellan sammanspunna blad på marken. Detta kompletterar den tidigare kunskapsluckan. Uppgiften är källangiven men kommer från ett äldre artblad (uppdaterat 2015); lokal svensk användning och reproduktion är inte verifierad.',['simplicia-rectalis-nrm']]
   p['facts'].append(['habitat','Torra eklöv och marknära förpuppning enligt NRM motiverar fokus på lövförna i lämplig brynmiljö. Att larven kan utvecklas i en sådan miljö i Sverige är fortfarande en sökhypotes.',['simplicia-rectalis-nrm']])
   p['facts'].append(['search','NRM anger vingbredd 28–34 mm och dansk debut 2011. Förväxlingsrisk och begränsat fyndunderlag motiverar tydliga bilder, uppfödning när det är möjligt och specialistgranskning.',['simplicia-rectalis-nrm']])
   p['hosts']=[['Quercus','genus; dry leaves','simplicia-rectalis-nrm']]
   p['phenology']=dict(months=[6,7,8,9],region='Central Europe/Baltic; dated adult field examples, not a complete flight calendar',source_id='simplicia-rectalis-lepi',evidence_type='dated field examples, not a complete seasonal distribution')
   p['countries']=[['DE','Tyskland','simplicia-rectalis-lepi'],['DK','Danmark','danish-notes'],['LV','Lettland','latvia2022']]
   p['localities']=[['DK','Vanløse · danskt förstafynd 2011',[12.49,55.68],2011,'Dansk katalognot anger en individ i Vanløse 2011. Markeringen är ett ungefärligt ortsankare och inte exakt fyndplats.','danish-notes'],['LV','Krāslava · lettiskt förstafynd 2022',[27.17,55.90],2022,'LIFE FOR SPECIES anger trakten kring Krāslava i början av juli 2022. Markeringen ger en ortsindikation och är inte insamlad koordinat.','latvia2022']]
   p['hypotheses'][0][1]='Pröva ljus och bete vid varma löv- och buskbryn i Blekinge och östra Skåne, gärna intill ek med kvarliggande torr lövförna. Detta bygger på utländska vuxenfynd och NRM:s födouppgift; inga svenska larvbestånd är verifierade.'
   p['hypotheses'] += [['Larver och marksubstrat','Om en misstänkt larv hittas bland torra eklöv, dokumentera substrat och försök säkra bestämningen genom uppfödning och expertstöd. Bevara kopplingen mellan larv, kläckt fjäril, plats och datum.'],['Flygfönster och status','Utländska fältexempel ligger juni–september. Börja under varma sommarkvällar och följ även sensommar, utan att anta att hela perioden gäller i Sverige. Det lettiska förstafyndet är intressant men bevisar inte generell expansion.']]
   p['gaps']=['NRM:s äldre uppgift om torra eklöv och förpuppning bör kompletteras med modern biologisk dokumentation.','Det lettiska förstafyndet är ett landfynd, inte ett generellt trendmått.','Svensk flygtid, föda och etableringsförmåga är inte verifierade.']
  image=STAGE/'images'/(slug+'.jpg')
  im=dict(scientific_name=name,candidate_id=uid,filename=image.name,local_path='images/'+image.name,sha256=sha(image),bytes=image.stat().st_size,reviewed_at='2026-12-19',review_status='source_identity_license_and_image_visually_reviewed',modifications='Originalets JPEG sparad oförändrad; ingen beskärning eller retusch.')
  if uid in [99,101]:
   meta=read(STAGE/'source'/(slug+'-image.json'));im.update(provider='Naturhistoriska riksmuseet',title='NRM: '+name,source_page=meta['source_page'],original_source_url=meta['source_page'],original_source_label='NRM:s artblad',original_url=meta['original_url'],download_url=meta['original_url'],author='Fotograf inte angiven i NRM:s artblad',license='NRM-bildlån enligt projektägarens uppgift; inte öppen licens',license_url=meta['source_page'],credit='Fotograf inte angiven · NRM',alt='Uppspänt exemplar av '+name,selection_note='NRM:s artbild av hona; originalets bildkoppling och taxonnamn granskade.',identity_basis='NRM artblad and visual review; no new genital or DNA identification',permission=dict(note='Jonas Waldeck har uppgett tidigare bildutbyte och tillstånd att låna NRM-bilder till WCR. Fotograf har inte härletts från HTML-författaren.'))
  else:
   meta=next(iter(read(STAGE/'source/aporophyla-australis-image.json')['query']['pages'].values()))['imageinfo'][0]
   assert meta['extmetadata']['LicenseShortName']['value']=='CC BY 3.0' and 'Joop de Bakker' in meta['extmetadata']['Artist']['value']
   im.update(provider='Wikimedia Commons / Waarneming.nl',title='Aporophyla australis, Lamswaarde 2010-10-05',source_page=meta['descriptionurl'],original_source_url='https://waarneming.nl/foto/view/1613962',original_source_label='Waarneming.nl image1613962',original_url=meta['url'],download_url=meta['url'],author='Joop de Bakker',license='CC BY 3.0',license_url='https://creativecommons.org/licenses/by/3.0/',credit='Joop de Bakker · CC BY 3.0 · Waarneming.nl / Wikimedia Commons',alt='Aporophyla australis i vila, fotograferad av Joop de Bakker',selection_note='Hel fjäril med tydliga vingteckningar, identifierad av bildkällan.',identity_basis='Provider taxon attribution and visual review; no independent genital or DNA identification')
  p['image']=im;profiles.append(p)
 write(ROOT/'data/watch'/f'{VERSION}.json',dict(version=VERSION,checked_at='2026-12-19',profiles=profiles))
 write(STAGE/'source-manifest.json',dict(sources=sources))
 print('Prepared',len(profiles),'profiles; three visually reviewed originals')
if __name__=='__main__':main()
