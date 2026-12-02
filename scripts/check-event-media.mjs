import {readFile} from 'node:fs/promises';
const root='NASA_Data/events_in_our_solar_system';
const {events}=JSON.parse(await readFile(root+'/pending/mission-batch.json','utf8'));
const ids=[...events.map(e=>e.id),'europa_clipper'];
const urls=new Map();
for(const id of ids){
 const event=JSON.parse(await readFile(root+'/events/'+id+'/event.json','utf8'));
 for(const stage of event.timeline.stages){
  if(!stage.media?.length)throw Error(id+' / '+stage.name+' missing media');
  for(const image of stage.media){
   if(!image.url?.startsWith('https://')||!image.credit||!image.source)throw Error('Missing media provenance: '+id);
   if(!urls.has(image.url))urls.set(image.url,[]);
   urls.get(image.url).push(id+' / '+stage.name);
  }
 }
}
let failed=0;
for(const [url,stages] of urls){
 try{
  const res=await fetch(url,{headers:{'User-Agent':'MCS-Education-Media-Check/1.0'},signal:AbortSignal.timeout(45000)});
  if(!res.ok||!res.headers.get('content-type')?.startsWith('image/'))throw Error('HTTP '+res.status+' / '+res.headers.get('content-type'));
  const reader=res.body.getReader();
  const first=await reader.read();await reader.cancel();
  if(!first.value?.length)throw Error('Empty image');
  const b=Buffer.from(first.value);
  const jpeg=b[0]===255&&b[1]===216,png=b.subarray(0,8).equals(Buffer.from([137,80,78,71,13,10,26,10])),webp=b.toString('ascii',0,4)==='RIFF'&&b.toString('ascii',8,12)==='WEBP';
  if(!(jpeg||png||webp))throw Error('Unexpected image bytes');
  console.log('OK',stages.join('; '),url);
 }catch(e){failed++;console.error('FAIL',stages.join('; '),url,e.message);}
}
console.log('Verified',urls.size-failed,'of',urls.size,'unique media URLs');
if(failed)process.exitCode=1;
