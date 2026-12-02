import {readFile,access} from 'node:fs/promises';
import {publish} from './publish-event.mjs';
const base='NASA_Data/events_in_our_solar_system';
const {events}=JSON.parse(await readFile(base+'/pending/mission-batch.json','utf8'));
const catalog=JSON.parse(await readFile(base+'/catalog.json','utf8'));
let added=0,failed=0;
for(const spec of events){
 if(catalog.events.some(e=>e.id===spec.id&&e.enabled))continue;
 try{
  await access(spec.ephemerisManifest);
  await publish(spec,{write:false});
  await publish(spec,{write:true});
  console.log('PUBLISHED',spec.id);
  added++;
 }catch(err){
  console.warn('NOT PUBLISHED',spec.id,err.message);
  failed++;
 }
}
console.log(JSON.stringify({added,failed}));
if(!added&&failed)process.exitCode=1;
