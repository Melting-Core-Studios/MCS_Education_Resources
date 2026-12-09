import {readFile,mkdir,writeFile,rename,stat} from 'node:fs/promises';
import {resolve,dirname,relative,sep} from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
import {createHash} from 'node:crypto';
import {validateGLB} from './sync-models.mjs';

const root=resolve(dirname(fileURLToPath(import.meta.url)),'..');
const base='NASA_Data/events_in_our_solar_system';
const urlRoot='https://raw.githubusercontent.com/Melting-Core-Studios/MCS_Education_Resources/refs/heads/main/';
function inside(p){const abs=resolve(root,p);if(!abs.startsWith(root+sep))throw Error('Path must remain within repository: '+p);return abs;}
const json=async p=>JSON.parse(await readFile(inside(p),'utf8'));
async function output(p,value){const f=inside(p);await mkdir(dirname(f),{recursive:true});await writeFile(f+'.tmp',JSON.stringify(value,null,2)+'\n');await rename(f+'.tmp',f);}
const jd=iso=>Date.parse(iso)/86400000+2440587.5;
export function validateTimes(t){
 if(!Array.isArray(t)||t.length<2||t.some((x,i)=>!Number.isFinite(x)||(i>0&&x<=t[i-1])))throw Error('Ephemeris epochs must be finite and strictly increasing');
 return [t[0],t.at(-1)];
}
function validatePV(pv,n){if(!Array.isArray(pv)||pv.length!==6*n||!pv.every(Number.isFinite))throw Error('Invalid ephemeris state vectors');}
export async function publish(spec,{write=false}={}){
 if(!/^[a-z0-9_]+$/.test(spec.id)||typeof spec.title!=='string'||!spec.title.trim()||!(spec.modelId||spec.curatedModel||spec.visualization==='position-marker')||!spec.probeDatasetId||!['earth','solar-system-barycenter'].includes(spec.center)||!Array.isArray(spec.stages)||spec.stages.length<2)throw Error('Missing required event specification');
 let model;
 if(spec.visualization==='position-marker'&&!spec.modelId&&!spec.curatedModel){model=null;}
 else if(spec.curatedModel){
  if(!/^NASA_Data\/models\/[a-zA-Z0-9_-]+\.glb$/.test(spec.curatedModel)||!spec.modelCredit)throw Error('Invalid curated model');
  const bytes=await readFile(inside(spec.curatedModel));validateGLB(bytes);
  model={path:spec.curatedModel,credit:spec.modelCredit,sourcePage:spec.source,sha256:createHash('sha256').update(bytes).digest('hex')};
 }else{
  const models=await json('NASA_Data/manifests/automated_models.json');
  model=models.models.find(m=>m.id===spec.modelId);
  if(!model||!model.path.startsWith('NASA_Data/models/automated/'))throw Error('Model not available in automated catalog: '+spec.modelId);
  const bytes=await readFile(inside(model.path));validateGLB(bytes);
  if(createHash('sha256').update(bytes).digest('hex')!==model.sha256)throw Error('Model checksum mismatch');
 }
 const manifestPath=spec.ephemerisManifest;
 if(typeof manifestPath!=='string'||!manifestPath.startsWith(base+'/output/')||!manifestPath.endsWith('/manifest.json'))throw Error('Use an existing local ephemeris manifest');
 const manifest=await json(manifestPath);
 if(manifest.schema!=='mcs-ephem-manifest-v1'||!Array.isArray(manifest.datasets))throw Error('Unsupported ephemeris manifest');
 const planets=manifest.datasets.find(x=>x.id==='planets_5d'),probe=manifest.datasets.find(x=>x.id===spec.probeDatasetId);
 if(!planets?.file||!probe?.file||planets===probe)throw Error('Required planets or probe dataset missing');
 const dataPath=file=>relative(root,inside(resolve(root,dirname(manifestPath),file))).split(sep).join('/');
 const pv=await json(dataPath(probe.file)),major=await json(dataPath(planets.file));
 if(pv.schema!=='mcs-ephem-v1'||major.schema!=='mcs-ephem-multi-v1')throw Error('Unexpected dataset schema');
 const [begin,end]=validateTimes(pv.t_jd),[planetBegin,planetEnd]=validateTimes(major.t_jd);
 validatePV(pv.pv,pv.t_jd.length);
 if(planetBegin>begin||planetEnd<end)throw Error('Major-body ephemerides do not cover probe interval');
 const bodies=Object.values(major.objects||{});
 for(const name of ['Sun','Earth']){
  const body=bodies.find(x=>x.name===name);if(!body)throw Error('Missing '+name+' ephemeris');validatePV(body.pv,major.t_jd.length);
 }
 // The builder does not guess the physical frame or create synthetic trajectories.
 const center=String(pv.meta?.center??pv.meta?.frame?.center??manifest.frame?.center??'').toLowerCase();
 if(spec.center==='earth'?!['earth','@399','399','geocentric'].includes(center):!['@0','0','ssb','solar-system-barycenter','solar system barycenter'].includes(center))throw Error('Dataset centre does not match event specification: '+center);
 const hiIds=spec.hiDatasetIds??[];
 if(!Array.isArray(hiIds)||new Set(hiIds).size!==hiIds.length)throw Error('Invalid high-resolution dataset IDs');
 for(const id of hiIds){
  const ds=manifest.datasets.find(x=>x.id===id);
  if(!ds?.file||ds===probe||ds===planets)throw Error('Missing high-resolution dataset: '+id);
  const data=await json(dataPath(ds.file));
  if(data.schema!=='mcs-ephem-v1')throw Error('Wrong high-resolution schema: '+id);
  const [a,b]=validateTimes(data.t_jd);validatePV(data.pv,data.t_jd.length);
  if(a<begin||b>end)throw Error('High-resolution dataset outside primary coverage: '+id);
  if(String(data.meta?.center??data.meta?.frame?.center??manifest.frame?.center??'').toLowerCase()!==center)throw Error('High-resolution frame mismatch: '+id);
 }
 const stages=spec.stages.map(s=>{
   if(typeof s.name!=='string'||!s.name.trim()||typeof s.text!=='string')throw Error('Invalid stage');
   const when=s.whenUtc;
   const epoch=when==='AUTO_FROM_DATA_START'?begin:when==='AUTO_FROM_DATA_END'?end:jd(when);
   if(!Number.isFinite(epoch)||epoch<begin-1e-6||epoch>end+1e-6)throw Error('Stage outside ephemeris: '+s.name);
   return {epoch,stage:{name:s.name,whenUtc:when,text:s.text,media:s.media||[]}};
 });
 if(stages.some((s,i)=>i>0&&s.epoch<stages[i-1].epoch))throw Error('Stages must be chronological');
 const eventPath=base+'/events/'+spec.id+'/event.json';
 const catalogPath=base+'/catalog.json',catalog=await json(catalogPath);
 if(!Array.isArray(catalog.events))throw Error('Invalid event catalogue');
 const old=catalog.events.find(e=>e.id===spec.id);
 if(old?.enabled)throw Error('Refusing to overwrite an existing enabled event');
 const event={id:spec.id,title:spec.title,subtitle:spec.subtitle||'',type:spec.type||'mission',category:spec.category||null,visualization:model?'model':'position-marker',source:spec.source||null,assets:model?{model:{url:urlRoot+model.path,credit:model.credit,source:model.sourcePage,scale:1,rotationDeg:[0,0,0]}}:{},ephemeris:{mode:'static-feed',manifestUrl:urlRoot+manifestPath,probeDatasetId:spec.probeDatasetId,hiDatasetIds:hiIds,center:spec.center,trail:{enabled:true}},timeline:{summary:spec.summary||'',stages:stages.map(s=>s.stage)}};
 const entry={id:spec.id,title:spec.title,subtitle:spec.subtitle||'',type:event.type,category:spec.category||null,visualization:event.visualization,tag:spec.tag||(model?'Ready':'Position marker'),launchedBy:spec.launchedBy||null,launchYear:spec.launchYear||null,nationsInvolved:spec.nationsInvolved||null,enabled:true,eventManifestUrl:urlRoot+eventPath};
 if(write){
  await output(eventPath,event);
  catalog.events=old?catalog.events.map(e=>e.id===spec.id?entry:e):[...catalog.events,entry];
  await output(catalogPath,catalog);
 }
 return {eventPath,entry,coverage:[begin,end],write};
}
if(process.argv[1]&&pathToFileURL(resolve(process.argv[1])).href===import.meta.url){
 const file=process.argv[2];if(!file)throw Error('Usage: node scripts/publish-event.mjs <spec.json> [--write]');
 console.log(JSON.stringify(await publish(await json(file),{write:process.argv.includes('--write')}),null,2));
}
