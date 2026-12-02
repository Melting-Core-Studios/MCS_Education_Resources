import {readFile,mkdir,writeFile,rename,stat} from 'node:fs/promises';
import {createHash} from 'node:crypto';
import {resolve,dirname} from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
const root=resolve(dirname(fileURLToPath(import.meta.url)),'..');
const base='NASA_Data/models/automated/';
const catalog='NASA_Data/manifests/automated_models.json';
const sha=bytes=>createHash('sha256').update(bytes).digest('hex');
export function validateSource(value){
 const u=new URL(value);
 if(u.protocol!=='https:'||u.username||u.password||u.port||!(u.hostname==='nasa.gov'||u.hostname.endsWith('.nasa.gov')))throw Error('Only official HTTPS NASA hosts allowed');
 return u;
}
export function validateGLB(bytes){
 if(bytes.length<20||bytes.toString('ascii',0,4)!=='glTF'||bytes.readUInt32LE(4)!==2||bytes.readUInt32LE(8)!==bytes.length)throw Error('Invalid GLB v2 header');
 const len=bytes.readUInt32LE(12);
 if(len<2||len%4||20+len>bytes.length||bytes.readUInt32LE(16)!==0x4e4f534a)throw Error('Invalid GLB JSON chunk');
 const json=JSON.parse(bytes.toString('utf8',20,20+len));
 if(json.asset?.version!=='2.0'||!json.meshes?.length||!json.scenes?.length)throw Error('GLB contains no renderable scene');
 for(const item of [...(json.buffers||[]),...(json.images||[])])if(item.uri&&!/^data:/.test(item.uri))throw Error('GLB is not self-contained');
 let at=20+len;
 while(at<bytes.length){if(at+8>bytes.length)throw Error('Truncated chunk');const size=bytes.readUInt32LE(at);if(size%4||at+8+size>bytes.length)throw Error('Invalid chunk length');at+=8+size;}
 return json;
}
async function request(url,limit){
 let u=validateSource(url);
 for(let i=0;i<5;i++){
  const res=await fetch(u,{redirect:'manual',signal:AbortSignal.timeout(120000),headers:{'User-Agent':'MCS-Education-Resource-Sync/1.0'}});
  if([301,302,303,307,308].includes(res.status)){const next=res.headers.get('location');await res.body?.cancel();if(!next)throw Error('Invalid redirect');u=validateSource(new URL(next,u).href);continue;}
  if(!res.ok)throw Error('HTTP '+res.status+' for '+u);
  const size=Number(res.headers.get('content-length'));if(size>limit){await res.body?.cancel();throw Error('Asset too large');}
  const chunks=[];let total=0;
  for await(const chunk of res.body){total+=chunk.byteLength;if(total>limit)throw Error('Asset exceeds size limit');chunks.push(Buffer.from(chunk));}
  return {bytes:Buffer.concat(chunks,total),url:u.href};
 }
 throw Error('Too many redirects');
}
const readJSON=async path=>JSON.parse(await readFile(resolve(root,path),'utf8'));
async function atomic(path,bytes){
 const target=resolve(root,path);await mkdir(dirname(target),{recursive:true});
 const tmp=target+'.tmp';await writeFile(tmp,bytes);await rename(tmp,target);
}
export async function sync(){
 const config=await readJSON('NASA_Data/manifests/model_sources.json');
 if(config.schema!=='mcs-model-sources-v1'||!Array.isArray(config.models))throw Error('Invalid model source manifest');
 let existing={models:[]};try{existing=await readJSON(catalog);}catch(e){if(e.code!=='ENOENT')throw e;}
 const map=new Map(existing.models.map(x=>[x.id,x]));
 const seen=new Set(),files=new Set();
 for(const entry of config.models){
  if(!/^[a-z0-9_]+$/.test(entry.id)||!/^[a-z0-9_-]+\.glb$/i.test(entry.file)||seen.has(entry.id)||files.has(entry.file)||!entry.credit||!entry.rights)throw Error('Invalid or duplicate model entry');
  seen.add(entry.id);files.add(entry.file);
  validateSource(entry.source);validateSource(entry.sourcePage);
  const maxBytes=Number(entry.maxBytes);if(!Number.isSafeInteger(maxBytes)||maxBytes<20||maxBytes>95000000)throw Error('Invalid maximum asset size');
  const path=base+entry.file,previous=map.get(entry.id);
  if(previous?.source===entry.source&&previous.path===path){
   try{const bytes=await readFile(resolve(root,path));if(bytes.length<=maxBytes&&sha(bytes)===previous.sha256){validateGLB(bytes);console.log('Verified cached',entry.id);continue;}}catch(e){if(e.code!=='ENOENT')throw e;}
  }
  const {bytes,url}=await request(entry.source,maxBytes);validateGLB(bytes);
  // Never replace manually supplied assets: imports live only in their own directory.
  await atomic(path,bytes);
  map.set(entry.id,{id:entry.id,path,source:entry.source,resolvedSource:url,sourcePage:entry.sourcePage,credit:entry.credit,rights:entry.rights,bytes:bytes.length,sha256:sha(bytes)});
  console.log('Imported',entry.id,bytes.length,'bytes');
 }
 // Preserve previous valid imports even when an entry is removed from configuration.
 const output={schema:'mcs-automated-models-v1',models:[...map.values()].sort((a,b)=>a.id.localeCompare(b.id))};
 await atomic(catalog,JSON.stringify(output,null,2)+'\n');
}
if(process.argv[1]&&pathToFileURL(resolve(process.argv[1])).href===import.meta.url)await sync();
