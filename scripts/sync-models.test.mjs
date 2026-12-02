import test from 'node:test';
import assert from 'node:assert/strict';
import {validateGLB,validateSource} from './sync-models.mjs';
function glb(json){
 const raw=Buffer.from(JSON.stringify(json));
 const n=Math.ceil(raw.length/4)*4,b=Buffer.alloc(20+n,32);
 b.write('glTF');b.writeUInt32LE(2,4);b.writeUInt32LE(b.length,8);b.writeUInt32LE(n,12);b.writeUInt32LE(0x4e4f534a,16);raw.copy(b,20);return b;
}
test('restrict source hosts',()=>{
 assert.equal(validateSource('https://assets.science.nasa.gov/file.glb').hostname,'assets.science.nasa.gov');
 for(const u of ['http://nasa.gov/a','https://nasa.gov.evil.test/a','https://user@nasa.gov/a','https://nasa.gov:1234/a'])assert.throws(()=>validateSource(u));
});
test('reject malformed or external GLB payloads',()=>{
 const scene={asset:{version:'2.0'},meshes:[{}],scenes:[{}]};
 assert.doesNotThrow(()=>validateGLB(glb(scene)));
 assert.throws(()=>validateGLB(Buffer.from('<html>')));
 assert.throws(()=>validateGLB(glb({...scene,images:[{uri:'https://example.test/a.png'}]})));
 assert.throws(()=>validateGLB(glb({...scene,meshes:[]})));
});
