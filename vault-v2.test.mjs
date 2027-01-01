import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import {Miniflare} from 'miniflare';
import {randomBytes} from 'node:crypto';
import {v2client} from './vault-client.mjs';
test('R2-primary incremental recovery, staged writes, independent namespaces and D1 loss',async()=>{
 const token='x'.repeat(40),key=randomBytes(32);
 const mf=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',d1Databases:['DB'],r2Buckets:['VAULT'],bindings:{BACKUP_TOKEN:token,BRIDGE_KEY:'k'.repeat(40),NODE_KEY:'n'.repeat(40)}});
 try{
 const db=await mf.getD1Database('DB');for(const sql of fs.readFileSync('schema.sql','utf8').split(';'))if(sql.trim())await db.prepare(sql).run();
 const call=(url,options)=>mf.dispatchFetch(url,options),client=v2client('https://bridge.test',token,key,'hermes',call);
 assert.equal(await client.supported(),true);
 const original=randomBytes(12*1024*1024),saved=await client.save(original);
 assert.ok(saved.uploaded>1);
 const first=(await client.list())[0];assert.deepEqual(await client.recover(first),original);
 const changed=Buffer.from(original);changed[100]=changed[100]^0x55;
 const saved2=await client.save(changed);assert.ok(saved2.uploaded>0);assert.ok(saved2.reused>0);assert.equal(saved2.checked,saved2.uploaded);
 const unchanged=await client.save(changed);assert.equal(unchanged.checked,0);assert.equal(unchanged.uploaded,0);
 assert.deepEqual(await client.recover((await client.list())[0]),changed);
 const omni=v2client('https://bridge.test',token,key,'omni',call);
 const data=Buffer.from('isolated router data');await omni.save(data);
 assert.deepEqual(await omni.recover((await omni.list())[0]),data);
 const tasks=v2client('https://bridge.test',token,key,'tasks',call);
 const queue=Buffer.from(JSON.stringify({version:1,jobs:[{id:1,prompt:'private test',state:'active'}]}));
 await tasks.save(queue);assert.deepEqual(await tasks.recover((await tasks.list())[0]),queue);
 const projects=v2client('https://bridge.test',token,key,'projects',call);await projects.save(Buffer.from('project file'));
 assert.equal((await projects.list()).length,1);
 assert.equal((await client.list()).length,2);
 const bucket=await mf.getR2Bucket('VAULT');assert.ok(!(await bucket.list()).objects.some(x=>x.key.startsWith('vault-v2/quota/')));
 const health=await (await mf.dispatchFetch('https://bridge.test/r2-health')).json();assert.ok(health.v2_referenced_bytes>original.length);assert.equal(health.accounting_version,3);
 const full=await (await mf.dispatchFetch('https://bridge.test/vault-v2/health?inventory=1',{headers:{authorization:'Bearer '+token}})).json();assert.ok(full.physical.complete&&full.physical.bytes>=health.v2_referenced_bytes);
 const month=new Date().toISOString().slice(0,7);await db.prepare('INSERT OR REPLACE INTO control(k,v) VALUES(?,?)').bind('v2:budget:'+month+':read','1800000').run();
 await assert.rejects(client.save(changed),/429/);assert.deepEqual(await client.recover((await client.list())[0]),changed);
 // Simulate loss of D1 metadata, and confirm R2 is enough for all committed reads.
 await db.prepare('DROP TABLE control').run();await db.prepare('DROP TABLE nodes').run();
 assert.deepEqual(await client.recover((await client.list())[0]),changed);
 assert.deepEqual(await omni.recover((await omni.list())[0]),data);
 assert.deepEqual(await tasks.recover((await tasks.list())[0]),queue);
 const unauthorized=await mf.dispatchFetch('https://bridge.test/vault-v2/hermes');assert.equal(unauthorized.status,403);
 }finally{await mf.dispose();}
});
