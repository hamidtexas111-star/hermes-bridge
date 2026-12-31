// Feed a synthetic native Hermes backup through the real Worker code on local D1.
import {Miniflare} from 'miniflare';
import {randomBytes} from 'node:crypto';
import {readFileSync,writeFileSync} from 'node:fs';
import {storeClient,seal,openArchive} from './backup.mjs';
import assert from 'node:assert/strict';
const token=randomBytes(32).toString('hex'), key=randomBytes(32);
const mf=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',
  d1Databases:['DB'],bindings:{BACKUP_TOKEN:token}});
try{
  const db=await mf.getD1Database('DB');
  for(const s of readFileSync('schema.sql','utf8').split(';'))if(s.trim())await db.prepare(s).run();
  const client=()=>storeClient('https://unit.test',token,(url,opts)=>mf.dispatchFetch(url,opts));
  const zip=readFileSync(process.argv[2]);
  const id=await client().upload(seal(zip,key),key);
  const [rec]=await client().list();
  assert.equal(rec.id,id);
  const restored=openArchive(await client().download(id,rec.bytes),key);
  assert.ok(restored.equals(zip));
  writeFileSync(process.argv[3],restored,{flag:'wx',mode:0o600});
  console.log('Native backup verified after encryption, emulated D1 readback and decryption');
}finally{await mf.dispose()}
