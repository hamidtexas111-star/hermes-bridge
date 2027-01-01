import test,{before,after,beforeEach} from 'node:test';
import assert from 'node:assert/strict';
import {Miniflare} from 'miniflare';
import fs from 'node:fs';
let mf,db,attempts,fail,flaky=0,probeCalls=0;
const sent=[];
const KEY='k'.repeat(40);
before(async()=>{
  mf=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',d1Databases:['DB'],
    bindings:{BACKUP_TOKEN:'x'.repeat(40),OWNER_ID:'20',BOT_TOKEN:'fake',WEBHOOK_SECRET:'hook',BRIDGE_KEY:KEY,NODE_KEY:'n'.repeat(40)},
    outboundService:async req=>{
      const u=new URL(req.url);
      if(u.hostname!=='api.telegram.org'){
        if(u.hostname==='probe-hermes.trycloudflare.com'){probeCalls++;assert.equal(u.pathname,'/api/status');assert.equal(req.headers.get('authorization'),null);return new Response(null,{status:401})}
        if(u.hostname==='probe-omni.trycloudflare.com'){probeCalls++;assert.equal(u.pathname,'/api/monitoring/health');assert.equal(req.headers.get('authorization'),null);return Response.json({checks:{providers:{total:3,healthy:2,degraded:1,down:0}},secret:'must-not-leak'})}
        if(u.hostname==='demo-words.trycloudflare.com'){
          if(u.pathname.startsWith('//'))return new Response('double slash',{status:400});
          return new Response('proxied '+u.pathname+u.search,{headers:{'content-type':'text/plain'}});
        }
        if(u.hostname==='flaky-tunnel.trycloudflare.com')return ++flaky===1?new Response('temporary',{status:530}):new Response('back');
        if(u.hostname==='dead-tunnel.trycloudflare.com')return new Response('origin down',{status:530});
        return new Response('not found',{status:404});
      }
      if(u.pathname.endsWith('/sendMessage')){attempts++;sent.push(JSON.parse(await req.text()).text);return Response.json({ok:!fail})}
      return Response.json({ok:true});
    }});
  db=await mf.getD1Database('DB');
  for(const s of fs.readFileSync('schema.sql','utf8').split(';'))if(s.trim())await db.prepare(s).run();
});
after(async()=>await mf?.dispose());
beforeEach(async()=>{attempts=0;fail=false;await db.prepare('DELETE FROM jobs').run();await db.prepare('DELETE FROM nodes').run();await db.prepare("DELETE FROM control WHERE k='monitor:check:v1'").run();probeCalls=0});
async function post(route,body={},headers={authorization:'Bearer '+KEY}){
  const r=await mf.dispatchFetch('https://bridge.test/'+route,{method:'POST',headers,body:JSON.stringify(body)});
  return {code:r.status,...await r.json()};
}
const push=(id=1,who=20,secret='hook')=>post('telegram',{update_id:id,message:{text:'یک آزمایش',from:{id:who},chat:{id:who,type:'private'}}},{'X-Telegram-Bot-Api-Secret-Token':secret});
const postNode=async(route,body={},headers={authorization:'Bearer '+'n'.repeat(40)})=>{
  const r=await mf.dispatchFetch('https://bridge.test/'+route,{method:'POST',headers,body:JSON.stringify(body)});
  return {code:r.status,...await r.json()};
};
const claim=async()=>(await post('claim')).job;
const expire=async()=>await db.prepare('UPDATE jobs SET until_ts=0').run();
test('rejects unauthorized clients',async()=>{
  assert.equal((await post('claim',{},{})).code,403);
  assert.equal((await push(1,20,'bad')).code,403);
  assert.ok((await push(1,22)).ignored);assert.equal(await claim(),null);
});
test('deduplicates Telegram retries and accepts Persian',async()=>{
  await push();await push();assert.equal((await claim()).prompt,'یک آزمایش');
  assert.equal((await db.prepare('SELECT count(*) n FROM jobs').first()).n,1);
});
test('only one active job under parallel claims',async()=>{
  await push();await push(2);
  assert.equal((await Promise.all([claim(),claim(),claim()])).filter(Boolean).length,1);
});
test('checkpoint survives crash and invalidates previous owner',async()=>{
  await push();const j=await claim();assert.ok((await post('renew',j)).ok);
  const c={...j,step:1,progress:'40/100'};
  assert.ok((await post('checkpoint',c)).ok);assert.equal((await post('checkpoint',c)).code,409);
  await expire();const fresh=await claim();assert.equal(fresh.progress,c.progress);
  assert.equal((await post('finish',{...j,answer:'old'})).code,409);assert.equal(attempts,0);
});
test('three expirations stop crash loop',async()=>{
  await push();for(let i=1;i<=3;i++){assert.equal((await claim()).attempt,i);await expire()}
  assert.equal(await claim(),null);assert.equal((await db.prepare('SELECT state FROM jobs').first()).state,'blocked');
});
for(const f of [true,false])test('no repeat send after '+(f?'ambiguous failure':'success'),async()=>{
  fail=f;await push();const p={...await claim(),answer:'آزمایش'};
  assert.equal((await post('finish',p)).state,f?'verify':'done');
  assert.equal((await post('finish',p)).code,409);assert.equal(attempts,1);assert.equal(await claim(),null);
});
test('recovery of interrupted delivery never resends',async()=>{
  await push();await db.prepare("UPDATE jobs SET state='sending',changed=0").run();
  assert.equal(await claim(),null);assert.equal((await db.prepare('SELECT state FROM jobs').first()).state,'verify');assert.equal(attempts,0);
});
import {processOne} from './client.mjs';
test('client can recover a stored answer without re-running inference',async()=>{
  await push();let count=0;
  const model=async()=>{count++;return 'خروجی آزمایشی'};
  const interrupt=async(path,b)=>{if(path==='finish')throw Error('simulated crash');return post(path,b)};
  await assert.rejects(processOne(interrupt,model),/simulated crash/);
  await expire();assert.equal(await processOne(post,model),'done');
  assert.equal(count,1);assert.equal(attempts,1);
});
test('health endpoint checks schema',async()=>{
 const r=await mf.dispatchFetch('https://bridge.test/health');
 assert.deepEqual(await r.json(),{ok:true});
});
test('only accepts text from the owner in a private chat', async () => {
  const headers={'X-Telegram-Bot-Api-Secret-Token':'hook'};
  for(const chat of [{id:20,type:'group'},{id:21,type:'private'}]){
    const r=await post('telegram',{update_id:9,message:{text:'skip',chat,from:{id:20}}},headers);
    assert.ok(r.ignored);
  }
  assert.equal(await claim(),null);
});
test('completed work expires after a week, unresolved work stays available',async()=>{
  await push(1); await push(2);
  await db.prepare("UPDATE jobs SET state='done',changed=0 WHERE id=1").run();
  await db.prepare("UPDATE jobs SET state='verify',changed=0 WHERE id=2").run();
  assert.equal(await claim(),null);
  const rows=(await db.prepare("SELECT id,state FROM jobs").all()).results;
  assert.deepEqual(rows,[{id:2,state:'verify'}]);
});
test('full queue rejects new jobs without losing duplicate acknowledgements',async()=>{
  await db.prepare(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000)
    INSERT INTO jobs(id,prompt) SELECT i,'test' FROM n`).run();
  assert.equal((await push(1000)).ok,true);
  assert.equal((await push(1001)).code,503);
  assert.equal((await db.prepare('SELECT count(*) n FROM jobs').first()).n,1000);
});
test('oversized request with no declared length is rejected',async()=>{
  const stream=new ReadableStream({start(controller){
    for(let i=0;i<5;i++)controller.enqueue(new Uint8Array(16384));
    controller.close();
  }});
  const r=await mf.dispatchFetch('https://bridge.test/status',{method:'POST',
    headers:{authorization:'Bearer '+KEY},body:stream,duplex:'half'});
  assert.equal(r.status,413);
});

// ---------- runtime node, front door and watchdog ----------
const NODE_KEY='n'.repeat(40);
const nodeHeaders={authorization:'Bearer '+NODE_KEY};
const register=(url='https://demo-words.trycloudflare.com')=>mf.dispatchFetch('https://bridge.test/node/register',
  {method:'POST',headers:nodeHeaders,body:JSON.stringify({url})});
test('node registration needs the node key and only accepts https',async()=>{
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/register',
    {method:'POST',body:JSON.stringify({url:'https://demo-words.trycloudflare.com'})})).status,403);
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/register',
    {method:'POST',headers:{authorization:'Bearer '+KEY},body:'{}'})).status,403);
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/register',{method:'POST',
    headers:nodeHeaders,body:JSON.stringify({url:'http://plain.example'})})).status,400);
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/register',{method:'POST',
    headers:nodeHeaders,body:JSON.stringify({url:'https://a.example/?x=1'})})).status,400);
});
test('front door proxies to the registered node and survives a stale heartbeat',async()=>{
  await db.prepare('DELETE FROM nodes').run();
  assert.equal((await mf.dispatchFetch('https://bridge.test/api/status')).status,503);
  assert.equal((await register()).status,200);
  const res=await mf.dispatchFetch('https://bridge.test/whatever/path?q=1',{headers:{'cf-connecting-ip':'1.2.3.4'}});
  assert.equal(res.status,200);
  assert.equal(await res.text(),'proxied /whatever/path?q=1');
  await db.prepare('UPDATE nodes SET heartbeat=0').run();
  assert.equal((await mf.dispatchFetch('https://bridge.test/api/status')).status,503);
  await db.prepare('DELETE FROM nodes').run();
});
test('a shift can announce that it is leaving, and a dead tunnel answers 503 at once',async()=>{
  await register();
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/stop',{method:'POST',headers:nodeHeaders,body:'{}'})).status,200);
  assert.equal((await mf.dispatchFetch('https://bridge.test/api/status')).status,503);
  await register('https://dead-tunnel.trycloudflare.com');
  const dead=await mf.dispatchFetch('https://bridge.test/x');
  assert.equal(dead.status,503);
  assert.equal((await dead.json()).error,'node offline');
  assert.equal(dead.headers.get('retry-after'),'5');
  assert.equal((await db.prepare('SELECT url FROM nodes WHERE id=1').first()).url,'https://dead-tunnel.trycloudflare.com');
  // A different owner cannot seize the node just because of one failed request.
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/heartbeat',{method:'POST',headers:nodeHeaders,
    body:JSON.stringify({url:'https://demo-words.trycloudflare.com',label:'99'})})).status,409);
  // The registered owner can update its address after a legitimate recovery.
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/heartbeat',{method:'POST',headers:nodeHeaders,
    body:JSON.stringify({url:'https://demo-words.trycloudflare.com',label:''})})).status,200);
  assert.equal((await mf.dispatchFetch('https://bridge.test/api/status')).status,200);
  await db.prepare('DELETE FROM nodes').run();
});
test('node heartbeat refreshes the lease',async()=>{
  await register();
  await db.prepare('UPDATE nodes SET heartbeat=0').run();
  assert.equal((await mf.dispatchFetch('https://bridge.test/node/heartbeat',{method:'POST',headers:nodeHeaders,body:'{}'})).status,200);
  const info=await (await mf.dispatchFetch('https://bridge.test/node',{method:'POST',headers:nodeHeaders,body:'{}'})).json();
  assert.equal(info.node.stale,false);
  await db.prepare('DELETE FROM nodes').run();
});
test('long answers are delivered as several messages',async()=>{
  sent.length=0;
  await push();
  const job={...await claim(),answer:'سطر\n'.repeat(2200)};
  assert.equal((await post('finish',job)).state,'done');
  assert.ok(sent.length>=2&&sent.length<=3);
  assert.ok(sent.every(t=>t.length<=3900));
});

import {randomBytes} from 'node:crypto';
import {storeClient,seal,openArchive,hash} from './backup.mjs';
const storeKey='x'.repeat(40);
const testStore=(transport=(u,o)=>mf.dispatchFetch(u,o))=>storeClient('https://bridge.test',storeKey,transport);
const vaultReq=(path,method,bytes=1,token=storeKey)=>mf.dispatchFetch('https://bridge.test/backups'+path,{
  method,headers:{authorization:'Bearer '+token,'X-Archive-Bytes':String(bytes)}});
const emptyStore=async()=>await db.prepare('DELETE FROM snapshots').run();
test('a sending job blocks the following job until delivery is resolved',async()=>{
  await push();await push(2);
  await db.prepare("UPDATE jobs SET state='sending' WHERE id=1").run();
  assert.equal(await claim(),null);
  await db.prepare("UPDATE jobs SET changed=0 WHERE id=1").run();
  assert.equal((await claim()).id,2);
});
test('queue key cannot read backups and backup key cannot claim jobs',async()=>{
  assert.equal((await vaultReq('','GET',1,'test')).status,403);
  assert.equal((await post('claim',{}, {authorization:'Bearer '+storeKey})).code,403);
  assert.equal((await vaultReq('/'+'b'.repeat(64)+'/start','POST',64*1024*1024+1)).status,413);
});
test('authenticated encrypted multi-part upload and recovery through Worker',async()=>{
  await emptyStore();
  const key=randomBytes(32),plain=randomBytes(530001),packet=seal(plain,key);
  const c=testStore(),id=await c.upload(packet,key);
  assert.equal(await c.upload(packet,key),id);
  const rows=await c.list();
  assert.equal(rows.length,1);
  const restored=await c.download(id,rows[0].bytes);
  assert.ok(openArchive(restored,key).equals(plain));
  assert.throws(()=>openArchive(restored,randomBytes(32)));
  restored[200]^=1;
  assert.throws(()=>openArchive(restored,key));
});
test('incomplete upload cannot displace a complete version or grow unbounded',async()=>{
  await emptyStore();const key=randomBytes(32),c=testStore();
  const id=await c.upload(seal(randomBytes(128),key),key);
  const p='/'+hash(randomBytes(32));
  assert.equal((await vaultReq(p+'/start','POST')).status,200);
  assert.equal((await vaultReq(p+'/commit','POST')).status,409);
  assert.equal((await vaultReq('/'+hash(randomBytes(32))+'/start','POST')).status,409);
  assert.deepEqual((await c.list()).map(x=>x.id),[id]);
  await db.prepare('UPDATE snapshots SET created=0 WHERE ready=0').run();
  await c.upload(seal(randomBytes(128),key),key);
  assert.equal((await c.list()).length,2);
});
test('readback corruption stops promotion and retry resumes without duplicate chunks',async()=>{
  await emptyStore();const key=randomBytes(32),packet=seal(randomBytes(100),key);
  const bad=testStore((u,o)=>o.method==='GET'?new Response(Buffer.alloc(packet.length)):mf.dispatchFetch(u,o));
  await assert.rejects(bad.upload(packet,key));
  assert.equal((await testStore().list()).length,0);
  await testStore().upload(packet,key);
  assert.equal((await db.prepare('SELECT count(*) n FROM snapshot_parts').first()).n,1);
});
test('rotation keeps three latest complete backups and removes expired parts',async()=>{
  await emptyStore();const key=randomBytes(32),c=testStore(),ids=[];
  for(let i=0;i<5;i++)ids.unshift(await c.upload(seal(randomBytes(12),key),key));
  assert.deepEqual((await c.list()).map(x=>x.id),ids.slice(0,3));
  assert.equal((await db.prepare('SELECT count(*) n FROM snapshot_parts').first()).n,3);
  assert.equal((await vaultReq('/'+ids[0]+'/0','PUT')).status,409);
});
test('a configured Worker is required for backup access and secrets cannot be reused',async()=>{
  const mod=(await import('./worker.mjs')).default;
  const req=new Request('https://bridge.test/backups',{headers:{authorization:'Bearer '+storeKey}});
  assert.equal((await mod.fetch(req,{})).status,403);
  const duplicate=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',bindings:{BRIDGE_KEY:storeKey,BACKUP_TOKEN:storeKey}});
  try {
    assert.equal((await duplicate.dispatchFetch(req.url,{headers:{authorization:'Bearer '+storeKey}})).status,403);
  }finally{await duplicate.dispose()}
});
test('a chunk with the wrong size cannot become a recovery point',async()=>{
  await emptyStore();
  const p='/'+hash(randomBytes(32));
  await vaultReq(p+'/start','POST',8);
  for(const size of [7,9]){
    const r=await mf.dispatchFetch('https://bridge.test/backups'+p+'/0',{method:'PUT',body:randomBytes(size),headers:{authorization:'Bearer '+storeKey}});
    assert.ok([400,413].includes(r.status));
  }
  assert.equal((await vaultReq(p+'/commit','POST')).status,409);
  assert.deepEqual(await testStore().list(),[]);
});

test('the node can publish a second address for the router panel',async()=>{
  await db.prepare('DELETE FROM nodes').run();
  const reg=await postNode('node/register',{url:'https://demo-words.trycloudflare.com',omni:'https://omni-words.trycloudflare.com/panel/',label:'run1'});
  assert.ok(reg.ok);assert.equal(reg.omni,'https://omni-words.trycloudflare.com');
  let n=(await postNode('node',{})).node;
  assert.equal(n.omni_url,'https://omni-words.trycloudflare.com');
  // a heartbeat that forgets the panel keeps the known address
  await postNode('node/heartbeat',{url:'https://demo-words.trycloudflare.com',label:'run1'});
  n=(await postNode('node',{})).node;
  assert.equal(n.omni_url,'https://omni-words.trycloudflare.com');
  // an explicit empty value clears it, and stopping the node clears everything
  await postNode('node/heartbeat',{url:'https://demo-words.trycloudflare.com',omni:'',label:'run1'});
  assert.equal((await postNode('node',{})).node.omni_url,null);
  await postNode('node/stop',{label:'run1'});
  assert.equal((await postNode('node',{})).node,null);
  await postNode('node/register',{url:'https://demo-words.trycloudflare.com',omni:'http://plain.example'});
  assert.equal((await postNode('node',{})).node.omni_url,null,'only https addresses are accepted');
});

test('state summarises the fleet without leaking the tunnel address',async()=>{
  await postNode('node/register',{url:'https://demo-words.trycloudflare.com',omni:'https://omni.example.com',label:'run42'});
  await db.prepare("INSERT INTO snapshots(id,bytes,created,ready) VALUES('abcdef1234567890',1234,7,1)").run();
  const r=await mf.dispatchFetch('https://bridge.test/state');
  const body=await r.json();
  assert.equal(r.status,200);assert.equal(body.ok,true);
  assert.equal(body.node.fresh,true);assert.equal(body.node.panel,true);
  assert.equal(body.node.label,'run42');
  assert.deepEqual(body.backup,{id:'abcdef12',bytes:1234,created:7});
  assert.equal(JSON.stringify(body).includes('trycloudflare'),false);
  await postNode('node/stop',{label:'run42'});
  assert.equal((await (await mf.dispatchFetch('https://bridge.test/state')).json()).node,null);
  await db.prepare('DELETE FROM snapshots').run();
});

test('a restarting container answers with a clean retryable error',async()=>{
  const mf2=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',d1Databases:['DB'],
    bindings:{BACKUP_TOKEN:'x'.repeat(40),OWNER_ID:'20',BOT_TOKEN:'fake',WEBHOOK_SECRET:'hook',BRIDGE_KEY:KEY,NODE_KEY:'n'.repeat(40)},
    outboundService:async()=>new Response('bad gateway',{status:502})});
  try{
    const db2=await mf2.getD1Database('DB');
    for(const s of fs.readFileSync('schema.sql','utf8').split(';'))if(s.trim())await db2.prepare(s).run();
    const init={method:'POST',headers:{authorization:'Bearer '+'n'.repeat(40)},body:JSON.stringify({url:'https://demo-words.trycloudflare.com'})};
    const reg=await mf2.dispatchFetch('https://bridge.test/node/register',init);
    assert.ok(reg.ok,'registration accepted');
    const r=await mf2.dispatchFetch('https://bridge.test/login');
    assert.equal(r.status,503);
    assert.equal((await r.json()).error,'node restarting');
    assert.ok(await db2.prepare('SELECT id FROM nodes WHERE id=1').first(),'the node stays registered');
  }finally{await mf2.dispose()}
});

test('a different runner cannot register, renew or release a fresh owner',async()=>{
  const url='https://demo-words.trycloudflare.com';
  const first=await postNode('node/register',{url,label:'owner-a'});assert.equal(first.code,200);
  assert.equal((await postNode('node/register',{url,label:'owner-b'})).code,409);
  assert.equal((await postNode('node/heartbeat',{url,label:'owner-b'})).code,409);
  assert.equal((await postNode('node/stop',{label:'owner-b'})).code,409);
  assert.equal((await postNode('node/stop',{})).code,409);
  assert.equal((await postNode('node',{})).node.label,'owner-a');
  await db.prepare('UPDATE nodes SET heartbeat=0').run();
  assert.equal((await postNode('node/register',{url,label:'owner-b'})).code,200);
  assert.equal((await postNode('node/stop',{label:'owner-a'})).code,409);
  assert.equal((await postNode('node/stop',{label:'owner-b'})).code,200);
});

test('R2 mirror is encrypted, independently recoverable and quota-bounded',async()=>{
  const isolated=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',d1Databases:['DB'],r2Buckets:['VAULT'],bindings:{BACKUP_TOKEN:storeKey,BRIDGE_KEY:KEY,NODE_KEY:NODE_KEY}});
  try{
    const db2=await isolated.getD1Database('DB');
    for(const s of fs.readFileSync('schema.sql','utf8').split(';'))if(s.trim())await db2.prepare(s).run();
    const client=storeClient('https://bridge.test',storeKey,(u,o)=>isolated.dispatchFetch(u,o));
    const key=randomBytes(32),plain=randomBytes(320000),packet=seal(plain,key);
    const id=await client.upload(packet,key);
    let health;
    for(let i=0;i<30;i++){health=await (await isolated.dispatchFetch('https://bridge.test/r2-health')).json();if(health.copies===1)break;await new Promise(r=>setTimeout(r,100))}
    assert.equal(health.copies,1);assert.equal(health.bytes,packet.length);assert.equal(health.cap_bytes,7*64*1024*1024);
    const bucket=await isolated.getR2Bucket('VAULT'),objects=await bucket.list();
    assert.equal(objects.objects.length,1);assert.match(objects.objects[0].key,/^backups\/slot-[0-3]\.hbr$/);
    const raw=Buffer.from(await (await bucket.get(objects.objects[0].key)).arrayBuffer());assert.equal(hash(raw),id);assert.deepEqual(raw,packet);
    await db2.prepare('DELETE FROM snapshots').run();
    const [meta]=await client.list();assert.equal(meta.id,id);assert.equal(meta.backend,'r2');
    assert.ok(openArchive(await client.download(id,meta.bytes),key).equals(plain));
    const reg=await isolated.dispatchFetch('https://bridge.test/node/register',{method:'POST',headers:{authorization:'Bearer '+NODE_KEY},body:JSON.stringify({url:'https://demo-words.trycloudflare.com',label:'omni-owner'})});assert.equal(reg.status,200);
    const omniPlain=Buffer.from('synthetic router profile, not real secrets'),omniPacket=seal(omniPlain,key),omniId=hash(omniPacket);
    const omniURL='https://bridge.test/omni-backups/'+omniId;
    const omniHeaders={authorization:'Bearer '+storeKey,'X-Archive-Bytes':String(omniPacket.length),'X-Runner-Label':'wrong-owner'};
    assert.equal((await isolated.dispatchFetch(omniURL,{method:'PUT',body:omniPacket,headers:omniHeaders})).status,409);
    omniHeaders['X-Runner-Label']='omni-owner';
    const uploaded=await isolated.dispatchFetch(omniURL,{method:'PUT',body:omniPacket,headers:omniHeaders});assert.equal(uploaded.status,200);
    const restored=await isolated.dispatchFetch(omniURL,{headers:{authorization:'Bearer '+storeKey}});assert.equal(restored.status,200);
    assert.ok(openArchive(Buffer.from(await restored.arrayBuffer()),key).equals(omniPlain));
    assert.equal((await isolated.dispatchFetch(omniURL,{headers:{authorization:'Bearer '+KEY}})).status,403);
    const health2=await (await isolated.dispatchFetch('https://bridge.test/r2-health')).json();assert.equal(health2.omni_copies,1);
    const month=new Date().toISOString().slice(0,7);
    await db2.prepare('INSERT OR REPLACE INTO control(k,v) VALUES(?,?)').bind('r2:budget:read:'+month,'100000').run();
    const denied=await isolated.dispatchFetch('https://bridge.test/backups/'+id+'/0?source=r2',{headers:{authorization:'Bearer '+storeKey}});
    assert.equal(denied.status,429);
    await db2.prepare('INSERT OR REPLACE INTO control(k,v) VALUES(?,?)').bind('r2:budget:write:'+month,'50000').run();
    await client.upload(seal(randomBytes(128),key),key);
    assert.equal((await bucket.list()).objects.length,2,'write cap blocks a new R2 object; D1 still works');
  }finally{await isolated.dispose()}
});

test('durable stages resume from the last committed output; legacy clients cannot accidentally execute them',async()=>{
  const data={requestId:'synthetic-task-0001',steps:[{prompt:'First step',replaySafe:true},{prompt:'Second step',replaySafe:true}]};
  const r=await post('task-submit',data);assert.equal(r.code,200);assert.ok(r.id<0);
  assert.equal((await post('task-submit',data)).id,r.id);
  assert.equal((await post('task-submit',{...data,steps:['different']})).code,409);
  assert.equal(await claim(),null);
  const prompts=[];
  const model=async prompt=>{prompts.push(prompt);return 'completed '+prompts.length;};
  assert.equal(await processOne(post,model),'checkpointed');
  const status=await post('task-status',{id:r.id});assert.equal(status.completed,1);assert.deepEqual(status.results,['completed 1']);
  const claimed=(await post('claim',{protocol:2})).job;assert.equal(claimed.step,1);
  assert.ok((await post('stage-start',{...claimed,step:1})).ok);
  await expire();
  assert.equal(await processOne(post,model),'done');
  assert.match(prompts[1],/completed 1/);
  const done=await post('task-status',{id:r.id});assert.equal(done.state,'done');assert.equal(done.completed,2);
  assert.equal(prompts.filter(p=>p.includes('CURRENT STEP 1/2')).length,1);assert.equal(attempts,0);
});
test('ambiguous tool stage pauses instead of replaying; explicit owner confirmation can resume',async()=>{
  const {id}=await post('task-submit',{requestId:'synthetic-task-0002',steps:['do a non-idempotent step']});
  const j=(await post('claim',{protocol:2})).job;
  assert.ok((await post('stage-start',{...j,step:0})).ok);
  await expire();
  assert.equal((await post('claim',{protocol:2})).job,null);
  assert.equal((await post('task-status',{id})).state,'verify');
  assert.equal((await post('task-resume',{id})).code,409);
  assert.equal((await post('task-resume',{id,confirmReplay:true})).state,'queued');
  assert.equal(await processOne(post,async()=> 'verified result'),'done');
});
test('explicit replay-safe stage failures back off, and final checkpoint is never recomputed',async()=>{
  const {id}=await post('task-submit',{requestId:'synthetic-task-0003',steps:[{prompt:'summarize',replaySafe:true}]});
  let calls=0;
  assert.equal(await processOne(post,async()=>{calls++;throw Error('temporary');}),'queued');
  assert.equal((await post('claim',{protocol:2})).job,null);
  await db.prepare('UPDATE jobs SET until_ts=0 WHERE id=?').bind(id).run();
  const interruption=async(path,b)=>{if(path==='finish'||path==='stage-fail')throw Error('crash');return post(path,b)};
  await assert.rejects(processOne(interruption,async()=>{calls++;return 'saved summary'}));
  await expire();
  assert.equal(await processOne(post,async()=>{throw Error('must not recompute');}),'done');
  assert.equal(calls,2);
  assert.equal((await post('task-status',{id})).answer,'[1] saved summary');
});
test('owner Telegram step command creates a durable task, while other clients cannot claim it',async()=>{
  const r=await post('telegram',{update_id:17,message:{text:'/steps\nfirst\nretry: second',from:{id:20},chat:{id:20,type:'private'}}},{'X-Telegram-Bot-Api-Secret-Token':'hook'});
  assert.ok(r.ok);assert.equal(await claim(),null);
  const job=(await post('claim',{protocol:2})).job;assert.equal(job.id,17);
  assert.ok(job.prompt.includes('"replaySafe":true'));
});

test('a transient route failure preserves the owner and recovers without registration or replay',async()=>{
  flaky=0;
  await register('https://flaky-tunnel.trycloudflare.com');
  const first=await mf.dispatchFetch('https://bridge.test/api/chat',{method:'POST',body:'one'});
  assert.equal(first.status,503);assert.equal(flaky,1);
  assert.equal((await db.prepare('SELECT url FROM nodes WHERE id=1').first()).url,'https://flaky-tunnel.trycloudflare.com');
  const second=await mf.dispatchFetch('https://bridge.test/api/status');
  assert.equal(second.status,200);assert.equal(await second.text(),'back');
});

test('v5 diagnostics only accept owner, redact and retain transitions',async()=>{
  const label='v5-test-owner';
  await postNode('node/register',{url:'https://demo-words.trycloudflare.com',label});
  let a=await postNode('node/heartbeat',{label,diagnostics:{hermes_local:'ok',omni_local:'down',providers:'private-value',secret:'private-value'}});
  assert.equal(a.code,200);
  assert.equal((await postNode('node/heartbeat',{label:'other',diagnostics:{hermes_local:'down'}})).code,409);
  let r=await mf.dispatchFetch('https://bridge.test/system-health');
  let h=await r.json();
  assert.equal(h.routing_revision,5);
  assert.equal(h.diagnostics.status.hermes_local,'ok');
  assert.equal(h.diagnostics.status.omni_local,'down');
  assert.equal(h.diagnostics.status.providers,'unknown');
  assert.equal(h.diagnostics.history,undefined);
  assert.ok(!JSON.stringify(h).includes('private-value'));
  await postNode('node/heartbeat',{label,diagnostics:{hermes_local:'ok',omni_local:'down'}});
  await postNode('node/heartbeat',{label,diagnostics:{hermes_local:'ok',omni_local:'ok'}});
  r=await mf.dispatchFetch('https://bridge.test/system-health',{headers:{authorization:'Bearer '+KEY}});
  h=await r.json();
  assert.equal(h.diagnostics.history.at(-1).changes.omni_local,'ok');
  await db.prepare('UPDATE nodes SET heartbeat=0').run();
  h=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();
  assert.equal(h.diagnostics.fresh,false);
  assert.equal(h.diagnostics.status.hermes_local,'unknown');
});
test('v5 queue snapshot private, consistent and never includes a lease token',async()=>{
  const label='queue-owner';
  await postNode('node/register',{url:'https://demo-words.trycloudflare.com',label});
  await push();await claim();
  let r=await mf.dispatchFetch('https://bridge.test/queue-snapshot');
  assert.equal(r.status,403);
  const headers={authorization:'Bearer '+'x'.repeat(40),'X-Runner-Label':label};
  r=await mf.dispatchFetch('https://bridge.test/queue-snapshot',{headers:{...headers,'X-Runner-Label':'other'}});
  assert.equal(r.status,409);
  r=await mf.dispatchFetch('https://bridge.test/queue-snapshot',{headers});
  assert.equal(r.status,200);const doc=await r.json();
  assert.equal(doc.jobs.length,1);assert.equal(doc.jobs[0].state,'active');
  assert.equal(doc.jobs[0].token,undefined);
  assert.equal(doc.jobs[0].prompt,'یک آزمایش');
  await db.prepare("UPDATE jobs SET prompt=?").bind('a'.repeat(250001)).run();
  assert.equal((await mf.dispatchFetch('https://bridge.test/queue-snapshot',{headers})).status,413);
});
test('v5 monitor page and optional quota guard',async()=>{
  const r=await mf.dispatchFetch('https://bridge.test/monitor');
  assert.equal(r.status,200);assert.match(await r.text(),/OmniRoute/);
  const key='v2:budget:'+new Date().toISOString().slice(0,7)+':write';
  await db.prepare('INSERT OR REPLACE INTO control(k,v) VALUES(?,?)').bind(key,'150000').run();
  const h=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();
  assert.equal(h.quota.pause_optional,true);
  await db.prepare('DELETE FROM control WHERE k=?').bind(key).run();
});

import {providerStatus,fingerprint} from './node/stability.mjs';
test('provider telemetry is passive and validates counts',()=>{
  assert.equal(providerStatus('{"checks":{"providers":{"total":2,"healthy":1,"degraded":1,"down":0}}}'),'degraded');
  assert.equal(providerStatus('{"checks":{"providers":{"total":1,"healthy":0,"degraded":0,"down":1}}}'),'down');
  assert.equal(providerStatus('{"status":"healthy"}'),'unknown');
});
test('profile metadata detects changed files and refuses symlinks',()=>{
  const d=fs.mkdtempSync('/tmp/hermes-v5-fingerprint-');
  try{fs.writeFileSync(d+'/state.db','a');const before=fingerprint(d);assert.equal(fingerprint(d),before);fs.writeFileSync(d+'/state.db','bb');assert.notEqual(fingerprint(d),before);fs.symlinkSync('/etc/passwd',d+'/link');assert.throws(()=>fingerprint(d));}finally{fs.rmSync(d,{recursive:true,force:true})}
});

import {guardedRelease,singleActive} from './release-guard.mjs';
test('release guard rolls back its unhealthy deployment but never another operator’s version',async()=>{
  const old='12345678-1234-1234-1234-123456789abc',next='22345678-1234-1234-1234-123456789abc',other='32345678-1234-1234-1234-123456789abc';
  assert.equal(singleActive({deployments:[{versions:[{version_id:old,percentage:100}]}]}),old);
  assert.throws(()=>singleActive({deployments:[{versions:[{version_id:old,percentage:50},{version_id:next,percentage:50}]}]}));
  let active=old,rollbacks=0;
  const scenario={active:async()=>active,probe:async current=>!current,deploy:async()=>{active=next;return next},rollback:async v=>{rollbacks++;active=v},sleep:async()=>{}};
  await assert.rejects(guardedRelease(scenario),/previous healthy version restored/);assert.equal(active,old);assert.equal(rollbacks,1);
  await assert.rejects(guardedRelease({...scenario,probe:async()=>false}),/previous deployment is not verified/);assert.equal(active,old);
  await assert.rejects(guardedRelease({...scenario,deploy:async()=>{active=other;return next}}),/changed independently/);assert.equal(active,other);assert.equal(rollbacks,1);
  active=old;assert.deepEqual(await guardedRelease({...scenario,probe:async()=>true}),{version:next,rolledBack:false});
});

import vm from 'node:vm';
import {providerReport} from './node/stability.mjs';
test('monitor page is mobile ready, has a nonce and syntactically valid script',async()=>{
 const res=await mf.dispatchFetch('https://bridge.test/monitor');assert.equal(res.status,200);
 const html=await res.text(),script=html.match(/<script nonce="([a-f0-9]+)">([\s\S]+?)<\/script>/);
 assert.ok(script);new vm.Script(script[2]);assert.ok(res.headers.get('content-security-policy').includes("'nonce-"+script[1]+"'"));
 assert.match(html,/OmniRoute/);assert.match(html,/تست دسترسی سرویس‌ها/);assert.match(html,/viewport/);
 assert.ok(!html.includes('k'.repeat(40)));assert.equal(res.headers.get('cache-control'),'no-store');
});
test('manual path check is bounded, shared, redacted and distinct from authentication',async()=>{
 const label='monitor-test';
 await postNode('node/register',{url:'https://probe-hermes.trycloudflare.com',omni:'https://probe-omni.trycloudflare.com',label});
 const [a,b]=await Promise.all([post('monitor/check'),post('monitor/check')]);
 assert.equal(a.code,200);assert.equal(b.code,200);assert.equal(probeCalls,2);
 const first=[a,b].find(x=>x.check?.hermes);
 assert.equal(first.check.hermes.state,'auth_required');assert.equal(first.check.hermes.code,401);assert.equal(first.check.omni.providers.healthy,2);
 assert.ok(!JSON.stringify(first).includes('trycloudflare.com'));assert.ok(!JSON.stringify(first).includes('must-not-leak'));assert.ok(!JSON.stringify(first).includes(label));
 const again=await post('monitor/check');assert.equal(again.cached,true);assert.equal(probeCalls,2);
 const h=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();
 assert.equal(h.dashboard_revision,2);assert.equal(h.private_view,false);assert.equal(h.live_check.omni.state,'reachable');assert.ok(!('queue' in h));
 assert.equal((await post('monitor/check',{}, {Origin:'https://evil.test'})).code,403);
 await db.prepare('UPDATE nodes SET heartbeat=0').run();assert.equal((await post('monitor/check')).code,503);
 const stale=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();assert.equal(stale.live_check,null);
});
test('path check will not fetch arbitrary hosts from registry',async()=>{
 await postNode('node/register',{url:'https://example.invalid',omni:'https://example.invalid',label:'monitor-unsupported'});
 const r=await post('monitor/check');assert.equal(r.code,200);assert.equal(r.check.hermes.state,'unsupported');assert.equal(r.check.omni.state,'unsupported');assert.equal(probeCalls,0);
});
test('numeric telemetry is bounded, sanitized and stale observations are not fresh',async()=>{
 const now=Math.floor(Date.now()/1000),label='monitor-telemetry';
 await postNode('node/register',{url:'https://demo-words.trycloudflare.com',label});
 const payload={hermes_local:'ok',disk:'ok',memory:'ok',disk_available:1024,disk_total:2048,memory_available:512,memory_total:1024,provider_counts:{total:3,healthy:2,degraded:1,down:0,key:'never-share'},observed_at:now,profile_attempt_at:now,release:'abcdef1'};
 await postNode('node/heartbeat',{label,diagnostics:payload});
 let h=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();
 assert.equal(h.diagnostics.telemetry.disk.total,2048);assert.equal(h.diagnostics.telemetry.providers.total,3);assert.equal(h.diagnostics.telemetry.release,'abcdef1');assert.ok(!JSON.stringify(h).includes('never-share'));
 await postNode('node/heartbeat',{label,diagnostics:{...payload,observed_at:now-200}});
 h=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();assert.equal(h.diagnostics.fresh,false);assert.deepEqual(h.diagnostics.telemetry,{});
 await postNode('node/heartbeat',{label,diagnostics:{...payload,observed_at:now,disk_available:3000,release:'<script>',provider_counts:{total:2,healthy:3,degraded:0,down:0}}});
 h=await (await mf.dispatchFetch('https://bridge.test/system-health')).json();assert.equal(h.diagnostics.telemetry.disk,null);assert.equal(h.diagnostics.telemetry.release,null);assert.equal(h.diagnostics.telemetry.providers,null);
 const privateH=await (await mf.dispatchFetch('https://bridge.test/system-health',{headers:{authorization:'Bearer '+KEY}})).json();assert.equal(privateH.private_view,true);assert.ok(privateH.queue);
});
test('provider report keeps only verified numerical counts',()=>{
 assert.deepEqual(providerReport('{"checks":{"providers":{"total":2,"healthy":1,"degraded":0,"down":1,"secret":"private"}}}'),{status:'degraded',counts:{total:2,healthy:1,degraded:0,down:1}});
});
