import test,{before,after,beforeEach} from 'node:test';
import assert from 'node:assert/strict';
import {Miniflare} from 'miniflare';
import fs from 'node:fs';
let mf,db,seen=[];
const now=()=>Math.floor(Date.now()/1000);
before(async()=>{
  mf=new Miniflare({modules:true,scriptPath:'omni.mjs',compatibilityDate:'2026-06-01',d1Databases:['DB'],
    outboundService:async req=>{
      const u=new URL(req.url);seen.push({host:u.host,path:u.pathname,search:u.search,
        headers:Object.fromEntries(req.headers),method:req.method});
      if(u.hostname==='flaky-panel.trycloudflare.com'&&seen.length===1)return new Response('temporary',{status:530});
      if(u.pathname==='/api/app-unavailable')return Response.json({error:'provider temporarily unavailable'},{status:503});
      if(u.hostname==='dead-panel.trycloudflare.com')return new Response('gone',{status:530});
      if(u.hostname==='origin-gone.trycloudflare.com')return new Response('bad gateway',{status:502});
      if(u.pathname==='/api/auth/login')return Response.json({success:false},{status:401});
      return new Response('panel '+u.pathname+u.search,{headers:{'set-cookie':'a=1'}});
    }});
  db=await mf.getD1Database('DB');
  for(const s of fs.readFileSync('schema.sql','utf8').split(';'))if(s.trim())await db.prepare(s).run();
});
after(async()=>await mf?.dispose());
beforeEach(async()=>{seen=[];await db.prepare('DELETE FROM nodes').run()});
const put=async(omni,age=0)=>db.prepare('INSERT OR REPLACE INTO nodes(id,url,heartbeat,started,label,omni_url) VALUES(1,?,?,?,?,?)')
  .bind('https://agent.trycloudflare.com',now()-age,now(),'',omni).run();
const get=(p='/',init={})=>mf.dispatchFetch('https://hermes-omni.test'+p,init);

test('the panel is unreachable until a node publishes it',async()=>{
  let r=await get('/login');
  assert.equal(r.status,503);assert.equal((await r.json()).error,'omniroute offline');
  await put('https://panel-words.trycloudflare.com');
  r=await get('/login?a=1');
  assert.equal(r.status,200);
  assert.equal(await r.text(),'panel /login?a=1');
  assert.equal(seen[0].host,'panel-words.trycloudflare.com');
});
test('edge identity headers are replaced, not forwarded',async()=>{
  await put('https://panel-words.trycloudflare.com');
  await get('/api/x',{headers:{'cf-connecting-ip':'9.9.9.9','x-forwarded-for':'8.8.8.8','cf-ray':'r','cookie':'s=1'}});
  const h=seen[0].headers;
  assert.equal(h['cf-connecting-ip'],undefined);
  assert.equal(h['cf-ray'],undefined);
  assert.equal(h['x-forwarded-for'],'127.0.0.1');
  assert.equal(h['x-forwarded-host'],'hermes-omni.test');
  assert.equal(h['cookie'],'s=1');
});
test('the inference plane is never exposed',async()=>{
  await put('https://panel-words.trycloudflare.com');
  for(const p of ['/v1','/v1/models','/v1/chat/completions']){
    const r=await get(p);assert.equal(r.status,403);assert.equal((await r.json()).error.includes('not exposed'),true);
  }
  assert.equal(seen.length,0);
});
test('a stale or dead panel returns 503 and keeps the registration',async()=>{
  await put('https://panel-words.trycloudflare.com',400);
  assert.equal((await get('/login')).status,503);
  await put('https://dead-panel.trycloudflare.com');
  const r=await get('/login');
  assert.equal(r.status,503);assert.equal((await r.json()).error,'omniroute offline');
  assert.equal((await db.prepare('SELECT omni_url FROM nodes WHERE id=1').first()).omni_url,'https://dead-panel.trycloudflare.com');
});
test('post bodies and methods reach the panel unchanged',async()=>{
  await put('https://panel-words.trycloudflare.com');
  const r=await get('/api/combos',{method:'POST',body:JSON.stringify({name:'x'}),headers:{'content-type':'application/json'}});
  assert.equal(r.status,200);
  assert.equal(seen[0].method,'POST');
});
test('health reports without touching the panel',async()=>{
  const r=await get('/health');
  assert.deepEqual(await r.json(),{ok:true,omni:false});
  await put('https://panel-words.trycloudflare.com');
  assert.deepEqual(await (await get('/health')).json(),{ok:true,omni:true});
  assert.equal(seen.length,0);
});

test('a tunnel without an origin is reported as offline, not as a cloudflare page',async()=>{
  await put('https://origin-gone.trycloudflare.com');
  const r=await get('/login');
  assert.equal(r.status,503);
  assert.equal((await r.json()).error,'omniroute offline');
  assert.equal((await db.prepare('SELECT omni_url FROM nodes WHERE id=1').first()).omni_url,'https://origin-gone.trycloudflare.com');
});
test('guessing the panel password is throttled per address',async()=>{
  await put('https://panel-words.trycloudflare.com');
  const ip={'cf-connecting-ip':'203.0.113.9'};
  for(let i=0;i<20;i++){
    const r=await get('/api/auth/login',{method:'POST',body:'{"password":"x"}',headers:{...ip,'content-type':'application/json'}});
    assert.equal(r.status,401);
  }
  const blocked=await get('/api/auth/login',{method:'POST',body:'{"password":"x"}',headers:{...ip,'content-type':'application/json'}});
  assert.equal(blocked.status,429);
  // a different address is unaffected
  const other=await get('/api/auth/login',{method:'POST',body:'{"password":"x"}',headers:{'cf-connecting-ip':'198.51.100.4','content-type':'application/json'}});
  assert.equal(other.status,401);
});
test('state tells the owner whether the panel is reachable',async()=>{
  assert.deepEqual(await (await get('/state')).json(),{ok:true,online:false,age:null});
  await put('https://panel-words.trycloudflare.com',30);
  assert.deepEqual(await (await get('/state')).json(),{ok:true,online:true,age:30});
});

test('a temporary panel transport failure preserves its route and never replays a POST',async()=>{
  await put('https://flaky-panel.trycloudflare.com');
  const first=await get('/api/combos',{method:'POST',body:'{}'});
  assert.equal(first.status,503);assert.equal(first.headers.get('retry-after'),'5');
  assert.equal(seen.length,1);
  assert.equal((await db.prepare('SELECT omni_url FROM nodes WHERE id=1').first()).omni_url,'https://flaky-panel.trycloudflare.com');
  assert.equal((await get('/login')).status,200);
  const provider=await get('/api/app-unavailable');assert.equal(provider.status,503);
  assert.equal((await provider.json()).error,'provider temporarily unavailable');
});
