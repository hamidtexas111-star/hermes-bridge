const reply = (x, status=200) => Response.json(x,{status,headers:{'Cache-Control':'no-store',...([429,502,503,504].includes(status)?{'Retry-After':'5'}:{})}});
const conflict = () => reply({error:'lost lease or duplicate step'},409);
const denied = () => reply({error:'denied'},403);
const now = () => Math.floor(Date.now()/1000);
// Encrypted payloads only. Independent authorization from the message client.
const chunkSize=262144, maxArchive=64*1024*1024; // a migrated full profile can exceed 48 MiB
// A node that has not spoken for this long is considered gone.
const nodeStale=150;
function matches(req,key){
  if(typeof key!=='string'||key.length<32)return false;
  const encoder=new TextEncoder(),h=encoder.encode(req.headers.get('authorization')||'');
  const expected=encoder.encode('Bearer '+key);
  if(h.length!==expected.length)return !crypto.subtle.timingSafeEqual(h,h);
  return crypto.subtle.timingSafeEqual(h,expected);
}
function safeUrl(value){
  try{
    const u=new URL(value);
    return u.protocol==='https:'&&!u.username&&!u.password&&!u.search&&!u.hash?u:null;
  }catch{return null}
}
async function readJson(req,limit=4096){
  if(!req.body)return null;
  let size=0;const chunks=[];
  for await(const part of req.body){
    size+=part.byteLength;
    if(size>limit)return undefined;
    chunks.push(part);
  }
  try{return JSON.parse(await new Blob(chunks).text())}catch{return null}
}
async function archive(req,env,path){
  if(!matches(req,env.BACKUP_TOKEN)||[env.BRIDGE_KEY,env.BOT_TOKEN,env.WEBHOOK_SECRET,env.NODE_KEY].includes(env.BACKUP_TOKEN))return denied();
  const sql=(q,...v)=>env.DB.prepare(q).bind(...v);
  if(req.method==='GET'&&path==='/backups'){
    return reply((await env.DB.prepare('SELECT id,bytes,created FROM snapshots WHERE ready=1 ORDER BY rowid DESC').all()).results);
  }
  const route=path.match(/^\/backups\/([0-9a-f]{64})\/(start|commit|0|[1-9][0-9]{0,2})$/);
  if(!route)return reply({},404);
  const [,id,action]=route;
  if(req.method==='POST'&&action==='start'){
    const bytes=Number(req.headers.get('X-Archive-Bytes'));
    if(!Number.isSafeInteger(bytes)||bytes<1||bytes>maxArchive)return reply({},413);
    await env.DB.batch([
      env.DB.prepare('DELETE FROM snapshots WHERE ready=0 AND created<unixepoch()-300'),
      sql('INSERT OR IGNORE INTO snapshots(id,bytes) VALUES(?,?)',id,bytes)
    ]);
    const row=await sql('SELECT ready,bytes FROM snapshots WHERE id=?',id).first();
    return row?.bytes===bytes?reply({ready:!!row.ready}):reply({error:'another upload is active'},409);
  }
  const item=await sql('SELECT bytes,ready FROM snapshots WHERE id=?',id).first();
  if(!item)return reply({},404);
  const count=Math.ceil(item.bytes/chunkSize);
  if(req.method==='POST'&&action==='commit'){
    if(item.ready)return reply({ok:true});
    const result=await env.DB.batch([
      sql('UPDATE snapshots SET ready=1 WHERE id=? AND ready=0 AND (SELECT count(*) FROM snapshot_parts WHERE id=?)=? RETURNING id',id,id,count),
      env.DB.prepare('DELETE FROM snapshots WHERE ready=1 AND rowid NOT IN (SELECT rowid FROM snapshots WHERE ready=1 ORDER BY rowid DESC LIMIT 3)'),
      env.DB.prepare('DELETE FROM snapshot_parts WHERE id NOT IN (SELECT id FROM snapshots)')
    ]);
    return result[0].results.length?reply({ok:true}):reply({error:'incomplete'},409);
  }
  const n=Number(action);
  if(!Number.isInteger(n)||n>=count)return reply({},400);
  if(req.method==='GET'){
    const part=await sql('SELECT payload FROM snapshot_parts WHERE id=? AND part=?',id,n).first();
    if(part&&!item.ready)await sql('UPDATE snapshots SET created=unixepoch() WHERE id=? AND ready=0 AND created<unixepoch()-30',id).run();
    return part?new Response(new Uint8Array(part.payload),{headers:{'Content-Type':'application/octet-stream','Cache-Control':'no-store'}}):reply({},404);
  }
  if(req.method!=='PUT')return reply({},405);
  if(item.ready)return reply({},409);
  const size=Math.min(chunkSize,item.bytes-n*chunkSize);
  if(!req.body)return reply({},400);
  const data=new ArrayBuffer(size),buf=new Uint8Array(data);
  let offset=0;
  for await(const part of req.body){
    if(offset+part.byteLength>size)return reply({},413);
    buf.set(part,offset);
    offset+=part.byteLength;
  }
  if(offset!==size)return reply({},400);
  // Extend only the staging upload's lease while bytes are moving.
  await env.DB.batch([
    sql('INSERT OR IGNORE INTO snapshot_parts(id,part,payload) SELECT id,?,? FROM snapshots WHERE id=? AND ready=0',n,data,id),
    sql('UPDATE snapshots SET created=unixepoch() WHERE id=? AND ready=0 AND created<unixepoch()-30',id)
  ]);
  return reply({ok:true});
}

// ---------- runtime node registry ----------
async function activeNode(env){
  const row=await env.DB.prepare('SELECT url,heartbeat,started,label FROM nodes WHERE id=1').first();
  if(!row||!row.url||now()-row.heartbeat>=nodeStale)return null;
  return row;
}
async function nodeRoutes(req,env,path){
  if(!['/node','/node/register','/node/heartbeat','/node/stop'].includes(path))return null;
  if(!matches(req,env.NODE_KEY))return denied();
  if(path==='/node'){
    const row=await env.DB.prepare('SELECT url,omni_url,heartbeat,started,label FROM nodes WHERE id=1').first();
    return reply({node:row?{...row,age:now()-row.heartbeat,stale:now()-row.heartbeat>=nodeStale}:null});
  }
  const body=await readJson(req);
  if(!body||typeof body!=='object')return reply({},400);
  const label=typeof body.label==='string'?body.label.slice(0,64):'';
  if(path==='/node/stop'){
    // Legacy unlabeled clients must not delete an identified successor.
    const r=await env.DB.prepare('DELETE FROM nodes WHERE id=1 AND label=?').bind(label).run();
    return r.meta.changes?reply({ok:true}):conflict();
  }
  const url=typeof body.url==='string'?safeUrl(body.url):null;
  if(path==='/node/heartbeat'){
    const omni=body.omni===undefined?null:(safeUrl(String(body.omni))?.origin||'');
    let r;
    if(url){
      r=await env.DB.prepare(`INSERT INTO nodes(id,url,heartbeat,started,label,omni_url) VALUES(1,?,?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET url=excluded.url,heartbeat=excluded.heartbeat,
          omni_url=CASE WHEN excluded.omni_url IS NULL THEN nodes.omni_url ELSE NULLIF(excluded.omni_url,'') END
        WHERE nodes.label=excluded.label`).bind(url.origin+url.pathname.replace(/\/$/,''),now(),now(),label,omni).run();
    }else{
      r=await env.DB.prepare('UPDATE nodes SET heartbeat=? WHERE id=1 AND label=?').bind(now(),label).run();
    }
    if(r.meta.changes&&body.diagnostics)await recordDiagnostics(env,label,body.diagnostics).catch(()=>{});
    return r.meta.changes?reply({ok:true,uptime:now()}):conflict();
  }
  if(!url)return reply({error:'https url required'},400);
  const omni=typeof body.omni==='string'?(safeUrl(body.omni)?.origin||null):null;
  const clean=url.origin+url.pathname.replace(/\/$/,'');
  const r=await env.DB.prepare(`INSERT INTO nodes(id,url,heartbeat,started,label,omni_url) VALUES(1,?,?,?,?,?)
    ON CONFLICT(id) DO UPDATE SET url=excluded.url,heartbeat=excluded.heartbeat,label=excluded.label,omni_url=excluded.omni_url,
      started=CASE WHEN nodes.label=excluded.label THEN nodes.started ELSE excluded.started END
    WHERE nodes.label=excluded.label OR nodes.heartbeat<=excluded.heartbeat-?`).bind(clean,now(),now(),label,omni,nodeStale).run();
  return r.meta.changes?reply({ok:true,url:clean,omni}):conflict();
}
// Small, owner-scoped diagnostics. No user content, credentials, URLs, or inference.
const DIAG_FIELDS=['hermes_local','hermes_path','omni_local','omni_path','providers','disk','memory','profile_backup','queue_backup'];
const DIAG_STATES=['ok','down','unknown','low','failed','skipped','degraded'];
// Only numerical aggregates and validated timestamps are accepted from a node.
function normalizeTelemetry(value){
  if(!value||typeof value!=='object')return {};
  const n=(x,max)=>Number.isSafeInteger(x)&&x>=0&&x<=max?x:null;
  const pair=(available,total)=>{const a=n(available,2**50),t=n(total,2**50);return a!==null&&t>0&&a<=t?{available:a,total:t}:null};
  const p=value.provider_counts;
  let counts=null;
  if(p&&['total','healthy','degraded','down'].every(k=>n(p[k],10000)!==null)&&p.total===p.healthy+p.degraded+p.down)counts={total:p.total,healthy:p.healthy,degraded:p.degraded,down:p.down};
  const sampled=n(value.observed_at,now()+5);
  const ts=x=>n(x,now()+5);
  return {disk:pair(value.disk_available,value.disk_total),memory:pair(value.memory_available,value.memory_total),providers:counts,
    sampled_at:sampled!==null&&sampled>=now()-86400?sampled:null,profile_attempt_at:ts(value.profile_attempt_at),queue_attempt_at:ts(value.queue_attempt_at),
    release:typeof value.release==='string'&&/^[a-f0-9]{7,12}$/.test(value.release)?value.release:null};
}
function normalizeDiagnostics(value){
  if(!value||typeof value!=='object')return null;
  return Object.fromEntries(DIAG_FIELDS.map(k=>[k,DIAG_STATES.includes(value[k])?value[k]:'unknown']));
}
async function recordDiagnostics(env,label,value){
  const status=normalizeDiagnostics(value);
  if(!label||!status)return;
  const key='diagnostics:v5';
  const before=await env.DB.prepare('SELECT v FROM control WHERE k=?').bind(key).first();
  let previous={};try{previous=JSON.parse(before?.v||'{}')}catch{}
  const same=previous.label===label,changes=DIAG_FIELDS.filter(k=>!same||previous.status?.[k]!==status[k]);
  const telemetry=normalizeTelemetry(value);
  const history=Array.isArray(previous.history)?previous.history.slice(-39):[];
  if(changes.length)history.push({at:now(),changes:Object.fromEntries(changes.map(k=>[k,status[k]]))});
  // Compare-and-swap and confirm the registry owner in the same statement.
  const v=JSON.stringify({label,at:now(),status,history,telemetry});
  if(before)await env.DB.prepare("UPDATE control SET v=? WHERE k=? AND v=? AND EXISTS(SELECT 1 FROM nodes WHERE id=1 AND label=?)").bind(v,key,before.v,label).run();
  else await env.DB.prepare("INSERT OR IGNORE INTO control(k,v) SELECT ?,? WHERE EXISTS(SELECT 1 FROM nodes WHERE id=1 AND label=?)").bind(key,v,label).run();
}
async function diagnostics(env,node,authorized){
  let d;try{d=JSON.parse((await env.DB.prepare("SELECT v FROM control WHERE k='diagnostics:v5'").first())?.v||'null')}catch{}
  const sample=d?.telemetry?.sampled_at??d?.at;
  const current=!!d&&!!node&&d.label===node.label;
  const fresh=current&&Number.isFinite(sample)&&now()-sample<nodeStale&&now()-node.heartbeat<nodeStale;
  return {fresh,age:current&&Number.isFinite(sample)?Math.max(0,now()-sample):null,status:fresh?normalizeDiagnostics(d.status):normalizeDiagnostics({}),telemetry:fresh?d.telemetry||{}:{},...(authorized?{history:d?.history||[]}:{})};
}
async function quotaStatus(env){
  const month=UTCmonth(),usage={};
  const {results}=await env.DB.prepare("SELECT k,v FROM control WHERE k LIKE ?").bind('v2:budget:'+month+':%').all();
  for(const [k,limit] of Object.entries(V2BUDGET)){
    const n=Number(results.find(x=>x.k==='v2:budget:'+month+':'+k)?.v||0);
    usage[k]={used:Number.isSafeInteger(n)&&n>=0?n:limit,limit};
  }
  const pause=Object.entries(usage).some(([k,x])=>k!=='restore'&&x.used>=x.limit*.8);
  return {month,usage,pause_optional:pause,scope:'bridge R2 operation reservations only'};
}
async function queueSnapshot(req,env){
  if(!archiveAuthorized(req,env))return denied();
  const label=req.headers.get('X-Runner-Label')||'';
  // One SQLite statement gives a consistent snapshot, including deletion and progress.
  // Never copy lease tokens. Staging history is private and bounded.
  const row=await env.DB.prepare(`WITH selected AS
    (SELECT id,prompt,state,attempt,step,progress,answer,changed FROM jobs ORDER BY id),
    sized AS (SELECT count(*) AS n,coalesce(sum(length(CAST(prompt AS BLOB))+coalesce(length(CAST(progress AS BLOB)),0)+coalesce(length(CAST(answer AS BLOB)),0)),0) AS bytes FROM selected)
    SELECT CASE WHEN n<=1000 AND bytes<=250000 THEN
      (SELECT json_group_array(json_object('id',id,'prompt',prompt,'state',state,'attempt',attempt,'step',step,'progress',progress,'answer',answer,'changed',changed)) FROM selected)
    ELSE NULL END AS data FROM sized WHERE EXISTS(SELECT 1 FROM nodes WHERE id=1 AND label=? AND heartbeat>unixepoch()-?)`).bind(label,nodeStale).first();
  if(!label||!row)return conflict();
  if(!row.data||new TextEncoder().encode(row.data).length>2*1024*1024-32)return reply({error:'queue snapshot limit; previous copy retained'},413);
  return reply({version:1,jobs:JSON.parse(row.data)});
}
// Explicit user-initiated path check. No scheduled probing, no inference, no URLs
// or origin response bodies returned. One globally shared check per minute.
const PROBE_KEY='monitor:check:v1',PROBE_COOLDOWN=60;
function probeTarget(raw,path){
  const u=safeUrl(raw);
  if(!u||u.port||u.pathname!=='/'||!/^[a-z0-9-]+\.trycloudflare\.com$/i.test(u.hostname))return null;
  return u.origin+path;
}
async function probeOrigin(raw,path){
  if(!raw)return {state:'unpublished'};
  const url=probeTarget(raw,path);if(!url)return {state:'unsupported'};
  const started=Date.now();
  try{
    const res=await fetch(url,{redirect:'manual',signal:AbortSignal.timeout(5500),headers:{accept:'application/json'}});
    const code=res.status,ms=Math.max(0,Date.now()-started);
    let counts=null;
    if(code===200&&path==='/api/monitoring/health'&&String(res.headers.get('Content-Type')).includes('application/json')){
      try{const doc=await readJson(res,65536);counts=normalizeTelemetry({provider_counts:doc?.checks?.providers}).providers}catch{}
    }
    try{await res.body?.cancel()}catch{}
    const state=code>=200&&code<300?'reachable':([301,302,303,307,308,401,403].includes(code)?'auth_required':code>=500?'unavailable':'unexpected');
    return {state,code,ms,...(counts?{providers:counts}:{})};
  }catch{return {state:'unavailable',ms:Math.max(0,Date.now()-started)}}
}
function probePublic(doc,node){
  if(!doc||!node||doc.label!==node.label||doc.owner_started!==node.started||now()-node.heartbeat>=nodeStale||doc.state!=='complete')return null;
  return {at:doc.at,age:Math.max(0,now()-doc.at),fresh:now()-doc.at<180,hermes:doc.hermes,omni:doc.omni,next_allowed:doc.started+PROBE_COOLDOWN};
}
async function cachedProbe(env,node){
  let value;try{value=JSON.parse((await env.DB.prepare('SELECT v FROM control WHERE k=?').bind(PROBE_KEY).first())?.v||'null')}catch{}
  return probePublic(value,node);
}
async function monitorCheck(req,env){
  const origin=req.headers.get('Origin');
  if((origin&&origin!==new URL(req.url).origin)||req.headers.get('Sec-Fetch-Site')==='cross-site')return denied();
  const node=await env.DB.prepare('SELECT url,omni_url,label,started,heartbeat FROM nodes WHERE id=1').first();
  if(!node||now()-node.heartbeat>=nodeStale)return reply({error:'no current registration'},503);
  const prior=await env.DB.prepare('SELECT v FROM control WHERE k=?').bind(PROBE_KEY).first();
  let previous;try{previous=JSON.parse(prior?.v||'null')}catch{}
  if(previous&&now()-previous.started<PROBE_COOLDOWN)return reply({cached:true,check:probePublic(previous,node),retry_after:Math.max(1,PROBE_COOLDOWN-(now()-previous.started))});
  const started=now(),pending={label:node.label,owner_started:node.started,state:'pending',started},claim=JSON.stringify(pending);
  // CAS prevents concurrent public calls from causing duplicate origin traffic.
  const locked=prior?await env.DB.prepare('UPDATE control SET v=? WHERE k=? AND v=?').bind(claim,PROBE_KEY,prior.v).run():
    await env.DB.prepare('INSERT OR IGNORE INTO control(k,v) VALUES(?,?)').bind(PROBE_KEY,claim).run();
  if(!locked.meta.changes)return reply({cached:true,check:null,retry_after:PROBE_COOLDOWN});
  const [hermes,omni]=await Promise.all([probeOrigin(node.url,'/api/status'),probeOrigin(node.omni_url,'/api/monitoring/health')]);
  const result={...pending,state:'complete',at:now(),hermes,omni};
  const saved=await env.DB.prepare('UPDATE control SET v=? WHERE k=? AND v=? AND EXISTS(SELECT 1 FROM nodes WHERE id=1 AND label IS ? AND started=? AND heartbeat>unixepoch()-?)').bind(JSON.stringify(result),PROBE_KEY,claim,node.label,node.started,nodeStale).run();
  if(!saved.meta.changes)return reply({error:'registration changed during check'},409);
  return reply({cached:false,check:probePublic(result,node)});
}
function monitorPage(){
  const nonce=crypto.randomUUID().replaceAll('-','');
  return new Response(`<!doctype html>
<html lang="fa" dir="rtl">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><meta name="color-scheme" content="dark light"><title>Hermes Control | مرکز کنترل</title>
<style nonce="${nonce}">
:root{color-scheme:dark;--bg:#0b101b;--surface:#121b2b;--surface2:#182338;--line:#27364c;--text:#f1f5fc;--muted:#9caec7;--accent:#91b7ff;--accent2:#6e92f5;--good:#6fe1b1;--warn:#ffcf7d;--bad:#ff9b9b;--shadow:0 16px 48px #0003;--radius:16px}
:root[data-theme=light]{color-scheme:light;--bg:#f3f6fb;--surface:#fff;--surface2:#edf2fa;--line:#d9e2f0;--text:#17243c;--muted:#546780;--accent:#244ece;--accent2:#4667d9;--good:#087b56;--warn:#9b5900;--bad:#b82d45;--shadow:0 12px 32px #263f6a0c}
*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.65 system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",Tahoma,sans-serif}a{color:var(--accent);text-decoration:none}button,input{font:inherit}button,a.action{min-height:44px;cursor:pointer;border-radius:10px;display:inline-flex;align-items:center;justify-content:center;gap:7px}button{border:1px solid var(--line);padding:8px 13px;color:var(--text);background:var(--surface2)}button:hover,a.action:hover{filter:brightness(1.08)}button:disabled{cursor:default;opacity:.55}button:focus-visible,a:focus-visible,input:focus-visible{outline:2px solid var(--accent);outline-offset:3px}button.primary{background:var(--accent2);border-color:var(--accent2);color:#081328;font-weight:800}:root[data-theme=light] button.primary{color:white}.container{max-width:1220px;margin:auto;padding:0 24px}.top{border-bottom:1px solid var(--line);background:var(--surface)}.top-in{display:flex;align-items:center;justify-content:space-between;gap:14px;padding-block:15px}.brand{display:flex;align-items:center;gap:12px}.mark{direction:ltr;width:42px;height:42px;display:grid;place-items:center;background:var(--accent2);border-radius:12px;color:#081328;font-size:23px;font-weight:900;letter-spacing:-2px}.brand-title{font-weight:800;font-size:18px;line-height:1.3}.brand-sub{color:var(--muted);font-size:11px;letter-spacing:.06em}.top-actions{display:flex;gap:8px}.nav{display:flex;gap:6px;overflow:auto;padding-block:0 12px;scrollbar-width:none}.nav a{color:var(--muted);white-space:nowrap;padding:6px 12px;border-radius:8px;font-weight:600}.nav a:hover{background:var(--surface2);color:var(--text)}main.container{padding-block:24px 44px}.hero{display:grid;grid-template-columns:minmax(0,1.45fr) minmax(240px,1fr);gap:18px;align-items:center;background:linear-gradient(120deg,var(--surface),var(--surface2));border:1px solid var(--line);border-radius:20px;padding:24px;box-shadow:var(--shadow)}.eyebrow{font-size:12px;color:var(--muted);font-weight:600;margin-bottom:6px}h1,h2,h3,p{margin:0}h1{font-size:clamp(21px,3vw,30px);line-height:1.35;letter-spacing:-.45px}h2{font-size:19px;letter-spacing:-.2px}h3{font-size:15px}small,.muted{color:var(--muted)}.hero p{color:var(--muted);margin-top:8px;max-width:55ch}.hero-tools{display:flex;flex-wrap:wrap;gap:8px;margin-top:18px}.hero-side{display:grid;grid-template-columns:1fr 1fr;gap:8px}.quick{background:var(--surface);border:1px solid var(--line);padding:11px 12px;border-radius:12px;display:flex;align-items:center;justify-content:space-between;gap:8px;color:var(--text);min-height:65px}.quick:hover{border-color:var(--accent)}.quick b{display:block;font-size:14px;direction:ltr;text-align:right}.quick small{display:block;font-size:11px}.external{color:var(--accent);font-size:18px}.notice{margin-top:12px;border:1px solid var(--line);border-radius:10px;padding:9px 13px;display:flex;align-items:center;gap:8px;color:var(--muted);background:var(--surface)}.notice[hidden]{display:none}.notice.error{border-color:var(--bad);color:var(--bad)}.notice.warn{border-color:var(--warn);color:var(--warn)}.metrics{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-top:16px}.metric{border:1px solid var(--line);border-radius:var(--radius);background:var(--surface);padding:16px;min-width:0}.metric-label{color:var(--muted);font-size:12px;font-weight:600}.metric-value{font-weight:800;font-size:clamp(20px,3vw,27px);line-height:1.35;margin:8px 0 5px;overflow-wrap:anywhere;font-variant-numeric:tabular-nums}.numeric{direction:ltr;unicode-bidi:isolate;display:inline-block;font-variant-numeric:tabular-nums}.metric small{display:block}.section-head{display:flex;align-items:flex-end;justify-content:space-between;gap:10px;margin:28px 0 12px}.section-head p{font-size:12px;color:var(--muted);margin-top:2px}.grid-2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}.card{background:var(--surface);border:1px solid var(--line);border-radius:var(--radius);padding:17px;min-width:0}.card-title{display:flex;align-items:flex-start;justify-content:space-between;gap:10px;margin-bottom:12px}.service-name{font-size:17px;font-weight:750;direction:ltr;text-align:right}.service-name small{font-size:11px;font-weight:500;display:block;direction:rtl}.badge{display:inline-flex;align-items:center;gap:6px;border-radius:7px;background:var(--surface2);padding:3px 8px;white-space:nowrap;font-size:11px;font-weight:650;line-height:1.55;color:var(--muted)}.badge::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor;flex-shrink:0}.badge.good,.good{color:var(--good)}.badge.warn,.warn{color:var(--warn)}.badge.bad,.bad{color:var(--bad)}.badge.neutral{color:var(--muted)}.details{display:grid;gap:0;margin:0}.detail{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:9px 0;border-top:1px solid var(--line)}.detail dt{color:var(--muted);font-size:12px}.detail dd{margin:0;font-weight:650;text-align:left}.divider{height:1px;background:var(--line);margin:12px 0}.check-line{display:flex;align-items:center;justify-content:space-between;gap:9px;margin-top:9px}.check-line small{font-size:11px}.mini{font:600 11px/1.5 system-ui,Tahoma;direction:ltr;unicode-bidi:isolate;color:var(--muted)}.storage-wrap{display:grid;grid-template-columns:minmax(260px,.8fr) minmax(0,1.2fr);gap:12px}.bar{height:8px;background:var(--surface2);border-radius:20px;overflow:hidden;position:relative;margin:10px 0 7px}.bar span{display:block;height:100%;width:0;background:var(--accent2);border-radius:20px}.bar span.good{background:var(--good)}.bar span.warn{background:var(--warn)}.bar span.bad{background:var(--bad)}.bar.wide{height:12px}.storage-total{font-size:32px;font-weight:800;line-height:1.3;margin:7px 0 2px}.bkv{display:grid;grid-template-columns:1fr 1fr;gap:10px}.backup{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:14px;min-width:0}.backup h3{margin-bottom:8px}.backup-top{display:flex;align-items:center;justify-content:space-between;gap:7px}.backup-count{font-weight:800;font-size:20px;text-align:right;margin-top:8px}.backup-date{font-size:12px;color:var(--muted);margin-top:9px;word-break:break-word}.copy-dots{display:flex;direction:ltr;gap:5px;margin-top:6px}.copy-dots i{height:5px;flex:1;border-radius:4px;background:var(--surface2);display:block}.copy-dots i.on{background:var(--accent2)}.quota-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}.quota-value{font-size:21px;font-weight:750;margin:10px 0 3px}.usage-numbers{direction:ltr;text-align:right;font-size:11px;color:var(--muted);font-variant-numeric:tabular-nums}.subtle{font-size:12px;line-height:1.65;color:var(--muted);margin-top:9px}.resources{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px}.resource-value{font-size:23px;font-weight:800;line-height:1.45;margin-top:9px}.provider-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:5px;margin:12px 0}.provider-grid div{background:var(--surface2);border-radius:10px;text-align:center;padding:9px 3px}.provider-grid b{display:block;font-size:20px;line-height:1.4}.provider-grid small{font-size:11px}.private-wrap{display:grid;grid-template-columns:minmax(0,.8fr) minmax(0,1.2fr);gap:12px}.private-form{display:flex;gap:8px;align-items:center;margin-top:12px;flex-wrap:wrap}.private-form input{color:var(--text);background:var(--bg);border:1px solid var(--line);border-radius:10px;padding:10px 12px;min-height:44px;flex:1;min-width:160px;direction:ltr}.private-form button{flex-shrink:0}.activity{display:grid;gap:8px}.activity-row{border-top:1px solid var(--line);padding:10px 0;display:flex;gap:10px;align-items:flex-start;justify-content:space-between}.activity-row:first-child{border-top:0;padding-top:0}.activity-row time{font-size:11px;white-space:nowrap;color:var(--muted)}.activity-changes{display:flex;gap:5px;flex-wrap:wrap}.queue-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:7px}.queue-stat{background:var(--surface2);padding:10px 5px;text-align:center;border-radius:10px}.queue-stat b{display:block;font-size:20px}.queue-stat small{font-size:11px}.bottom{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;border-top:1px solid var(--line);margin-top:28px;padding-top:15px;color:var(--muted);font-size:12px}.foot-links{display:flex;gap:12px;flex-wrap:wrap}.empty{color:var(--muted);font-size:13px;padding:10px 0}.stale .metric-value{color:var(--muted)}.hidden,[hidden]{display:none!important}#refreshState{font-size:12px;min-height:18px}#checkMessage{color:var(--muted);font-size:12px}#privateMessage{color:var(--muted);font-size:12px;margin-top:8px}#alerts{display:grid;gap:7px;margin-top:12px}.alert-row{display:flex;align-items:flex-start;gap:7px;background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:9px 12px;font-size:13px}.alert-row::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor;flex-shrink:0;margin-top:8px}.alert-row span{color:var(--text)}.sr{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0,0,0,0)}section{scroll-margin-top:20px}
@media(max-width:900px){.hero{grid-template-columns:1fr}.storage-wrap{grid-template-columns:1fr}.hero-side{grid-template-columns:repeat(4,minmax(0,1fr))}.quick{padding:10px 9px;min-height:60px}.quick b{font-size:13px}.quick small{font-size:10px}.resources{grid-template-columns:repeat(2,minmax(0,1fr))}.resources>article:last-child{grid-column:1/-1}}
@media(max-width:570px){.container{padding-inline:13px}.top-in{padding-block:12px;gap:7px}.brand{gap:8px}.mark{width:35px;height:35px;font-size:20px}.brand-title{font-size:16px}.brand-sub{font-size:10px}.top-actions{gap:6px}.top-actions button{min-height:39px;padding:7px 9px;font-size:12px}.nav{padding-bottom:9px}.nav a{font-size:12px;padding:5px 9px}main.container{padding-top:14px}.hero{padding:16px;border-radius:16px;gap:15px}.hero-side{grid-template-columns:1fr 1fr}.hero-tools{margin-top:12px}.hero-tools button{flex:1;min-width:120px}.hero p{font-size:12px}.metrics{grid-template-columns:1fr 1fr;gap:8px;margin-top:10px}.metric{padding:12px}.metric-value{font-size:21px}.metric small{font-size:11px}.section-head{margin-top:23px;align-items:flex-start}.section-head h2{font-size:17px}.section-head p{font-size:11px}.grid-2,.private-wrap{grid-template-columns:1fr;gap:8px}.card{padding:14px}.bkv{gap:8px}.backup{padding:11px}.backup h3{font-size:14px}.backup-top{flex-wrap:wrap}.backup-count{font-size:19px}.backup-date{font-size:11px}.resources{gap:8px}.resources .card{padding:12px}.resource-value{font-size:18px}.quota-grid{grid-template-columns:1fr;gap:8px}.quota-grid .card{display:grid;grid-template-columns:1fr auto;column-gap:9px;align-items:center}.quota-grid .quota-value{margin:0;font-size:18px}.quota-grid .bar,.quota-grid .usage-numbers{grid-column:1/-1}.private-form input{min-width:0;width:100%}.activity-row{flex-direction:column;gap:5px}.bottom{font-size:11px}.badge{font-size:10px;white-space:normal}}
@media(prefers-reduced-motion:reduce){html{scroll-behavior:auto}}
</style></head>
<body>
<header class="top"><div class="container"><div class="top-in"><div class="brand"><div class="mark" aria-hidden="true">H</div><div><div class="brand-title">مرکز کنترل</div><div class="brand-sub" dir="ltr">HERMES · OMNIROUTE</div></div></div><div class="top-actions"><button id="theme" type="button" aria-label="تغییر پوسته">پوسته</button><button id="refresh" type="button">↻ تازه‌سازی</button></div></div><nav class="nav" aria-label="بخش‌های داشبورد"><a href="#overview">نمای کلی</a><a href="#services">سرویس‌ها</a><a href="#backups">پشتیبان‌گیری</a><a href="#resources">منابع و سهمیه</a><a href="#activity">رخدادها</a></nav></div></header>
<main class="container" id="main">
<section id="overview"><div class="hero"><div><div class="eyebrow">وضعیت زیرساخت</div><h1 id="headline">در حال دریافت وضعیت…</h1><p id="heroDetail">ثبت رانر، دسترسی HTTP و سلامت داخلی به‌صورت جداگانه بررسی می‌شوند.</p><div class="hero-tools"><button class="primary" id="check" type="button">تست دسترسی سرویس‌ها</button><button id="auto" type="button" aria-pressed="false">خودکار: خاموش</button></div><p id="checkMessage" role="status">تست دستی فقط مسیر HTTP را بررسی می‌کند؛ بدون ارسال درخواست مدل.</p></div><div class="hero-side">
<a class="quick" href="/" target="_blank" rel="noopener noreferrer"><div><b>Hermes</b><small>ورود به عامل</small></div><span class="external" aria-hidden="true">↗</span></a>
<a class="quick" href="https://hermes-omni-1519167896.designhamid53.workers.dev/login" target="_blank" rel="noopener noreferrer"><div><b>OmniRoute</b><small>مدیریت مدل‌ها</small></div><span class="external" aria-hidden="true">↗</span></a>
<a class="quick" href="https://github.com/hamidtexas111-star/hermes-bridge/actions" target="_blank" rel="noopener noreferrer"><div><b>GitHub Actions</b><small>اجراها و لاگ‌ها</small></div><span class="external" aria-hidden="true">↗</span></a>
<a class="quick" href="https://dash.cloudflare.com/" target="_blank" rel="noopener noreferrer"><div><b>Cloudflare</b><small>Worker و R2</small></div><span class="external" aria-hidden="true">↗</span></a>
</div></div><div id="fetchNotice" class="notice" role="status"><span id="refreshState">در حال دریافت اطلاعات…</span></div><div class="metrics">
<article class="metric"><div class="metric-label">رانر ثبت‌شده</div><div class="metric-value" id="runnerValue">—</div><small id="runnerInfo">زمان آخرین heartbeat</small></article>
<article class="metric"><div class="metric-label">مدت اجرای رانر</div><div class="metric-value" id="uptime">—</div><small id="releaseInfo">نسخه ران‌تایم</small></article>
<article class="metric"><div class="metric-label">حجم گزارش‌شده R2</div><div class="metric-value numeric" id="r2Value">—</div><small id="r2Info">از سقف داخلی برنامه</small></article>
<article class="metric"><div class="metric-label">آخرین نسخه Hermes</div><div class="metric-value" id="latestProfile">—</div><small id="latestProfileInfo">زمان ایجاد نسخه</small></article>
</div><div id="alerts" role="status" aria-label="موارد نیازمند توجه"></div></section>
<section id="services"><div class="section-head"><div><h2>سلامت سرویس‌ها</h2><p id="sampleInfo">منتظر گزارش داخلی رانر</p></div><small id="checkTime">تست HTTP: انجام نشده</small></div><div class="grid-2"><article class="card"><div class="card-title"><div class="service-name">Hermes Agent<small>Gateway و اپ</small></div><span class="badge neutral" id="hermesBadge">نامشخص</span></div><dl class="details"><div class="detail"><dt>فرایند داخلی</dt><dd id="hermesLocal">—</dd></div><div class="detail"><dt>مسیر ارتباطی گزارش‌شده</dt><dd id="hermesPath">—</dd></div><div class="detail"><dt>آخرین بررسی پشتیبان پروفایل</dt><dd id="profileState">—</dd></div></dl><div class="divider"></div><div class="check-line"><div><h3>پاسخ HTTP</h3><small id="hermesProbeNote">هنوز آزمایش نشده</small></div><span id="hermesProbe" class="badge neutral">نامشخص</span></div></article>
<article class="card"><div class="card-title"><div class="service-name">OmniRoute<small>Router و پنل</small></div><span class="badge neutral" id="omniBadge">نامشخص</span></div><dl class="details"><div class="detail"><dt>فرایند داخلی</dt><dd id="omniLocal">—</dd></div><div class="detail"><dt>مسیر ارتباطی گزارش‌شده</dt><dd id="omniPath">—</dd></div><div class="detail"><dt>نشانی پنل ثبت‌شده</dt><dd id="omniPublished">—</dd></div></dl><div class="divider"></div><div class="check-line"><div><h3>پاسخ HTTP</h3><small id="omniProbeNote">هنوز آزمایش نشده</small></div><span id="omniProbe" class="badge neutral">نامشخص</span></div></article></div></section>
<section id="backups"><div class="section-head"><div><h2>پشتیبان‌گیری مستقل R2</h2><p>زمان ایجاد، نه الزاماً زمان آخرین تأیید؛ حجم و نسخه‌های گزارش‌شده</p></div><a href="/r2-health" target="_blank" rel="noopener noreferrer">JSON ↗</a></div><div class="storage-wrap"><article class="card"><div class="card-title"><h3>ظرفیت ذخیره‌سازی</h3><span class="badge neutral" id="r2Badge">نامشخص</span></div><div class="storage-total numeric" id="storeTotal">—</div><small id="storeLimit">سقف داخلی برنامه</small><div class="bar wide" role="meter" aria-label="مصرف سقف داخلی R2" aria-valuemin="0" aria-valuemax="100"><span id="storageBar"></span></div><dl class="details"><div class="detail"><dt>بلوک‌های نسخه ۲</dt><dd id="v2Size" class="numeric">—</dd></div><div class="detail"><dt>پشتیبان‌های قدیمی</dt><dd id="legacySize" class="numeric">—</dd></div><div class="detail"><dt>ظرفیت باقی‌مانده داخلی</dt><dd id="storeFree" class="numeric">—</dd></div></dl><p class="subtle">خلاصه ثبت‌شده D1؛ اندازه‌گیری فیزیکی کل مخزن و صورتحساب حساب نیست.</p></article><div id="backupCards" class="bkv" aria-label="نسخه‌های پشتیبان"></div></div></section>
<section id="resources"><div class="section-head"><div><h2>منابع و مدل‌ها</h2><p>از گزارش رانر و شمارش غیرفعال OmniRoute</p></div></div><div class="resources"><article class="card"><div class="card-title"><h3>RAM</h3><span id="ramBadge" class="badge neutral">نامشخص</span></div><div id="ramValue" class="resource-value numeric">—</div><small id="ramInfo">حافظه در دسترس</small><div class="bar" role="meter" aria-label="حافظه مصرف‌شده تقریبی" aria-valuemin="0" aria-valuemax="100"><span id="ramBar"></span></div></article><article class="card"><div class="card-title"><h3>فضای دیسک</h3><span id="diskBadge" class="badge neutral">نامشخص</span></div><div id="diskValue" class="resource-value numeric">—</div><small id="diskInfo">فضای در دسترس</small><div class="bar" role="meter" aria-label="فضای دیسک غیرقابل استفاده" aria-valuemin="0" aria-valuemax="100"><span id="diskBar"></span></div></article><article class="card"><div class="card-title"><h3>ارائه‌دهنده‌های مدل</h3><span id="modelBadge" class="badge neutral">نامشخص</span></div><div id="modelCounts" class="provider-grid"><div><b id="healthyCount">—</b><small>سالم</small></div><div><b id="degradedCount">—</b><small>اختلال</small></div><div><b id="downCount">—</b><small>قطع</small></div></div><small id="modelInfo">شمارش هنوز دریافت نشده؛ آزمایش استنتاج انجام نمی‌شود.</small></article></div>
<div class="section-head"><div><h2>سهمیه عملیات R2</h2><p id="quotaPeriod">رزروهای ماه جاری برنامه؛ مستقل از مصرف کل حساب</p></div><span class="badge neutral" id="quotaBadge">نامشخص</span></div><div id="quotaCards" class="quota-grid"></div></section>
<section id="activity"><div class="section-head"><div><h2>صف کارها و رخدادها</h2><p>جزئیات خصوصی؛ بدون نمایش متن کارها یا کلیدها</p></div><button id="lock" hidden type="button">قفل جزئیات</button></div><article class="card" id="privateLocked"><h3>نمایش گزارش محافظت‌شده</h3><p class="subtle">برای مشاهده شمارش صف و ۴۰ تغییر آخر وضعیت، از کلید موجود BRIDGE_KEY استفاده کنید. کلید فقط در حافظه همین صفحه نگه داشته می‌شود و در مرورگر ذخیره نمی‌شود.</p><form class="private-form" id="unlockForm" autocomplete="off"><label class="sr" for="accessKey">کلید Bridge</label><input type="password" id="accessKey" placeholder="BRIDGE_KEY" maxlength="256" autocapitalize="none" spellcheck="false" autocomplete="off"><button type="submit" id="unlock">نمایش جزئیات</button></form><p id="privateMessage" role="status"></p></article><div id="privateDetails" class="private-wrap" hidden><article class="card"><div class="card-title"><h3>صف کارها</h3><span id="queueTotal" class="badge neutral"></span></div><div id="queueStats" class="queue-grid"></div><p class="subtle">وظایف نامطمئن یا مسدودشده نیازمند بررسی‌اند؛ از این پنل دوباره اجرا نمی‌شوند.</p></article><article class="card"><div class="card-title"><h3>تاریخچه تغییر وضعیت</h3><button id="moreHistory" type="button">نمایش همه</button></div><div id="history" class="activity"></div></article></div></section>
<footer class="bottom"><div id="footerVersion">Hermes Control</div><div class="foot-links"><a href="/system-health" target="_blank" rel="noopener noreferrer">داده خام JSON ↗</a><button id="export" type="button">دریافت گزارش</button></div></footer>
</main>
<script nonce="${nonce}">
'use strict';
const by=id=>document.getElementById(id);
const words={ok:'سالم',down:'قطع',low:'کمبود',failed:'خطا',skipped:'موکول‌شده',degraded:'اختلال',unknown:'نامشخص',reachable:'پاسخ می‌دهد',auth_required:'ورود لازم است',unavailable:'بدون پاسخ',unexpected:'پاسخ غیرمنتظره',unpublished:'منتشر نشده',unsupported:'مسیر پشتیبانی نمی‌شود'};
const titles={hermes_local:'Hermes داخلی',hermes_path:'مسیر Hermes',omni_local:'OmniRoute داخلی',omni_path:'مسیر OmniRoute',providers:'ارائه‌دهنده‌ها',disk:'دیسک',memory:'RAM',profile_backup:'بکاپ Hermes',queue_backup:'بکاپ صف'};
const kindNames={runtime:'کل داده و محیط Hermes',hermes:'آرشیو قدیمی Hermes',omni:'تنظیمات OmniRoute',projects:'فایل‌های پروژه',tasks:'صف وظایف'};
const retention={runtime:3,hermes:4,omni:3,projects:3,tasks:3};
const quotaNames={write:'بودجه نوشتن',read:'بودجه خواندن',restore:'بودجه بازیابی'};
const fmt=new Intl.NumberFormat('fa-IR',{maximumFractionDigits:1}),time=new Intl.DateTimeFormat('fa-IR',{timeZone:'Asia/Tehran',hour:'2-digit',minute:'2-digit',second:'2-digit'}),date=new Intl.DateTimeFormat('fa-IR',{timeZone:'Asia/Tehran',month:'short',day:'numeric',hour:'2-digit',minute:'2-digit'});
const num=x=>Number.isFinite(x)?fmt.format(x):'—';
const bytes=x=>!Number.isFinite(x)||x<0?'—':x>=1073741824?(x/1073741824).toFixed(2)+' GiB':x>=1048576?(x/1048576).toFixed(1)+' MiB':x>=1024?(x/1024).toFixed(1)+' KiB':x+' B';
const ago=s=>s===null||s===undefined||!Number.isFinite(s)?'نامشخص':s<60?num(Math.max(0,Math.floor(s)))+' ثانیه':s<3600?num(Math.floor(s/60))+' دقیقه':s<86400?num(Math.floor(s/3600))+' ساعت '+num(Math.floor(s%3600/60))+' دقیقه':num(Math.floor(s/86400))+' روز';
const when=t=>Number.isFinite(t)&&t>0?date.format(new Date(t*1000)):'نامشخص';
const tone=s=>['ok','reachable','auth_required'].includes(s)?'good':['down','failed','unavailable'].includes(s)?'bad':['low','skipped','degraded','unexpected','unpublished','unsupported'].includes(s)?'warn':'neutral';
const word=s=>words[s]||words.unknown;
function set(id,v){by(id).textContent=v}
function badge(id,state,label){const e=by(id);e.className='badge '+tone(state);e.textContent=label||word(state)}
function status(id,state,extra=''){const el=by(id);el.textContent=word(state)+(extra?' · '+extra:'');el.className=tone(state)}
function el(tag,cl,txt){const e=document.createElement(tag);if(cl)e.className=cl;if(txt!==undefined)e.textContent=txt;return e}
function bar(id,val,kind){const e=by(id),valid=Number.isFinite(val),bounded=valid?Math.max(0,Math.min(100,val)):0;e.style.width=bounded+'%';e.className=kind||'';const meter=e.parentElement;if(valid)meter.setAttribute('aria-valuenow',String(Math.round(bounded)));else meter.removeAttribute('aria-valuenow')}
function serviceTone(local,path){return local==='down'||path==='down'?'down':local==='ok'&&path==='ok'?'ok':local==='degraded'||path==='degraded'?'degraded':'unknown'}
let current=null,key='',loading=false,checking=false,autoTimer=null,fullHistory=false,cooldownTimer=null,cooldownEnd=0,gotAt=0,accessEpoch=0;
function checkCooldown(nextAllowed,serverTime){clearTimeout(cooldownTimer);if(Number.isFinite(nextAllowed)&&Number.isFinite(serverTime))cooldownEnd=Math.max(cooldownEnd,Date.now()+Math.max(0,nextAllowed-serverTime)*1000);const seconds=Math.max(0,Math.ceil((cooldownEnd-Date.now())/1000));by('check').disabled=checking||seconds>0;by('check').textContent=seconds>0?'تست جدید تا '+num(seconds)+' ثانیه':'تست دسترسی سرویس‌ها';if(seconds>0)cooldownTimer=setTimeout(()=>checkCooldown(),1000)}
function addAlert(items,level,text){items.push({level,text})}
function render(x){
  current=x;const t=Number.isFinite(x.server_time)?x.server_time:Math.floor(Date.now()/1000),r=x.hermes||{},d=x.diagnostics||{},s=d.fresh?d.status||{}:{},m=d.fresh?d.telemetry||{}:{},storage=x.storage||{},p=storage.primary||{},q=x.quota||{},c=x.live_check;
  const issues=[];const reach=v=>v&&['reachable','auth_required'].includes(v.state);
  let title='رانر ثبت شده؛ دسترسی تأیید نشده',description='ثبت رانر فعال است. برای سنجش دسترسی واقعی، تست دستی مسیر HTTP را اجرا کنید.';
  if(!r.fresh){title='رانر در دسترس ثبت نشده';description='آخرین ثبت تازه نیست؛ به‌روزرسانی رانر یا قطع ارتباط را در GitHub Actions بررسی کنید.';addAlert(issues,'bad','رانر تازه‌ای ثبت نشده است.')}
  else if(c?.fresh&&(c.hermes?.state==='unavailable'||c.omni?.state==='unavailable')||d.fresh&&(s.hermes_local==='down'||s.omni_local==='down'||s.hermes_path==='down'||s.omni_path==='down')){title='اختلال در یکی از سرویس‌ها';description='جزئیات اتصال و وضعیت فرایندهای داخلی را در بخش سلامت سرویس‌ها بررسی کنید.'}
  else if(c?.fresh&&reach(c.hermes)&&reach(c.omni)){title='هر دو درگاه پاسخ می‌دهند';description='پاسخ HTTP ثبت شده است؛ سلامت استنتاج مدل و پردازش داخلی جداگانه گزارش می‌شوند.'}
  else if(d.fresh&&s.hermes_local==='ok'&&s.omni_local==='ok'&&s.hermes_path==='ok'&&s.omni_path==='ok'){title='گزارش داخلی سرویس‌ها سالم است';description='آخرین گزارش رانر، هر دو فرایند و مسیر را سالم نشان می‌دهد. تست دستی برای بررسی لحظه‌ای در دسترس است.'}
  set('headline',title);set('heroDetail',description);
  set('runnerValue',r.fresh?'فعال':r.age!==undefined?'ثبت قدیمی':'قطع');by('runnerValue').className='metric-value '+(r.fresh?'good':'bad');set('runnerInfo',Number.isFinite(r.age)?'آخرین heartbeat: '+ago(r.age)+' قبل':'هیچ ثبت فعالی موجود نیست');
  set('uptime',r.fresh?ago(r.uptime):'—');set('releaseInfo',m.release?'Commit: '+m.release:'مدت ثبت رانر فعلی');
  set('r2Value',bytes(storage.total_bytes));const usage=storage.budget_bytes>0&&Number.isFinite(storage.total_bytes)?storage.total_bytes/storage.budget_bytes*100:null;
  set('r2Info',usage===null?'سقف داخلی نامشخص':num(usage)+'٪ از سقف داخلی');
  const hp=(p.runtime?.copies?p.runtime:p.hermes);set('latestProfile',hp?.latest?ago(Math.max(0,t-hp.latest))+' قبل':'—');set('latestProfileInfo',hp?.latest?when(hp.latest)+' · ایجاد نسخه':'هنوز نسخه‌ای گزارش نشده');
  if(r.fresh&&!d.fresh)addAlert(issues,'warn','گزارش داخلی رانر تازه نیست؛ آمار RAM، دیسک و مدل‌ها را پس از دریافت گزارش جدید ببینید.');
  if(c?.fresh){for(const [name,v] of [['Hermes',c.hermes],['OmniRoute',c.omni]])if(v&&['unavailable','unexpected','unpublished','unsupported'].includes(v.state))addAlert(issues,'bad',name+': '+word(v.state)+' در آخرین تست دسترسی.')}
  if(d.fresh){for(const k of ['hermes_local','omni_local','hermes_path','omni_path','providers','disk','memory','profile_backup','queue_backup'])if(['down','failed','low','degraded','skipped'].includes(s[k]))addAlert(issues,tone(s[k]),titles[k]+': '+word(s[k]));}
  if(!hp||hp.unknown||hp.unavailable)addAlert(issues,'warn','بکاپ Hermes هنوز در خلاصه R2 تأیید نشده است.');
  if(r.fresh&&!x.omni_configured)addAlert(issues,'warn','پنل OmniRoute هنوز نشانی ثبت‌شده ندارد.');
  if(q.pause_optional)addAlert(issues,'warn','بودجه عملیات اختیاری به آستانه توقف رسیده است.');
  const alerts=by('alerts');alerts.replaceChildren();for(const issue of issues.slice(0,8)){const a=el('div','alert-row '+issue.level);a.append(el('span','',issue.text));alerts.append(a)}
  set('sampleInfo',d.fresh?'گزارش داخلی: '+ago(d.age)+' قبل':Number.isFinite(d.age)?'گزارش داخلی قدیمی: '+ago(d.age)+' قبل':'گزارش داخلی تازه در دسترس نیست');
  for(const [id,local,path,probe] of [['hermesBadge',s.hermes_local,s.hermes_path,c?.hermes],['omniBadge',s.omni_local,s.omni_path,c?.omni]]){const state=serviceTone(local,path);if(state==='unknown'&&c?.fresh&&probe)badge(id,probe.state,'HTTP: '+word(probe.state));else badge(id,state);}
  status('hermesLocal',s.hermes_local);status('hermesPath',s.hermes_path);status('omniLocal',s.omni_local);status('omniPath',s.omni_path);status('profileState',s.profile_backup,m.profile_attempt_at?when(m.profile_attempt_at):'');set('omniPublished',x.omni_configured&&r.fresh?'ثبت شده':'ثبت‌نشده / قدیمی');
  set('checkTime',c?'تست HTTP: '+when(c.at)+(c.fresh?'':' · قدیمی'):'تست HTTP: انجام نشده');
  for(const [prefix,v] of [['hermes',c?.hermes],['omni',c?.omni]]){badge(prefix+'Probe',c?.fresh?v?.state:'unknown',c&&!c.fresh?'قدیمی':undefined);set(prefix+'ProbeNote',v?(Number.isFinite(v.code)?'HTTP '+v.code+' · ':'')+(Number.isFinite(v.ms)?num(v.ms)+' ms (تا دریافت هدر)':'')+(c.fresh?'':' · گزارش قدیمی'):'هنوز آزمایش نشده')}
  checkCooldown(c?.next_allowed,t);
  set('storeTotal',bytes(storage.total_bytes));set('storeLimit',storage.budget_bytes?bytes(storage.budget_bytes)+' سقف داخلی · '+num(usage)+'٪':'سقف داخلی نامشخص');
  badge('r2Badge',storage.enabled?'ok':'unknown',storage.enabled?'Binding فعال':'R2 تأیید نشده');bar('storageBar',usage,usage>=80?'warn':'good');
  set('v2Size',bytes(storage.v2_referenced_bytes));set('legacySize',bytes(storage.legacy_bytes));set('storeFree',bytes(storage.free_bytes));
  const cards=by('backupCards');cards.replaceChildren();
  for(const kind of ['runtime','hermes','omni','projects','tasks']){
    const z=p[kind],known=z&&!z.unknown&&!z.unavailable&&Number.isFinite(z.copies),card=el('article','backup'),top=el('div','backup-top'),b=el('span','badge '+(known&&z.copies>0?'good':'neutral'),known?(z.pending?'در حال ثبت':z.copies>0?'نسخه ثبت شده':'بدون نسخه'):'نامشخص');
    top.append(el('h3','',kindNames[kind]),b);card.append(top,el('div','backup-count',known?num(z.copies)+' / '+num(retention[kind])+' نسخه':'—'),el('small','',known?bytes(z.referenced_bytes)+' حجم مرجع':'اولین گزارش در دسترس نیست'));
    const bars=el('div','copy-dots');bars.setAttribute('aria-hidden','true');for(let j=0;j<retention[kind];j++)bars.append(el('i',known&&j<z.copies?'on':''));card.append(bars,el('div','backup-date',known&&z.latest?'آخرین ایجاد: '+when(z.latest)+' · '+ago(Math.max(0,t-z.latest))+' قبل':'زمان ایجاد: نامشخص'));if(kind==='tasks'||kind==='runtime'||kind==='hermes'){const state=kind==='tasks'?s.queue_backup:s.profile_backup,attempt=kind==='tasks'?m.queue_attempt_at:m.profile_attempt_at;card.append(el('div','backup-date '+tone(state),'آخرین بررسی: '+word(state)+(attempt?' · '+when(attempt):'')))}cards.append(card)
  }
  for(const [name,metric,st] of [['ram',m.memory,s.memory],['disk',m.disk,s.disk]]){const valid=metric&&Number.isFinite(metric.total)&&metric.total>0&&Number.isFinite(metric.available);const pct=valid?(metric.total-metric.available)/metric.total*100:null;set(name+'Value',valid?bytes(metric.available):'—');set(name+'Info',valid?'در دسترس از '+bytes(metric.total):'آمار عددی هنوز دریافت نشده');badge(name+'Badge',st);bar(name+'Bar',pct,pct>=90?'bad':pct>=75?'warn':'good')}
  const count=m.providers||(c?.fresh?c.omni?.providers:null);if(count){set('healthyCount',num(count.healthy));set('degradedCount',num(count.degraded));set('downCount',num(count.down));badge('modelBadge',count.total===0?'unknown':count.down===count.total?'down':count.healthy===count.total?'ok':'degraded');set('modelInfo',num(count.total)+' ارائه‌دهنده · '+(m.providers?'گزارش داخلی':'آخرین بررسی HTTP')+'؛ بدون آزمون استنتاج')}else{for(const id of ['healthyCount','degradedCount','downCount'])set(id,'—');badge('modelBadge',s.providers);set('modelInfo','شمارش در دسترس نیست؛ سلامت مدل از طریق استنتاج بررسی نشده.')}
  set('quotaPeriod',(q.month?'ماه '+q.month+' · ':'')+'رزروهای برنامه، نه مصرف کل حساب');badge('quotaBadge',q.pause_optional?'low':q.usage?'ok':'unknown',q.pause_optional?'عملیات اختیاری متوقف':q.usage?'زیر آستانه داخلی':'نامشخص');
  const quotas=by('quotaCards');quotas.replaceChildren();for(const k of ['write','read','restore']){const z=q.usage?.[k],pct=z&&z.limit>0?z.used/z.limit*100:null;const card=el('article','card'),v=el('div','quota-value',pct===null?'—':num(pct)+'٪'),b=el('div','bar'),span=el('span',pct>=80?'warn':'good');span.style.width=(pct===null?0:Math.min(100,pct))+'%';b.append(span);card.append(el('h3','',quotaNames[k]),v,b,el('div','usage-numbers',z?z.used.toLocaleString('en-US')+' / '+z.limit.toLocaleString('en-US'):'—'));quotas.append(card)}
  renderPrivate(x);set('footerVersion','Hermes Control · Dashboard '+(x.dashboard_revision||2)+' · Worker '+(x.routing_revision||'—'));
}
function renderPrivate(x){
  const allowed=!!key&&x.private_view===true;
  by('privateLocked').hidden=allowed;by('privateDetails').hidden=!allowed;by('lock').hidden=!allowed;
  if(!allowed){by('queueStats').replaceChildren();by('history').replaceChildren();return}
  const states={queued:'در صف',active:'در حال اجرا',sending:'در حال ارسال',done:'تکمیل‌شده',verify:'نیازمند بررسی',blocked:'مسدود'};
  const queue=by('queueStats');queue.replaceChildren();let total=0;for(const [k,label] of Object.entries(states)){const v=x.queue?.[k]||0;total+=v;const a=el('div','queue-stat');a.append(el('b',v&&['verify','blocked'].includes(k)?'warn':'',num(v)),el('small','',label));queue.append(a)}set('queueTotal',num(total)+' مورد');
  const history=by('history');history.replaceChildren();const rows=Array.isArray(x.diagnostics?.history)?x.diagnostics.history.slice().reverse():[];by('moreHistory').hidden=rows.length<=8;set('moreHistory',fullHistory?'نمایش کمتر':'نمایش همه');
  if(!rows.length){history.append(el('p','empty','هنوز رخدادی ثبت نشده است.'));return}
  for(const item of rows.slice(0,fullHistory?40:8)){const row=el('div','activity-row'),ch=el('div','activity-changes');for(const [k,v] of Object.entries(item.changes||{}))if(titles[k])ch.append(el('span','badge '+tone(v),titles[k]+': '+word(v)));row.append(ch,el('time','',when(item.at)));history.append(row)}
}
async function load(candidate){
  if(loading)return false;const epoch=accessEpoch;loading=true;by('refresh').disabled=true;by('unlock').disabled=true;set('refreshState','در حال دریافت اطلاعات…');
  try{const k=candidate===undefined?key:candidate,headers=k?{Authorization:'Bearer '+k}:{},res=await fetch('/system-health',{cache:'no-store',headers,redirect:'error',signal:AbortSignal.timeout(12000)});if(!res.ok)throw Error('status');
    const x=await res.json();if(epoch!==accessEpoch){delete x.queue;if(x.diagnostics)delete x.diagnostics.history;x.private_view=false;return false}
    if(candidate!==undefined&&x.private_view!==true){set('privateMessage','کلید معتبر نیست.');set('refreshState',gotAt?'آخرین دریافت: '+time.format(new Date(gotAt))+' (تهران)':'اطلاعات عمومی را تازه کنید.');return false}
    if(candidate!==undefined){key=candidate;set('privateMessage','')}
    // A rejected stored key must not be retained.
    if(key&&x.private_view!==true){key='';set('privateMessage','دسترسی خصوصی تأیید نشد.')}
    gotAt=Date.now();render(x);by('main').classList.remove('stale');by('fetchNotice').className='notice';set('refreshState','آخرین دریافت: '+time.format(new Date(gotAt))+' (تهران) · '+(x.diagnostics?.fresh?'گزارش رانر تازه':'گزارش داخلی ناموجود / قدیمی'));return true;
  }catch{by('main').classList.add('stale');by('fetchNotice').className='notice error';set('refreshState','دریافت گزارش ناموفق؛ '+(gotAt?'اعداد مربوط به '+time.format(new Date(gotAt))+' هستند.':'اطلاعاتی در دسترس نیست.'));if(candidate!==undefined)set('privateMessage','دریافت اطلاعات ناموفق بود.');return false}
  finally{loading=false;by('refresh').disabled=false;by('unlock').disabled=false}
}
async function liveCheck(){if(checking)return;checking=true;by('check').disabled=true;set('checkMessage','در حال بررسی دو مسیر HTTP…');try{const r=await fetch('/monitor/check',{method:'POST',cache:'no-store',redirect:'error',signal:AbortSignal.timeout(15000)}),x=await r.json();if(!r.ok)throw Error(String(r.status));if(x.retry_after)cooldownEnd=Math.max(cooldownEnd,Date.now()+x.retry_after*1000);else if(x.check)cooldownEnd=Math.max(cooldownEnd,Date.now()+Math.max(0,x.check.next_allowed-x.check.at-(x.check.age||0))*1000);
    await load();set('checkMessage',x.cached?'نتیجه ذخیره‌شده یا تست در حال اجرا؛ تست تازه حداکثر هر ۶۰ ثانیه.':'تست پایان یافت؛ پاسخ HTTP به معنی موفقیت مدل نیست.');}
  catch{set('checkMessage','تست انجام نشد؛ رانر ثبت‌شده یا ارتباط Worker را بررسی کنید.')}finally{checking=false;checkCooldown()}}
by('refresh').addEventListener('click',()=>load());by('check').addEventListener('click',liveCheck);
by('auto').addEventListener('click',()=>{if(autoTimer){clearInterval(autoTimer);autoTimer=null;by('auto').setAttribute('aria-pressed','false');set('auto','خودکار: خاموش')}else{autoTimer=setInterval(()=>{if(document.visibilityState==='visible')load()},60000);by('auto').setAttribute('aria-pressed','true');set('auto','خودکار: هر ۶۰ ثانیه');load()}});
by('unlockForm').addEventListener('submit',e=>{e.preventDefault();const candidate=by('accessKey').value.trim();by('accessKey').value='';if(candidate.length<32){set('privateMessage','کلید BRIDGE_KEY نامعتبر است.');return}load(candidate)});
by('lock').addEventListener('click',()=>{accessEpoch++;key='';if(current){delete current.queue;if(current.diagnostics)delete current.diagnostics.history;current.private_view=false;renderPrivate(current)}set('privateMessage','جزئیات قفل شد.');load()});
by('moreHistory').addEventListener('click',()=>{fullHistory=!fullHistory;if(current)renderPrivate(current)});
const theme=matchMedia('(prefers-color-scheme: light)').matches?'light':'dark';document.documentElement.dataset.theme=theme;by('theme').addEventListener('click',()=>{document.documentElement.dataset.theme=document.documentElement.dataset.theme==='light'?'dark':'light'});
by('export').addEventListener('click',()=>{if(!current){set('refreshState','هنوز گزارشی برای دریافت موجود نیست.');return}const data={...current,diagnostics:{...current.diagnostics},downloaded_at:new Date().toISOString(),last_received_at:new Date(gotAt).toISOString()};if(!key){delete data.queue;delete data.diagnostics.history;data.private_view=false}const url=URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:'application/json'})),a=document.createElement('a');a.href=url;a.download='hermes-status.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)});
load();
</script></body></html>
`,{headers:{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer','Permissions-Policy':'camera=(), microphone=(), geolocation=()',
    'Content-Security-Policy':"default-src 'none'; style-src 'nonce-"+nonce+"'; style-src-attr 'unsafe-inline'; script-src 'nonce-"+nonce+"'; connect-src 'self'; frame-ancestors 'none'; form-action 'none'; base-uri 'none'; object-src 'none'"}});
}
// ---------- front door: stable public address -> current node ----------
async function throttled(env,ip){
  if(!ip)return false;
  const row=await env.DB.prepare('SELECT minute,n FROM auth_fails WHERE ip=?').bind(ip).first();
  return !!row&&row.minute===Math.floor(Date.now()/60000)&&row.n>=20;
}
async function noteFailure(env,ip){
  const m=Math.floor(Date.now()/60000);
  await env.DB.prepare(`INSERT INTO auth_fails(ip,minute,n) VALUES(?,?,1)
    ON CONFLICT(ip) DO UPDATE SET n=CASE WHEN minute=? THEN n+1 ELSE 1 END, minute=?`)
    .bind(ip,m,m,m).run();
}
async function frontDoor(req,env){
  const node=await activeNode(env);
  if(!node)return reply({error:'node offline'},503);
  const ip=req.headers.get('cf-connecting-ip')||'';
  if(await throttled(env,ip))return reply({error:'too many attempts'},429);
  const target=new URL(req.url);
  const base=new URL(node.url);
  target.protocol='https:';
  target.host=base.host;
  target.pathname=base.pathname.replace(/\/$/,'')+target.pathname;
  target.port=base.port;
  const headers=new Headers(req.headers);
  headers.delete('host');
  // Cloudflare's edge headers describe *our* hop, not the visitor's. Forwarding them
  // makes the origin treat the request as coming from an untrusted proxy and the
  // sign-in gate redirects to itself, so they are dropped.
  for(const h of ['cf-connecting-ip','cf-ray','cf-ipcountry','cf-visitor','cf-worker',
    'cdn-loop','true-client-ip','x-real-ip','forwarded','x-forwarded-for','x-forwarded-server']){
    headers.delete(h);
  }
  headers.set('X-Forwarded-Host',new URL(req.url).host);
  headers.set('X-Forwarded-Proto','https');
  headers.set('X-Forwarded-For','127.0.0.1');
  const init={method:req.method,headers,redirect:'manual'};
  if(req.method!=='GET'&&req.method!=='HEAD')init.body=req.body;
  let upstream;
  try{
    upstream=await fetch(target.toString(),init);
  }catch{
    return reply({error:'node unreachable'},503);
  }
  // A single failed transport request does not prove the registered owner died.
  // Preserve its registration and both services' routes until lease expiry or
  // an authenticated owner update. Never automatically replay a request.
  if(upstream.status>=520&&upstream.status<=530){
    return reply({error:'node offline'},503);
  }
  // 502/504 usually means the container is being restarted by its own supervisor, so
  // keep the registration and hand the visitor a retryable answer instead of an edge page.
  if(upstream.status===502||upstream.status===504)return reply({error:'node restarting'},503);
  if(upstream.status===401||upstream.status===403){
    try{await noteFailure(env,ip)}catch{}
  }
  if(upstream.status===101)return upstream;
  const stable=new URL(req.url),out=new Headers(upstream.headers);
  const location=out.get('location');
  if(location){try{const to=new URL(location,target);if(to.origin===base.origin&&/^https?:\/\//i.test(location)){
    to.protocol=stable.protocol;to.host=stable.host;out.set('location',to.toString());
  }}catch{}}
  if(typeof out.getSetCookie==='function'||typeof out.getAll==='function'){
    const cookies=typeof out.getSetCookie==='function'?out.getSetCookie():out.getAll('Set-Cookie');
    if(cookies.length){
      out.delete('set-cookie');
      for(const cookie of cookies){
        const corrected=cookie.replace(/;\s*Domain=([^;]+)/ig,(whole,domain)=>domain.trim().replace(/^\./,'').toLowerCase()===base.hostname.toLowerCase()?'':whole);
        out.append('Set-Cookie',corrected);
      }
    }
  }
  return new Response(upstream.body,{status:upstream.status,statusText:upstream.statusText,headers:out});
}

// ---------- watchdog ----------
async function control(env,key){
  const row=await env.DB.prepare('SELECT v FROM control WHERE k=?').bind(key).first();
  return row?.v;
}
async function setControl(env,key,value){
  await env.DB.prepare('INSERT INTO control(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').bind(key,String(value)).run();
}
async function gh(env,path,init={}){
  const res=await fetch('https://api.github.com'+path,{
    ...init,
    headers:{
      authorization:'Bearer '+env.GH_DISPATCH_TOKEN,
      accept:'application/vnd.github+json',
      'user-agent':'hermes-bridge',
      'x-github-api-version':'2022-11-28',
      ...(init.headers||{})
    },
    redirect:'error',
    signal:AbortSignal.timeout(15000)
  });
  return res;
}
async function busyRuns(env){
  for(const status of ['in_progress','queued']){
    const res=await gh(env,`/repos/${env.GH_REPO}/actions/workflows/${env.GH_WORKFLOW||'node.yml'}/runs?status=${status}&per_page=1`);
    if(!res.ok)continue;
    const body=await res.json();
    if(body.total_count>0)return true;
  }
  return false;
}
async function dispatchNode(env){
  if(!env.GH_DISPATCH_TOKEN||!env.GH_REPO)return 'unconfigured';
  if(await busyRuns(env))return 'busy';
  const res=await gh(env,`/repos/${env.GH_REPO}/actions/workflows/${env.GH_WORKFLOW||'node.yml'}/dispatches`,{
    method:'POST',headers:{'content-type':'application/json'},
    body:JSON.stringify({ref:env.GH_REF||'main'})
  });
  return res.status===204?'dispatched':'failed:'+res.status;
}
async function notify(env,text){
  if(!env.BOT_TOKEN||!env.OWNER_ID)return false;
  try{
    const res=await fetch('https://api.telegram.org/bot'+env.BOT_TOKEN+'/sendMessage',{
      method:'POST',headers:{'content-type':'application/json'},
      body:JSON.stringify({chat_id:env.OWNER_ID,text:text.slice(0,3900),disable_web_page_preview:true}),
      signal:AbortSignal.timeout(10000),redirect:'manual'});
    return res.ok;
  }catch{return false}
}
async function watchdog(env){
  const t=now();
  const node=await activeNode(env);
  if(node)return {state:'up'};
  const lastDispatch=Number(await control(env,'last_dispatch')||0);
  let action='idle';
  if(t-lastDispatch>=180){
    action=await dispatchNode(env);
    if(action==='dispatched')await setControl(env,'last_dispatch',t);
  }
  const lastAlert=Number(await control(env,'last_alert')||0);
  if(t-lastAlert>=1800){
    const row=await env.DB.prepare('SELECT url,heartbeat FROM nodes WHERE id=1').first();
    const detail=row?.heartbeat?`last heartbeat ${t-row.heartbeat}s ago`:'no node has registered yet';
    if(await notify(env,`Hermes is offline (${detail}). Wake-up attempt: ${action}.`))await setControl(env,'last_alert',t);
  }
  return {state:'down',action};
}

// R2 is an independent encrypted mirror, never the only copy. Four fixed object keys
// cap application-owned storage at 192 MiB (4 x 48 MiB). Counters fail closed below free quotas.
const vaultSlots=4, vaultWriteLimit=50000, vaultReadLimit=100000;
// The free R2 plan allows 10 GiB; the owner asked for an 8 GiB ceiling so the account
// can never get near the limit. Everything durable fails closed above it.
const vaultBudgetBytes=8*1024*1024*1024;
const budgetOf=env=>{const n=Number(env.VAULT_BUDGET_BYTES);return Number.isSafeInteger(n)&&n>0?Math.min(n,vaultBudgetBytes):vaultBudgetBytes};
async function vaultBytes(env){
  const mirror=await mirrorRows(env),omni=await omniRows(env);
  const bytes=mirror.reduce((n,x)=>n+x.bytes,0),omniBytes=omni.reduce((n,x)=>n+x.bytes,0);
  return {mirror,omni,bytes,omniBytes,total:bytes+omniBytes};
}
const vaultKey=slot=>'backups/slot-'+slot+'.hbr';
async function reserveVault(env,kind){
  const limit=kind==='write'?vaultWriteLimit:vaultReadLimit;
  const key='r2:budget:'+kind+':'+new Date().toISOString().slice(0,7);
  return !!(await env.DB.prepare("INSERT INTO control(k,v) VALUES(?,'1') ON CONFLICT(k) DO UPDATE SET v=CAST(CAST(v AS INTEGER)+1 AS TEXT) WHERE CAST(v AS INTEGER)<? RETURNING v").bind(key,limit).first());
}
function validMirror(x){return x&&/^[a-f0-9]{64}$/.test(x.id)&&Number.isSafeInteger(x.bytes)&&x.bytes>0&&x.bytes<=maxArchive&&Number.isInteger(x.slot)&&x.slot>=0&&x.slot<vaultSlots&&Number.isInteger(x.created);}
async function mirrorRows(env){
  if(!env.VAULT)return [];
  const rows=[];
  for(let slot=0;slot<vaultSlots;slot++){
    const obj=await env.VAULT.head(vaultKey(slot));const m=obj?.customMetadata;
    const x={id:m?.id,bytes:Number(m?.bytes),created:Number(m?.created),slot};
    if(obj&&obj.size===x.bytes&&validMirror(x))rows.push(x);
  }
  return rows;
}
async function mirrorBackup(env,id){
  if(!env.VAULT)return;
  const row=await env.DB.prepare('SELECT rowid AS seq,id,bytes,created FROM snapshots WHERE id=? AND ready=1').bind(id).first();
  if(!row||!Number.isSafeInteger(row.seq))return;
  const item={id:row.id,bytes:row.bytes,created:row.created,slot:row.seq%vaultSlots};
  if(!validMirror(item)||(await mirrorRows(env)).some(x=>x.id===id))return;
  const usage=await vaultBytes(env);
  if(usage.total+item.bytes>budgetOf(env))return;
  if(!await reserveVault(env,'write'))return;
  const packet=new Uint8Array(item.bytes);
  for(let offset=0;offset<item.bytes;offset+=chunkSize){
    const part=await env.DB.prepare('SELECT payload FROM snapshot_parts WHERE id=? AND part=?').bind(id,offset/chunkSize).first();
    if(!part)throw Error('mirror missing part');
    const bytes=new Uint8Array(part.payload);
    if(bytes.length!==Math.min(chunkSize,item.bytes-offset))throw Error('mirror invalid part');
    packet.set(bytes,offset);
  }
  const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',packet)),n=>n.toString(16).padStart(2,'0')).join('');
  if(digest!==id)throw Error('mirror digest mismatch');
  const stored=await env.VAULT.put(vaultKey(item.slot),packet,{customMetadata:{id,bytes:String(item.bytes),created:String(item.created)}});
  if(!stored||stored.size!==item.bytes)throw Error('mirror write not verified');
  await env.DB.prepare('INSERT INTO control(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').bind('r2:slot:'+item.slot,JSON.stringify(item)).run();
}
async function mirrorLatest(env){
  if(!env.VAULT)return;
  const row=await env.DB.prepare('SELECT id FROM snapshots WHERE ready=1 ORDER BY rowid DESC LIMIT 1').first();
  if(row)await mirrorBackup(env,row.id);
}
const archiveAuthorized=(req,env)=>matches(req,env.BACKUP_TOKEN)&&![env.BRIDGE_KEY,env.BOT_TOKEN,env.WEBHOOK_SECRET,env.NODE_KEY].includes(env.BACKUP_TOKEN);
async function vaultPart(env,id,n){
  const item=(await mirrorRows(env)).find(x=>x.id===id);
  if(!item||!Number.isInteger(n)||n<0||n*chunkSize>=item.bytes)return reply({},404);
  if(!await reserveVault(env,'read').catch(()=>v2quota(env,'restore',1)))return reply({error:'mirror read budget reached'},429);
  const offset=n*chunkSize,length=Math.min(chunkSize,item.bytes-offset);
  const object=await env.VAULT.get(vaultKey(item.slot),{range:{offset,length}});
  if(!object||object.customMetadata?.id!==id||object.size!==item.bytes)return reply({},404);
  return new Response(object.body,{headers:{'Content-Type':'application/octet-stream','Cache-Control':'no-store'}});
}
// Separate router configuration/SQLite checkpoints. These do not depend on Hermes ZIP layout.
const omniSlots=3,omniKey=slot=>'omni/slot-'+slot+'.hbr';
async function omniRows(env){
  if(!env.VAULT)return [];
  const rows=[];
  for(let slot=0;slot<omniSlots;slot++){
    const obj=await env.VAULT.head(omniKey(slot));const m=obj?.customMetadata;
    const x={id:m?.id,bytes:Number(m?.bytes),created:Number(m?.created),slot};
    if(obj&&obj.size===x.bytes&&validMirror(x))rows.push(x);
  }
  return rows.sort((a,b)=>b.created-a.created);
}
async function omniArchive(req,env,path){
  if(!archiveAuthorized(req,env))return denied();
  if(!env.VAULT)return reply({error:'private vault not bound'},503);
  const rows=await omniRows(env);
  if(req.method==='GET'&&path==='/omni-backups')return reply(rows);
  const route=path.match(/^\/omni-backups\/([0-9a-f]{64})$/);
  if(!route)return reply({},404);
  const id=route[1],existing=rows.find(x=>x.id===id);
  if(req.method==='GET'){
    if(!existing)return reply({},404);
    if(!await reserveVault(env,'read').catch(()=>v2quota(env,'restore',1)))return reply({error:'vault read budget reached'},429);
    const object=await env.VAULT.get(omniKey(existing.slot));
    if(!object||object.customMetadata?.id!==id||object.size!==existing.bytes)return reply({},404);
    return new Response(object.body,{headers:{'Content-Type':'application/octet-stream','Cache-Control':'no-store','Content-Length':String(existing.bytes)}});
  }
  if(req.method!=='PUT')return reply({},405);
  const label=req.headers.get('X-Runner-Label');
  const owner=await env.DB.prepare('SELECT label FROM nodes WHERE id=1').first();
  if(!label||owner?.label!==label)return conflict();
  const bytes=Number(req.headers.get('X-Archive-Bytes'));
  if(!Number.isSafeInteger(bytes)||bytes<33||bytes>maxArchive||!req.body)return reply({},413);
  if(existing)return existing.bytes===bytes?reply({ok:true,id,bytes}):conflict();
  const packet=new Uint8Array(bytes);let offset=0;
  for await(const part of req.body){if(offset+part.byteLength>bytes)return reply({},413);packet.set(part,offset);offset+=part.byteLength;}
  if(offset!==bytes)return reply({},400);
  const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',packet)),n=>n.toString(16).padStart(2,'0')).join('');
  if(digest!==id)return reply({error:'digest mismatch'},400);
  // Recheck the owner immediately before writing a durable checkpoint.
  const present=await env.DB.prepare('SELECT label FROM nodes WHERE id=1').first();
  if(present?.label!==label)return conflict();
  if(!await reserveVault(env,'write'))return reply({error:'vault write budget reached'},429);
  const usage=await vaultBytes(env);
  if(usage.total+bytes>budgetOf(env))return reply({error:'vault size budget reached'},413);
  const item={id,bytes,created:Math.max(now(),(rows[0]?.created||0)+1),slot:((rows[0]?.slot??-1)+1)%omniSlots};
  const object=await env.VAULT.put(omniKey(item.slot),packet,{customMetadata:{id,bytes:String(bytes),created:String(item.created)}});
  if(!object||object.size!==bytes)return reply({error:'vault write not verified'},503);
  await env.DB.prepare('INSERT INTO control(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').bind('omni:slot:'+item.slot,JSON.stringify(item)).run();
  return reply({ok:true,id,bytes});
}

async function vaultHealth(env,authenticated=false){
  const budget=budgetOf(env),primary={}; let referenced=0,complete=!!env.VAULT;
  let mirror=[],omni=[],bytes=0,omniBytes=0,total=0;
  if(authenticated){
    if(!await v2quota(env,'restore',12))return reply({error:'health read budget'},429);
    ({mirror,omni,bytes,omniBytes,total}=await vaultBytes(env));
    if(env.VAULT)for(const k of Object.keys(V2)){
      try{
        const {index}=await v2read(env,k);
        primary[k]=v2summary(index);
      }catch{complete=false;primary[k]={unavailable:true};}
    }
  }else{
    // Public monitoring never scans R2. Status is an explicitly cached summary.
    const {results}=await env.DB.prepare("SELECT k,v FROM control WHERE k LIKE 'v2:health:%' OR k LIKE 'r2:slot:%' OR k LIKE 'omni:slot:%'").all();
    for(const {k,v} of results){
      try{const item=JSON.parse(v);if(k.startsWith('v2:health:'))primary[k.slice(10)]=item;
        else if(k.startsWith('r2:slot:'))mirror.push(item);else omni.push(item);
      }catch{complete=false;}
    }
    bytes=mirror.reduce((n,x)=>n+x.bytes,0);omniBytes=omni.reduce((n,x)=>n+x.bytes,0);total=bytes+omniBytes;
  }
  for(const k of Object.keys(V2)){
    if(!primary[k]){primary[k]={unknown:true};complete=false;}
    const used=primary[k]?.referenced_bytes;
    if(Number.isFinite(used))referenced+=used;
    else if(primary[k]?.logical_bytes){referenced+=primary[k].logical_bytes;complete=false;}
  }
  return reply({primary_protocol:2,accounting_version:3,primary,enabled:!!env.VAULT,bucket:'hermes-bridge-vault',
    copies:mirror.length,bytes,last:Math.max(0,...mirror.map(x=>x.created)),
    omni_copies:omni.length,omni_bytes:omniBytes,legacy_bytes:total,v2_referenced_bytes:referenced,
    total_bytes:total+referenced,manifest_inventory_complete:authenticated&&complete,summary_source:authenticated?'R2 manifests':'cached D1 metadata',
    physical_inventory:'authenticated /vault-v2/health?inventory=1',
    budget_bytes:budget,free_bytes:Math.max(0,budget-total-referenced),
    slot_cap_bytes:(vaultSlots+omniSlots)*maxArchive,cap_bytes:(vaultSlots+omniSlots)*maxArchive,
    monthly_write_cap:vaultWriteLimit,monthly_read_cap:vaultReadLimit,v2_operation_budget:V2BUDGET});
}
function v2summary(index){
  const blocks=new Map([...index.rows,...(index.pending?[index.pending]:[])].flatMap(row=>row.blocks.map(b=>[b.id,b.bytes+32])));
  return {copies:index.rows.length,latest:index.rows[0]?.created||0,logical_bytes:index.rows.reduce((a,b)=>a+b.bytes,0),referenced_bytes:[...blocks.values()].reduce((a,b)=>a+b,0),pending:!!index.pending};
}
async function archiveWithVault(req,env,path,ctx){
  const part=path.match(/^\/backups\/([0-9a-f]{64})\/(0|[1-9][0-9]{0,2})$/);
  const auth=archiveAuthorized(req,env);
  // New clients carry the runner's ownership label. Legacy clients remain compatible.
  const label=req.headers.get('X-Runner-Label');
  if(auth&&label&&req.method!=='GET'){
    const owner=await env.DB.prepare('SELECT label FROM nodes WHERE id=1').first();
    if(owner?.label!==label)return conflict();
  }
  if(!env.VAULT)return archive(req,env,path);
  if(auth&&part&&req.method==='GET'&&new URL(req.url).searchParams.get('source')==='r2')return vaultPart(env,part[1],Number(part[2]));
  let result;
  try{result=await archive(req,env,path)}catch(e){
    if(auth&&req.method==='GET'&&path==='/backups')result=reply([]);
    else if(auth&&part&&req.method==='GET')return vaultPart(env,part[1],Number(part[2]));
    else throw e;
  }
  if(auth&&req.method==='GET'&&path==='/backups'&&result.ok){
    const rows=await result.json();
    try{for(const r of await mirrorRows(env))if(!rows.some(x=>x.id===r.id))rows.push({id:r.id,bytes:r.bytes,created:r.created,backend:'r2'});}catch{}
    return reply(rows.sort((a,b)=>b.created-a.created));
  }
  if(auth&&part&&req.method==='GET'&&result.status===404)return vaultPart(env,part[1],Number(part[2]));
  const commit=path.match(/^\/backups\/([0-9a-f]{64})\/commit$/);
  if(auth&&commit&&req.method==='POST'&&result.ok){
    const copy=mirrorBackup(env,commit[1]).catch(()=>console.warn('R2 mirror failed; D1 retained'));
    if(ctx?.waitUntil)ctx.waitUntil(copy);else await copy;
  }
  return result;
}

// R2 primary vault v2. The index and blocks live in R2; D1 is not needed to recover.
// Legacy backup objects are never deleted or rewritten by this protocol.
const V2 = {runtime:{retain:3,max:384*1024*1024},hermes:{retain:4,max:128*1024*1024},omni:{retain:3,max:64*1024*1024},projects:{retain:3,max:256*1024*1024},tasks:{retain:3,max:2*1024*1024}};
const V2BLOCK=4*1024*1024, V2TTL=1800, V2MAXBLOCKS=512;
const v2hex=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
const v2prefix=k=>'vault-v2/'+k+'/';
const v2index=k=>v2prefix(k)+'index.json';
const v2block=(k,id)=>v2prefix(k)+'blocks/'+id;
const v2digest=async data=>Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',data)),x=>x.toString(16).padStart(2,'0')).join('');
function v2valid(k,x){
  return x&&v2hex(x.id)&&Number.isSafeInteger(x.bytes)&&x.bytes>0&&x.bytes<=V2[k].max&&
   Array.isArray(x.blocks)&&x.blocks.length>0&&x.blocks.length<=V2MAXBLOCKS&&
   x.blocks.every(b=>b&&v2hex(b.id)&&Number.isSafeInteger(b.bytes)&&b.bytes>0&&b.bytes<=V2BLOCK)&&
   x.blocks.reduce((n,b)=>n+b.bytes,0)===x.bytes;
}
async function v2read(env,k){
  const obj=await env.VAULT.get(v2index(k));
  if(!obj)return {etag:null,index:{version:2,rows:[],pending:null}};
  const index=await obj.json();
  if(index.version!==2||!Array.isArray(index.rows)||index.rows.length>V2[k].retain||
    !index.rows.every(x=>v2valid(k,x)&&Number.isSafeInteger(x.created))||
    (index.pending&&(!v2valid(k,index.pending)||!Number.isSafeInteger(index.pending.expires))))
    throw Error('invalid vault index');
  return {etag:obj.etag,index};
}
async function v2write(env,k,etag,index){
  return !!await env.VAULT.put(v2index(k),JSON.stringify(index),{
    onlyIf:etag?{etagMatches:etag}:{etagDoesNotMatch:'*'},httpMetadata:{contentType:'application/json'}});
}
// Account for R2 work in the existing D1 database. No R2 write per ordinary read.
// Emergency reads are separately bounded if D1 is unavailable, including D1 quota
// failure. One small R2 counter per shard prevents a single hot key from blocking all reads.
const V2BUDGET={write:180000,read:1800000,restore:200000};
const UTCmonth=()=>new Date().toISOString().slice(0,7);
async function v2quota(env,kind,units=1){
  if(!Number.isSafeInteger(units)||units<1||!V2BUDGET[kind])return false;
  const month=UTCmonth(),key='v2:budget:'+month+':'+kind,limit=V2BUDGET[kind];
  try{
    if(units>limit)return false;
    return !!(await env.DB.prepare("INSERT INTO control(k,v) VALUES(?,CAST(? AS TEXT)) ON CONFLICT(k) DO UPDATE SET v=CAST(CAST(v AS INTEGER)+? AS TEXT) WHERE CAST(v AS INTEGER)<=? RETURNING v").bind(key,units,units,limit-units).first());
  }catch{
    if(kind!=='restore')return false;
    const shard=crypto.getRandomValues(new Uint8Array(1))[0]%16;
    const fallback='vault-v2/emergency/'+month+'/'+shard+'.json';
    for(let n=0;n<3;n++){
      try{
        const obj=await env.VAULT.get(fallback),q=obj?await obj.json():{used:0};
        if(!Number.isSafeInteger(q.used)||q.used<0||q.used+units>1250)return false;
        if(await env.VAULT.put(fallback,JSON.stringify({used:q.used+units}),{onlyIf:obj?{etagMatches:obj.etag}:{etagDoesNotMatch:'*'}}))return true;
      }catch{}
      await new Promise(resolve=>setTimeout(resolve,300*(n+1)));
    }
    return false;
  }
}
function v2reading(req){return req.headers.get('X-Vault-Purpose')==='verify'?'read':'restore';}
async function v2owner(req,env){
  const label=req.headers.get('X-Runner-Label')||'';
  // This is a storage write guard, not a requirement for disaster recovery reads.
  const owner=await env.DB.prepare('SELECT label,heartbeat FROM nodes WHERE id=1').first();
  return owner?(label&&label===owner.label?label:null):(label||'local');
}
function v2refs(index){return new Set([...index.rows,...(index.pending?[index.pending]:[])].flatMap(x=>x.blocks.map(b=>b.id)));}
async function v2gc(env,k,index){
  // Only discard unreferenced blocks from the v2 namespace. Never touch old
  // backup/omni slots, and never delete data referenced by a committed index.
  const refs=v2refs(index);let cursor,rounds=0,total=0;
  do{
    const found=await env.VAULT.list({prefix:v2prefix(k)+'blocks/',limit:1000,cursor});
    const garbage=[];
    for(const obj of found.objects){
      const id=obj.key.slice((v2prefix(k)+'blocks/').length);
      if(refs.has(id))total+=obj.size;else garbage.push(obj.key);
    }
    if(garbage.length)await env.VAULT.delete(garbage);
    cursor=found.truncated?found.cursor:undefined;
    if(++rounds>6)throw Error('vault namespace too large; manual audit required');
  }while(cursor);
  return total;
}
async function v2route(req,env,path){
  if(path==='/vault-v2/health'&&req.method==='GET'){
    if(!env.VAULT)return reply({enabled:false,version:2},503);
    if(!archiveAuthorized(req,env))return reply({enabled:true,version:2,primary:'R2'});
    const inventory=new URL(req.url).searchParams.get('inventory')==='1';
    if(!await v2quota(env,'restore',inventory?64:Object.keys(V2).length)||(inventory&&!await v2quota(env,'write',16)))return reply({error:'inventory budget'},429);
    const kinds={};for(const k of Object.keys(V2)){
      const {index}=await v2read(env,k);
      kinds[k]={copies:index.rows.length,latest:index.rows[0]?.created||0,logical_bytes:index.rows.reduce((s,x)=>s+x.bytes,0),max_archive_bytes:V2[k].max};
    }
    let physical;
    if(inventory){let cursor,rounds=0,bytes=0,objects=0;do{const page=await env.VAULT.list({limit:1000,cursor});for(const o of page.objects){bytes+=o.size;objects++;}cursor=page.truncated?page.cursor:undefined;if(++rounds>=16&&cursor)break;}while(cursor);physical={bytes,objects,complete:!cursor};}
    return reply({enabled:true,version:2,primary:'R2',accounting_version:3,kinds,...(physical?{physical}: {})});
  }
  if(!archiveAuthorized(req,env))return denied();
  if(!env.VAULT)return reply({error:'private vault not bound'},503);
  const route=path.match(/^\/vault-v2\/(runtime|hermes|omni|projects|tasks)(?:\/(begin|commit|[a-f0-9]{64})(?:\/([a-f0-9]{64}))?)?$/);
  if(!route)return reply({},404);
  const [,k,action,block]=route;
  if(req.method==='GET'){
    if(!await v2quota(env,v2reading(req),action?2:1))return reply({error:'vault read budget'},429);
    const {index}=await v2read(env,k);
    if(!action)return reply(index.rows);
    const row=[...index.rows,...(index.pending?[index.pending]:[])].find(x=>x.id===action);
    const item=row?.blocks.find(x=>x.id===block);
    if(!item)return reply({},404);
    const object=await env.VAULT.get(v2block(k,block));
    if(!object||object.size!==item.bytes+32||object.customMetadata?.id!==block)return reply({},404);
    return new Response(object.body,{headers:{'Content-Type':'application/octet-stream','Cache-Control':'no-store','Content-Length':String(object.size)}});
  }
  const owner=await v2owner(req,env);if(!owner)return conflict();
  if(k==='runtime'){
    const registered=await env.DB.prepare('SELECT label FROM nodes WHERE id=1').first();
    if(registered?.label!==owner)return conflict();
  }
  if(!await v2quota(env,'read',1))return reply({error:'vault write metadata budget'},429);
  const {etag,index}=await v2read(env,k);
  if(req.method==='POST'&&action==='begin'){
    const item=await readJson(req,128*1024);
    if(!v2valid(k,item))return reply({error:'invalid checkpoint manifest'},400);
    const head=index.rows[0]?.id||null;
    if(k==='runtime'&&(!owner||owner==='local'||!Object.hasOwn(item,'expectedHead')||item.expectedHead!==head))return conflict();
    // Reusing an older content ID means a deliberate change back to that content.
    // It must be committed as the newest head rather than silently left in history.
    if(head===item.id)return reply({ready:true,missing:[]});
    if(index.pending&&index.pending.expires>now()&&index.pending.owner===owner&&index.pending.id!==item.id)return conflict();
    if(index.pending&&index.pending.expires>now()&&index.pending.owner!==owner&&k!=='runtime')return conflict();
    if(index.pending?.id===item.id&&JSON.stringify(index.pending.blocks)!==JSON.stringify(item.blocks))return conflict();
    const pending={id:item.id,bytes:item.bytes,blocks:item.blocks,owner,base:head,expires:now()+V2TTL};
    const proposed={...index,pending};
    if(!await v2quota(env,'write',8)||!await v2quota(env,'read',new Set(item.blocks.map(b=>b.id)).size))return reply({error:'vault stage budget'},429);
    if(!await v2write(env,k,etag,proposed))return conflict();
    // Pending index locks this namespace during garbage collection. The fixed
    // per-archive size and retention cap bound the complete reference set.
    await v2gc(env,k,proposed);
    const missing=[];for(const b of new Map(item.blocks.map(b=>[b.id,b])).values()){
      const obj=await env.VAULT.head(v2block(k,b.id));
      if(!obj)missing.push(b.id);
      else if(obj.size!==b.bytes+32||obj.customMetadata?.id!==b.id)return reply({error:'existing block invalid; retained copies untouched'},409);
    }
    return reply({ready:false,missing});
  }
  if(req.method==='PUT'&&block&&v2hex(action)){
    const p=index.pending,item=p?.blocks.find(x=>x.id===block);
    if(!p||p.id!==action||p.owner!==owner||p.expires<=now()||!item||!req.body)return conflict();
    const size=item.bytes+32,bytes=Number(req.headers.get('X-Archive-Bytes'));
    if(bytes!==size)return reply({},413);
    const hash=req.headers.get('X-Cipher-SHA256');if(!v2hex(hash))return reply({},400);
    const packet=new Uint8Array(size);let offset=0;
    for await(const part of req.body){if(offset+part.byteLength>size)return reply({},413);packet.set(part,offset);offset+=part.byteLength;}
    if(offset!==size||await v2digest(packet)!==hash)return reply({error:'block integrity'},400);
    if(!await v2quota(env,'read',1))return reply({error:'vault block metadata budget'},429);
    const existing=await env.VAULT.head(v2block(k,block));
    if(existing)return existing.size===size&&existing.customMetadata?.id===block?reply({ok:true}):conflict();
    if(!await v2quota(env,'write',1))return reply({error:'vault block budget'},429);
    const put=await env.VAULT.put(v2block(k,block),packet,{onlyIf:{etagDoesNotMatch:'*'},customMetadata:{id:block,cipher_sha256:hash}});
    return put?reply({ok:true}):conflict();
  }
  if(req.method==='POST'&&action==='commit'){
    const body=await readJson(req);
    if(!v2hex(body?.id))return reply({},400);
    if(index.rows[0]?.id===body.id)return reply({ok:true,id:body.id});
    const p=index.pending;
    if(!p||p.id!==body.id||p.owner!==owner||p.expires<=now())return conflict();
    if(k==='runtime'&&p.base!==(index.rows[0]?.id||null))return conflict();
    if(!await v2quota(env,'write',1)||!await v2quota(env,'read',new Set(p.blocks.map(b=>b.id)).size))return reply({error:'vault commit budget'},429);
    for(const b of new Map(p.blocks.map(b=>[b.id,b])).values()){
      const obj=await env.VAULT.head(v2block(k,b.id));
      if(!obj||obj.size!==b.bytes+32||obj.customMetadata?.id!==b.id)return reply({error:'incomplete checkpoint'},409);
    }
    const row={id:p.id,bytes:p.bytes,blocks:p.blocks,created:Math.max(now(),(index.rows[0]?.created||0)+1),backend:'r2-v2'};
    if(!await v2write(env,k,etag,{version:2,rows:[row,...index.rows.filter(x=>x.id!==row.id)].slice(0,V2[k].retain),pending:null}))return conflict();
    // D1 is a disposable operational summary, not the authoritative index.
    try{
      const meta=v2summary({rows:[row,...index.rows.filter(x=>x.id!==row.id)].slice(0,V2[k].retain),pending:null});
      await env.DB.prepare('INSERT INTO control(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').bind('v2:health:'+k,JSON.stringify(meta)).run();
    }catch{}
    return reply({ok:true,id:p.id});
  }
  return reply({},405);
}

// Durable, explicitly defined task steps stored in the existing D1 queue.
// No dispatch, timer or additional hosted process is required by this protocol.
const PLAN_PREFIX='@hermes-steps-v2\n';
function taskPlan(steps){
  if(!Array.isArray(steps)||!steps.length||steps.length>5)return null;
  const normalized=steps.map(s=>typeof s==='string'?{prompt:s.trim(),replaySafe:false}:{prompt:typeof s?.prompt==='string'?s.prompt.trim():'',replaySafe:s?.replaySafe===true});
  if(normalized.some(s=>!s.prompt||s.prompt.length>1200))return null;
  return normalized;
}
const encodePlan=steps=>PLAN_PREFIX+JSON.stringify(steps);
function decodePlan(prompt){try{return prompt.startsWith(PLAN_PREFIX)?taskPlan(JSON.parse(prompt.slice(PLAN_PREFIX.length))):null}catch{return null}}
function taskProgress(row){
  try{const p=JSON.parse(row.progress||'{"results":[],"inflight":false}');
    if(!Array.isArray(p.results)||p.results.length!==row.step||p.results.some(x=>typeof x!=='string')||typeof p.inflight!=='boolean')return null;
    return p;
  }catch{return null;}
}
function trimResult(value,limit=1800){
  if(typeof value!=='string'||!value.trim())return null;
  let result=value.replace(/[\x00-\x08\x0b\x0c\x0e-\x1f]/g,'').trim().slice(0,limit);
  while(JSON.stringify(result).length>2000)result=result.slice(0,Math.floor(result.length*.9));
  return result||null;
}
function taskAnswer(results){return results.map((r,i)=>'['+(i+1)+'] '+r).join('\n\n').slice(0,10500);}
async function handle(req,env,ctx){
  const path = new URL(req.url).pathname;
  const sql=(s,...args)=>env.DB.prepare(s).bind(...args);
  if(path.startsWith('/vault-v2/'))return v2route(req,env,path);
  if(path==='/r2-health'&&req.method==='GET')return vaultHealth(env,archiveAuthorized(req,env));
  if(path==='/monitor'&&req.method==='GET')return monitorPage();
  if(path==='/monitor/check'&&req.method==='POST')return monitorCheck(req,env);
  if(path==='/queue-snapshot'&&req.method==='GET')return queueSnapshot(req,env);
  if(path==='/quota-status'&&req.method==='GET'){if(!archiveAuthorized(req,env))return denied();return reply(await quotaStatus(env));}
  if(path==='/system-health'&&req.method==='GET'){
    const state=await sql('SELECT heartbeat,started,omni_url,label FROM nodes WHERE id=1').first();
    const vault=await (await vaultHealth(env)).json();
    const authorized=matches(req,env.BRIDGE_KEY);
    const {results}=authorized?await sql('SELECT state,COUNT(*) AS count FROM jobs GROUP BY state').all():{results:[]};
    return reply({dashboard_revision:2,private_view:authorized,server_time:now(),continuity_version:3,routing_revision:5,live_check:await cachedProbe(env,state),health_scope:"registration and last owner-reported probes",diagnostics:await diagnostics(env,state,authorized),quota:await quotaStatus(env),hermes:state?{fresh:now()-state.heartbeat<nodeStale,age:now()-state.heartbeat,uptime:Math.max(0,now()-state.started)}:null,
      omni_configured:!!state?.omni_url,storage:vault,
      ...(authorized?{queue:Object.fromEntries(results.map(x=>[x.state,x.count]))}:{})});
  }
  if(path==='/r2-sync'&&req.method==='POST'){
    // Owner-triggered catch-up: mirror the newest durable archive into R2 right away
    // instead of waiting for the next cron tick.
    if(!archiveAuthorized(req,env))return denied();
    if(!env.VAULT)return reply({error:'private vault not bound'},503);
    await mirrorLatest(env).catch(()=>console.warn('R2 sync failed'));
    return vaultHealth(env,true);
  }
  if(path==='/omni-backups'||path.startsWith('/omni-backups/'))return omniArchive(req,env,path);
  if(path==='/backups'||path.startsWith('/backups/'))return archiveWithVault(req,env,path,ctx);
  if(path==='/health' && req.method==='GET'){
    await env.DB.prepare('SELECT id FROM jobs LIMIT 1').first();
    return reply({ok:true});
  }
  if(path==='/state' && req.method==='GET'){
    // Owner-facing summary of the fleet. It deliberately omits tunnel addresses.
    const node=await env.DB.prepare('SELECT heartbeat,started,label,omni_url FROM nodes WHERE id=1').first();
    const snap=await env.DB.prepare('SELECT id,bytes,created FROM snapshots WHERE ready=1 ORDER BY created DESC LIMIT 1').first();
    return reply({ok:true,
      node:node?{age:now()-node.heartbeat,fresh:now()-node.heartbeat<nodeStale,uptime:now()-node.started,
        label:String(node.label||'').slice(0,32),panel:!!node.omni_url}:null,
      backup:snap?{id:String(snap.id).slice(0,8),bytes:snap.bytes,created:snap.created}:null});
  }
  if(path.startsWith('/node'))return nodeRoutes(req,env,path)||reply({},404);
  if(path==='/telegram'){
    if(req.method!=='POST')return reply({},405);
    if(!env.WEBHOOK_SECRET||!env.BOT_TOKEN||!env.OWNER_ID||
       req.headers.get('X-Telegram-Bot-Api-Secret-Token')!==env.WEBHOOK_SECRET)return denied();
    if(Number(req.headers.get('content-length'))>65536)return reply({},413);
    const b=await readJson(req,65536);
    if(!b||typeof b!=='object')return reply({},400);
    const m=b.message;
    if(!Number.isSafeInteger(b.update_id)||m?.chat?.type!=='private'||String(m.from?.id)!==env.OWNER_ID||
       String(m.chat.id)!==env.OWNER_ID||typeof m.text!=='string'||!m.text.trim()||m.text.length>8192)return reply({ignored:true});
    // Keep an absolute queue limit, including retained and uncertain deliveries.
    let prompt=m.text;
    if(prompt.startsWith('/steps\n')){
      const stages=taskPlan(prompt.slice(7).split('\n').filter(l=>l.trim()).map(l=>({prompt:l.replace(/^retry:\s*/i,''),replaySafe:/^retry:/i.test(l)})));
      if(!stages)return reply({error:'use 1-5 nonempty steps (max 1200 characters each)'},400);prompt=encodePlan(stages);
    }
    const queued=await sql(`INSERT OR IGNORE INTO jobs(id,prompt)
      SELECT ?,? WHERE (SELECT COUNT(*) FROM jobs)<1000 RETURNING id`,b.update_id,prompt).first();
    if(!queued&&!await sql('SELECT id FROM jobs WHERE id=?',b.update_id).first()){
      return reply({error:'queue full'},503);
    }
    return reply({ok:true});
  }
  if(['/status','/claim','/renew','/checkpoint','/finish','/task-submit','/task-status','/task-resume','/stage-start','/stage-done','/stage-fail'].includes(path)){
    if(req.method!=='POST')return reply({},405);
    if(!matches(req,env.BRIDGE_KEY))return denied();
    if(Number(req.headers.get('content-length'))>65536)return reply({},413);
    let b;
    try{
      let size=0;
      const chunks=[];
      if(!req.body)return reply({},400);
      for await(const part of req.body){
        size+=part.byteLength;
        if(size>65536)return reply({},413);
        chunks.push(part);
      }
      b=JSON.parse(await new Blob(chunks).text());
    }catch{return reply({},400)}
    if(!b||typeof b!=='object')return reply({},400);
    if(path==='/status'){
      return reply((await env.DB.prepare('SELECT state, COUNT(*) AS count FROM jobs GROUP BY state').all()).results);
    }
    if(path==='/task-submit'){
      const steps=taskPlan(b.steps);
      if(!steps||typeof b.requestId!=='string'||!/^[A-Za-z0-9_-]{16,96}$/.test(b.requestId))return reply({},400);
      const digest=new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(b.requestId)));
      let numeric=0;for(let i=0;i<6;i++)numeric=numeric*256+digest[i];
      const id=-(numeric+1),prompt=encodePlan(steps),progress=JSON.stringify({results:[],inflight:false,requestId:b.requestId});
      await sql("INSERT OR IGNORE INTO jobs(id,prompt,progress) SELECT ?,?,? WHERE (SELECT COUNT(*) FROM jobs)<1000",id,prompt,progress).run();
      const row=await sql('SELECT id,prompt,progress,state FROM jobs WHERE id=?',id).first();
      if(!row)return reply({error:'queue full'},503);
      if(row.prompt!==prompt||JSON.parse(row.progress||'{}').requestId!==b.requestId)return conflict();
      return reply({id,state:row.state});
    }
    if(path==='/task-status'||path==='/task-resume'){
      if(!Number.isSafeInteger(b.id))return reply({},400);
      const row=await sql('SELECT id,prompt,state,step,progress,attempt,changed,until_ts,answer FROM jobs WHERE id=?',b.id).first();
      if(!row)return reply({},404);
      const plan=decodePlan(row.prompt),progress=taskProgress(row);
      if(!plan||!progress)return reply({},404);
      if(path==='/task-status')return reply({id:row.id,state:row.state,completed:row.step,total:plan.length,results:progress.results,attempt:row.attempt,until:row.until_ts,answer:row.answer});
      // Only a human-confirmed replay of an unfinished step, never of an uncertain
      // external delivery or a step already recorded as completed.
      if(b.confirmReplay!==true||!['verify','blocked'].includes(row.state)||row.step>=plan.length)return conflict();
      const restarted=await sql("UPDATE jobs SET state='queued',token=NULL,until_ts=0,attempt=0,progress=?,changed=unixepoch() WHERE id=? AND state=? AND step=? AND changed=? RETURNING id",JSON.stringify({...progress,inflight:false}),row.id,row.state,row.step,row.changed).first();
      return restarted?reply({id:row.id,state:'queued'}):conflict();
    }
    if(path==='/claim'){
      await cleanup(env);
      const supportsPlan=b.protocol===2?1:0;
      const row=await sql(`UPDATE jobs SET state='active',token=?,attempt=attempt+1,until_ts=unixepoch()+120,changed=unixepoch()
        WHERE id=(SELECT id FROM jobs WHERE ((state='queued' AND until_ts<=unixepoch()) OR (state='active' AND until_ts<=unixepoch() AND attempt<3))
          AND (?=1 OR substr(prompt,1,?)<>?) ORDER BY id LIMIT 1)
        AND NOT EXISTS(SELECT 1 FROM jobs WHERE (state='active' AND until_ts>unixepoch()) OR state='sending')
        RETURNING id,prompt,token,progress,step,attempt`,crypto.randomUUID(),supportsPlan,PLAN_PREFIX.length,PLAN_PREFIX).first();
      return reply({job:row});
    }
    if(!Number.isSafeInteger(b.id)||typeof b.token!=='string')return reply({},400);
    const guard=" WHERE id=? AND token=? AND state='active' AND until_ts>unixepoch() RETURNING id";
    const update=(s,...v)=>sql(s+guard,...v,b.id,b.token).first();
    if(['/stage-start','/stage-done','/stage-fail','/checkpoint','/finish'].includes(path)){
      const row=await sql("SELECT * FROM jobs WHERE id=? AND token=? AND state='active' AND until_ts>unixepoch()",b.id,b.token).first();
      if(!row)return conflict();
      const plan=decodePlan(row.prompt);
      if(plan){
        const p=taskProgress(row);
        if(!p)return conflict();
        if(path==='/checkpoint')return conflict();
        if(path==='/finish'){
          if(row.step!==plan.length||p.inflight)return conflict();
          b.answer=taskAnswer(p.results);
        }else{
          if(b.step!==row.step||row.step>=plan.length)return conflict();
          if(path==='/stage-start'){
            if(p.inflight&&!plan[row.step].replaySafe)return conflict();
            const r=await sql("UPDATE jobs SET progress=?,changed=unixepoch() WHERE id=? AND token=? AND state='active' AND until_ts>unixepoch() AND step=? AND COALESCE(progress,'')=? RETURNING id",JSON.stringify({...p,inflight:true}),row.id,row.token,row.step,row.progress||'').first();
            return r?reply({ok:true}):conflict();
          }
          if(!p.inflight)return conflict();
          if(path==='/stage-fail'){
            const safe=plan[row.step].replaySafe&&row.attempt<3,delay=Math.min(300,15*2**Math.max(0,row.attempt-1));
            const state=safe?'queued':'verify';
            const r=await sql("UPDATE jobs SET state=?,token=NULL,until_ts=?,changed=unixepoch(),progress=? WHERE id=? AND token=? AND state='active' AND until_ts>unixepoch() AND step=? AND progress=? RETURNING id",state,safe?now()+delay:0,JSON.stringify({...p,inflight:!safe}),row.id,row.token,row.step,row.progress).first();
            return r?reply({state,retryAfter:safe?delay:0}):conflict();
          }
          if(path==='/stage-done'){
            const result=trimResult(b.result);
            if(!result)return reply({},400);
            const results=[...p.results,result],complete=results.length===plan.length;
            const r=await sql("UPDATE jobs SET step=step+1,progress=?,state=?,token=?,until_ts=?,attempt=0,changed=unixepoch() WHERE id=? AND token=? AND state='active' AND until_ts>unixepoch() AND step=? AND progress=? RETURNING id",JSON.stringify({...p,results,inflight:false}),complete?'active':'queued',complete?row.token:null,complete?now()+120:0,row.id,row.token,row.step,row.progress).first();
            return r?reply({ok:true,complete,...(complete?{answer:taskAnswer(results)}:{})}):conflict();
          }
          return reply({},400);
        }
      }else if(path.startsWith('/stage-'))return conflict();
    }
    if(path==='/renew'){
      return await update('UPDATE jobs SET until_ts=unixepoch()+120')?reply({ok:true}):conflict();
    }
    if(path==='/checkpoint'){
      if(typeof b.progress!=='string'||b.progress.length>12000||!Number.isSafeInteger(b.step))return reply({},400);
      const saved=await sql(`UPDATE jobs SET progress=?,step=?,changed=unixepoch(),until_ts=unixepoch()+120
          WHERE id=? AND token=? AND state='active' AND until_ts>unixepoch() AND step=? RETURNING id`,
          b.progress,b.step,b.id,b.token,b.step-1).first();
      return saved?reply({ok:true}):conflict();
    }
    if(path==='/finish'){
      if(typeof b.answer!=='string'||!b.answer.trim()||b.answer.length>11000)return reply({},400);
      if(!await update("UPDATE jobs SET state='sending',answer=?,changed=unixepoch()",b.answer))return conflict();
      // Never auto-replay a send whose outcome is unknown.
      let delivered=false;
      if(b.id<0||!env.BOT_TOKEN||!env.OWNER_ID){
        await sql("UPDATE jobs SET state='done',token=NULL,changed=unixepoch() WHERE id=? AND token=? AND state='sending'",b.id,b.token).run();
        return reply({state:'done',delivery:'local-only'});
      }
      try{
        let all=true;
        for(const part of chunks(b.answer)){
          const r=await fetch('https://api.telegram.org/bot'+env.BOT_TOKEN+'/sendMessage',{
            method:'POST',headers:{'content-type':'application/json'},
            body:JSON.stringify({chat_id:env.OWNER_ID,text:part,disable_web_page_preview:true}),
            signal:AbortSignal.timeout(10000),redirect:'manual'});
          if(!(r.ok && (await r.json()).ok===true)){all=false;break}
        }
        delivered=all;
      }catch{}
      const state=delivered?'done':'verify';
      await sql("UPDATE jobs SET state=?,token=NULL,changed=unixepoch() WHERE id=? AND token=? AND state='sending'",state,b.id,b.token).run();
      return reply({state});
    }
  }
  // Everything else belongs to the agent itself (webapp, app, API).
  return frontDoor(req,env);
}
// Long answers are delivered as a few ordered messages instead of being truncated.
function chunks(text,limit=3900){
  const out=[];
  let rest=text;
  while(rest.length>limit&&out.length<2){
    let cut=rest.lastIndexOf('\n',limit);
    if(cut<limit/2)cut=rest.lastIndexOf(' ',limit);
    if(cut<limit/2)cut=limit;
    out.push(rest.slice(0,cut));
    rest=rest.slice(cut).replace(/^\n/,'');
  }
  out.push(rest.length>limit?rest.slice(0,limit-20)+'\n… [پاسخ ادامه دارد]':rest);
  return out.filter(x=>x.trim());
}
async function cleanup(env){
  await env.DB.batch([
    env.DB.prepare(`UPDATE jobs SET state='verify',token=NULL,changed=unixepoch() WHERE state='active' AND until_ts<=unixepoch()
      AND substr(prompt,1,?)=? AND CASE WHEN json_valid(progress) AND json_valid(substr(prompt,?)) THEN
      json_extract(progress,'$.inflight')=1 AND COALESCE(json_extract(substr(prompt,?), '$['||step||'].replaySafe'),0)<>1 ELSE 0 END`).bind(PLAN_PREFIX.length,PLAN_PREFIX,PLAN_PREFIX.length+1,PLAN_PREFIX.length+1),
    env.DB.prepare("UPDATE jobs SET state='verify',token=NULL WHERE state='sending' AND changed<unixepoch()-120"),
    env.DB.prepare("UPDATE jobs SET state='blocked',token=NULL WHERE state='active' AND until_ts<=unixepoch() AND attempt>=3"),
    env.DB.prepare("DELETE FROM jobs WHERE state='done' AND changed<unixepoch()-CASE WHEN id<0 THEN 2592000 ELSE 604800 END"),
    env.DB.prepare('DELETE FROM auth_fails WHERE minute<unixepoch()/60-60')
  ]);
}
export default {
  async fetch(req,env,ctx){try{return await handle(req,env,ctx)}catch{return reply({error:'unavailable'},503)}},
  async scheduled(_event,env){
    await cleanup(env);
    await mirrorLatest(env).catch(()=>console.warn('R2 mirror retry failed'));
    if(env.DISPATCH_ENABLED==='false')return;
    try{await watchdog(env)}catch(e){console.warn('watchdog failed')}
  }
};
