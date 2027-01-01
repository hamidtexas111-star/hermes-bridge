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
  const history=Array.isArray(previous.history)?previous.history.slice(-39):[];
  if(changes.length)history.push({at:now(),changes:Object.fromEntries(changes.map(k=>[k,status[k]]))});
  // Compare-and-swap and confirm the registry owner in the same statement.
  const v=JSON.stringify({label,at:now(),status,history});
  if(before)await env.DB.prepare("UPDATE control SET v=? WHERE k=? AND v=? AND EXISTS(SELECT 1 FROM nodes WHERE id=1 AND label=?)").bind(v,key,before.v,label).run();
  else await env.DB.prepare("INSERT OR IGNORE INTO control(k,v) SELECT ?,? WHERE EXISTS(SELECT 1 FROM nodes WHERE id=1 AND label=?)").bind(key,v,label).run();
}
async function diagnostics(env,node,authorized){
  let d;try{d=JSON.parse((await env.DB.prepare("SELECT v FROM control WHERE k='diagnostics:v5'").first())?.v||'null')}catch{}
  const fresh=!!d&&!!node&&d.label===node.label&&now()-d.at<nodeStale&&now()-node.heartbeat<nodeStale;
  return {fresh,age:fresh?now()-d.at:null,status:fresh?normalizeDiagnostics(d.status):normalizeDiagnostics({}),...(authorized?{history:d?.history||[]}:{})};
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
function monitorPage(){
  return new Response(`<!doctype html><html lang="fa" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Hermes · وضعیت سیستم</title><style>body{background:#101820;color:#e9f0f5;font:16px system-ui;margin:0}main{max-width:760px;margin:auto;padding:24px}h1{font-size:24px}section{background:#1a2834;border:1px solid #344454;border-radius:12px;padding:16px;margin:12px 0}a,button{color:#9bdbff}button{background:#203548;border:1px solid #51748e;padding:8px 15px;border-radius:8px}dl{display:grid;grid-template-columns:1fr auto;gap:10px}dd{margin:0;font-weight:bold}small{color:#b6c7d4}pre{overflow:auto;direction:ltr;white-space:pre-wrap}</style><main><h1>وضعیت Hermes و OmniRoute</h1><button id="refresh">به‌روزرسانی</button> <small id="time">در حال بررسی…</small><section><h2>سلامت سرویس‌ها</h2><dl id="health"></dl></section><section><h2>پشتیبان مستقل R2</h2><dl id="storage"></dl></section><section><h2>سهمیه‌های برنامه</h2><dl id="quota"></dl><small>فقط شمارنده‌های این برنامه؛ مصرف کل حساب در Cloudflare بررسی شود.</small></section><section><a href="/">ورود Hermes</a> · <a href="/system-health">گزارش JSON</a></section><script>const labels={hermes_local:'Hermes داخلی',hermes_path:'مسیر Hermes',omni_local:'OmniRoute داخلی',omni_path:'مسیر پنل',providers:'مدل‌ها',disk:'دیسک',memory:'حافظه',profile_backup:'پشتیبان پروفایل',queue_backup:'پشتیبان صف'};const states={ok:'سالم',down:'قطع',unknown:'نامشخص',low:'کمبود',failed:'خطا',skipped:'متوقف',degraded:'اختلال'};function fill(id,entries){const el=document.getElementById(id);el.replaceChildren();for(const [k,v] of entries){const a=document.createElement('dt'),b=document.createElement('dd');a.textContent=k;b.textContent=v;el.append(a,b)}}async function load(){try{const r=await fetch('/system-health',{cache:'no-store'});if(!r.ok)throw 0;const x=await r.json();fill('health',[['ثبت رانر',x.hermes?.fresh?'فعال':'قطع'],...Object.entries(x.diagnostics?.status||{}).map(([k,v])=>[labels[k]||k,states[v]||'نامشخص'])]);fill('storage',[['حجم گزارش‌شده',Math.round((x.storage?.total_bytes||0)/1048576)+' MiB'],...Object.entries(x.storage?.primary||{}).map(([k,v])=>[k,v.unknown?'نامشخص':String(v.copies||0)+' نسخه'])]);fill('quota',Object.entries(x.quota?.usage||{}).map(([k,v])=>[k,Math.round(v.used/v.limit*100)+'%']));document.getElementById('time').textContent='آخرین دریافت: '+new Date().toLocaleTimeString('fa-IR')+(x.diagnostics?.fresh?'':' · گزارش محلی هنوز دریافت نشده')}catch{document.getElementById('time').textContent='گزارش در دسترس نیست؛ دوباره تلاش کنید'}}document.getElementById('refresh').onclick=load;load()</script></main></html>`,{headers:{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff','Content-Security-Policy':"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'"}});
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
  return upstream;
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
const V2 = {hermes:{retain:4,max:128*1024*1024},omni:{retain:3,max:64*1024*1024},projects:{retain:3,max:256*1024*1024},tasks:{retain:3,max:2*1024*1024}};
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
  const route=path.match(/^\/vault-v2\/(hermes|omni|projects|tasks)(?:\/(begin|commit|[a-f0-9]{64})(?:\/([a-f0-9]{64}))?)?$/);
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
  if(!await v2quota(env,'read',1))return reply({error:'vault write metadata budget'},429);
  const {etag,index}=await v2read(env,k);
  if(req.method==='POST'&&action==='begin'){
    const item=await readJson(req,128*1024);
    if(!v2valid(k,item))return reply({error:'invalid checkpoint manifest'},400);
    if(index.rows.some(x=>x.id===item.id))return reply({ready:true,missing:[]});
    if(index.pending&&index.pending.expires>now()&&(index.pending.id!==item.id||index.pending.owner!==owner))return conflict();
    if(index.pending?.id===item.id&&JSON.stringify(index.pending.blocks)!==JSON.stringify(item.blocks))return conflict();
    const pending={id:item.id,bytes:item.bytes,blocks:item.blocks,owner,expires:now()+V2TTL};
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
    if(index.rows.some(x=>x.id===body.id))return reply({ok:true,id:body.id});
    const p=index.pending;
    if(!p||p.id!==body.id||p.owner!==owner||p.expires<=now())return conflict();
    if(!await v2quota(env,'write',1)||!await v2quota(env,'read',new Set(p.blocks.map(b=>b.id)).size))return reply({error:'vault commit budget'},429);
    for(const b of new Map(p.blocks.map(b=>[b.id,b])).values()){
      const obj=await env.VAULT.head(v2block(k,b.id));
      if(!obj||obj.size!==b.bytes+32||obj.customMetadata?.id!==b.id)return reply({error:'incomplete checkpoint'},409);
    }
    const row={id:p.id,bytes:p.bytes,blocks:p.blocks,created:Math.max(now(),(index.rows[0]?.created||0)+1),backend:'r2-v2'};
    if(!await v2write(env,k,etag,{version:2,rows:[row,...index.rows].slice(0,V2[k].retain),pending:null}))return conflict();
    // D1 is a disposable operational summary, not the authoritative index.
    try{
      const meta=v2summary({rows:[row,...index.rows].slice(0,V2[k].retain),pending:null});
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
  if(path==='/queue-snapshot'&&req.method==='GET')return queueSnapshot(req,env);
  if(path==='/quota-status'&&req.method==='GET'){if(!archiveAuthorized(req,env))return denied();return reply(await quotaStatus(env));}
  if(path==='/system-health'&&req.method==='GET'){
    const state=await sql('SELECT heartbeat,omni_url,label FROM nodes WHERE id=1').first();
    const vault=await (await vaultHealth(env)).json();
    const authorized=matches(req,env.BRIDGE_KEY);
    const {results}=authorized?await sql('SELECT state,COUNT(*) AS count FROM jobs GROUP BY state').all():{results:[]};
    return reply({continuity_version:3,routing_revision:5,health_scope:"registration and last owner-reported probes",diagnostics:await diagnostics(env,state,authorized),quota:await quotaStatus(env),hermes:state?{fresh:now()-state.heartbeat<nodeStale,age:now()-state.heartbeat}:null,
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
