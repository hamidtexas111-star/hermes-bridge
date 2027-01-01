// Runtime maintenance helpers. No scheduler, dispatch, or model requests.
import {createHash} from 'node:crypto';
import {readFileSync,readdirSync,lstatSync,statfsSync,writeFileSync,statSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import {v2client} from '../vault-client.mjs';
export function fingerprint(root){
  const h=createHash('sha256');let count=0;
  function walk(dir,relative=''){
    for(const name of readdirSync(dir).sort()){
      if(++count>5000)throw Error('profile scan limit');
      const p=join(dir,name),r=relative+'/'+name,s=lstatSync(p,{bigint:true});
      // Metadata is only a hint; periodic full verification is mandatory.
      h.update(JSON.stringify([r,String(s.size),String(s.mtimeNs),String(s.ctimeNs),String(s.ino),String(s.mode)]));
      if(s.isSymbolicLink())throw Error('profile contains link');
      if(s.isDirectory())walk(p,r);
      else if(!s.isFile())throw Error('profile contains special file');
    }
  }
  walk(root);return h.digest('hex');
}
export function resources(work){
  let disk='unknown',memory='unknown',disk_available=null,disk_total=null,memory_available=null,memory_total=null;
  try{
    const s=statfsSync(work);disk_available=s.bavail*s.bsize;disk_total=s.blocks*s.bsize;
    disk=disk_available<768*1024*1024?'low':'ok';
  }catch{}
  try{
    const raw=readFileSync('/proc/meminfo','utf8'),a=Number(raw.match(/^MemAvailable:\s+(\d+)/m)?.[1]),t=Number(raw.match(/^MemTotal:\s+(\d+)/m)?.[1]);
    if(Number.isFinite(a)&&Number.isFinite(t)&&a<=t){memory_available=a*1024;memory_total=t*1024;memory=a<384*1024?'low':'ok'}
    else if(Number.isFinite(a))memory=a<384*1024?'low':'ok';
  }catch{}
  return {disk,memory,disk_available,disk_total,memory_available,memory_total};
}
export function providerReport(raw){
  try{
    const p=JSON.parse(raw)?.checks?.providers;
    if(!p||!['total','healthy','degraded','down'].every(k=>Number.isSafeInteger(p[k])&&p[k]>=0&&p[k]<=10000)||p.healthy+p.degraded+p.down!==p.total)return {status:'unknown',counts:null};
    return {status:p.total===0?'unknown':p.down===p.total?'down':p.healthy===p.total?'ok':'degraded',counts:{total:p.total,healthy:p.healthy,degraded:p.degraded,down:p.down}};
  }catch{return {status:'unknown',counts:null}}
}
export const providerStatus=raw=>providerReport(raw).status;
function attemptTime(work,file){try{return Math.floor(statSync(join(work,file)).mtimeMs/1000)}catch{return null}}
async function request(path){
  const base=new URL(process.env.BRIDGE_URL||'');
  if(base.protocol!=='https:'||base.username||base.password||base.pathname!=='/'||base.search||base.hash||!process.env.BACKUP_TOKEN||!process.env.HERMES_BACKUP_OWNER)throw Error('private backup settings');
  return fetch(base.origin+path,{redirect:'error',signal:AbortSignal.timeout(20000),headers:{authorization:'Bearer '+process.env.BACKUP_TOKEN,'X-Runner-Label':process.env.HERMES_BACKUP_OWNER}});
}
async function queueBackup(vault){
  const q=await request('/quota-status');
  if(!q.ok)throw Error('quota status unavailable');
  if((await q.json()).pause_optional){console.log('skipped');return}
  const response=await request('/queue-snapshot');
  if(!response.ok)throw Error('queue snapshot unavailable: '+response.status);
  const doc=await response.json();
  if(doc.version!==1||!Array.isArray(doc.jobs)||doc.jobs.length>1000||doc.jobs.some(x=>!Number.isSafeInteger(x.id)||'token' in x))throw Error('invalid queue snapshot');
  const key=readFileSync(join(vault,'recovery.key'));
  const c=v2client(process.env.BRIDGE_URL,process.env.BACKUP_TOKEN,key,'tasks',fetch,vault);
  const result=await c.save(Buffer.from(JSON.stringify(doc)));
  if(!result.id)throw Error('queue verification missing');
  console.log('ok');
}
async function main(){
  const [mode,path,...args]=process.argv.slice(2);
  if(mode==='fingerprint')return console.log(fingerprint(path));
  if(mode==='resources')return console.log(JSON.stringify(resources(path)));
  if(mode==='guard'){const r=resources(path);if(r.disk==='low'||r.memory==='low')process.exitCode=1;return}
  if(mode==='queue')return queueBackup(path);
  if(mode==='providers'||mode==='provider-report'){
    let raw='';for await(const chunk of process.stdin){raw+=chunk;if(raw.length>65536){raw='';break}}
    const report=providerReport(raw);return console.log(mode==='providers'?report.status:JSON.stringify(report));
  }
  if(mode==='queue-export'){
    // Owner-operated recovery: decrypt into a NEW private file, never insert or replay.
    const [destination]=args;if(!destination)throw Error('new private destination required');
    const key=readFileSync(join(path,'recovery.key')),c=v2client(process.env.BRIDGE_URL,process.env.BACKUP_TOKEN,key,'tasks',fetch,path);
    for(const row of await c.list()){
      let doc;try{doc=JSON.parse((await c.recover(row)).toString('utf8'));if(doc.version!==1||!Array.isArray(doc.jobs)||doc.jobs.some(x=>'token' in x))continue;}catch{continue}
      doc.jobs=doc.jobs.map(x=>({...x,state:['active','sending'].includes(x.state)?'verify':x.state}));
      writeFileSync(destination,JSON.stringify(doc),{flag:'wx',mode:0o600});console.log('Verified queue export; uncertain jobs marked verify');return;
    }throw Error('no valid task snapshot');
  }
  if(mode==='diagnostics'){
    const [hl,hp,ol,op,raw,bp,bq]=args;
    let provider={status:'unknown',counts:null};try{provider=JSON.parse(raw)}catch{if(['ok','degraded','down'].includes(raw))provider.status=raw}
    const release=/^[a-f0-9]{40}$/i.test(process.env.GITHUB_SHA||'')?process.env.GITHUB_SHA.slice(0,7).toLowerCase():null;
    return console.log(JSON.stringify({hermes_local:hl,hermes_path:hp,omni_local:ol,omni_path:op,providers:provider.status,provider_counts:provider.counts,...resources(path),observed_at:Math.floor(Date.now()/1000),
      profile_backup:bp,queue_backup:bq,profile_attempt_at:attemptTime(path,'profile-backup-status'),queue_attempt_at:attemptTime(path,'queue-backup-status'),release}));
  }
  throw Error('unknown maintenance operation');
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href)main().catch(e=>{console.error('Maintenance operation failed:',e.message);process.exitCode=1});
