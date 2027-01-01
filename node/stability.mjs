// Runtime maintenance helpers. No scheduler, dispatch, or model requests.
import {createHash} from 'node:crypto';
import {readFileSync,readdirSync,lstatSync,statfsSync,writeFileSync} from 'node:fs';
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
  let disk='unknown',memory='unknown';
  try{const s=statfsSync(work);disk=s.bavail*s.bsize<768*1024*1024?'low':'ok'}catch{}
  try{const n=Number(readFileSync('/proc/meminfo','utf8').match(/^MemAvailable:\s+(\d+)/m)?.[1]);if(Number.isFinite(n))memory=n<384*1024?'low':'ok'}catch{}
  return {disk,memory};
}
export function providerStatus(raw){
  try{
    const p=JSON.parse(raw)?.checks?.providers;
    if(!p||!['total','healthy','degraded','down'].every(k=>Number.isSafeInteger(p[k])&&p[k]>=0)||p.total===0||p.healthy+p.degraded+p.down!==p.total)return 'unknown';
    return p.down===p.total?'down':p.healthy===p.total?'ok':'degraded';
  }catch{return 'unknown'}
}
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
  if(mode==='providers'){let raw='';for await(const chunk of process.stdin){raw+=chunk;if(raw.length>65536)return console.log('unknown')}return console.log(providerStatus(raw))}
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
    const [hl,hp,ol,op,providers,bp,bq]=args;
    return console.log(JSON.stringify({hermes_local:hl,hermes_path:hp,omni_local:ol,omni_path:op,providers,...resources(path),profile_backup:bp,queue_backup:bq}));
  }
  throw Error('unknown maintenance operation');
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href)main().catch(e=>{console.error('Maintenance operation failed:',e.message);process.exitCode=1});
