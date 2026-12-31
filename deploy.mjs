import {readFileSync,writeFileSync,rmSync,mkdtempSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {execFileSync} from 'node:child_process';
const dry=process.argv.includes('--dry-run');
const {CLOUDFLARE_ACCOUNT_ID:account,CLOUDFLARE_API_TOKEN:api,GITHUB_REPOSITORY_ID:repo,BRIDGE_KEY,NODE_KEY,BACKUP_TOKEN,GH_DISPATCH_TOKEN,OWNER_ID,BOT_TOKEN,WEBHOOK_SECRET,
  WORKER_NAME,DB_NAME,VAULT_BUCKET_NAME,VAULT_BUDGET_BYTES}=process.env;
const config=JSON.parse(readFileSync('wrangler.json','utf8'));
const run=(...args)=>execFileSync(process.execPath,['node_modules/wrangler/bin/wrangler.js',...args],{stdio:'inherit'});
async function cloud(path,body){
  const res=await fetch('https://api.cloudflare.com/client/v4/accounts/'+account+path,{
    headers:{authorization:'Bearer '+api,'content-type':'application/json'},
    method:body?'POST':'GET',body:body?JSON.stringify(body):undefined,redirect:'error',signal:AbortSignal.timeout(20000)});
  const msg=await res.json();
  if(!res.ok||!msg.success)throw Error('Cloudflare D1 failed, HTTP '+res.status);
  return msg.result;
}
if(!dry){
  if(!/^[a-f0-9]{32}$/i.test(account||'')||!api||!/^\d+$/.test(repo||'')||!(BRIDGE_KEY?.length>=32)||!(NODE_KEY?.length>=32))throw Error('Check account, token, repository, BRIDGE_KEY and NODE_KEY.');
  if(NODE_KEY===BRIDGE_KEY)throw Error('NODE_KEY must differ from BRIDGE_KEY.');
  if(!(BACKUP_TOKEN?.length>=32))throw Error('BACKUP_TOKEN (archive vault key) is required.');
  if([BRIDGE_KEY,NODE_KEY,BOT_TOKEN,WEBHOOK_SECRET].includes(BACKUP_TOKEN))throw Error('BACKUP_TOKEN must be independent from every other key.');
  if((BOT_TOKEN||OWNER_ID||WEBHOOK_SECRET)&&!(BOT_TOKEN&&/^\d+$/.test(OWNER_ID||'')&&/^[a-zA-Z0-9_-]{32,128}$/.test(WEBHOOK_SECRET||'')))throw Error('Set all three Telegram secrets or leave all three empty.');
  // WORKER_NAME/DB_NAME keep an existing deployment in place when the repository moves.
  config.name=WORKER_NAME||'hermes-bridge-'+repo;
  const name=DB_NAME||config.name+'-db';
  const matches=(await cloud('/d1/database?name='+name)).filter(row=>row.name===name);
  if(matches.length>1)throw Error('Ambiguous database name');
  const db=matches[0]||await cloud('/d1/database',{name});
  if(!db.uuid||db.name!==name)throw Error('Missing matching D1 identity');
  config.d1_databases=[{binding:'DB',database_name:name,database_id:db.uuid}];
  // The private archive mirror lives in R2. It is part of every deployment so a
  // redeploy can never silently drop the binding and orphan the stored checkpoints.
  const bucket=VAULT_BUCKET_NAME||'hermes-bridge-vault';
  const created=await fetch('https://api.cloudflare.com/client/v4/accounts/'+account+'/r2/buckets',{
    headers:{authorization:'Bearer '+api,'content-type':'application/json'},
    method:'POST',body:JSON.stringify({name:bucket}),redirect:'error',signal:AbortSignal.timeout(20000)});
  const result=await created.json().catch(()=>({}));
  const exists=(result.errors||[]).some(e=>e.code===10004);
  if(!created.ok&&!exists)throw Error('R2 bucket unavailable, HTTP '+created.status);
  config.r2_buckets=[{binding:'VAULT',bucket_name:bucket}];
  config.vars={...(config.vars||{}),VAULT_BUDGET_BYTES:String(Number(VAULT_BUDGET_BYTES)||8*1024*1024*1024)};
}
const dir=mkdtempSync(join(tmpdir(),'bridge-'));
const secrets=join(dir,'bindings.json');
const file='wrangler-'+crypto.randomUUID()+'.local.json';
try{
  writeFileSync(file,JSON.stringify(config),{flag:'wx'});
  const payload=dry?{BRIDGE_KEY:'test-only',NODE_KEY:'test-only-2',BACKUP_TOKEN:'test-only-3'}:{BRIDGE_KEY,NODE_KEY,BACKUP_TOKEN,OWNER_ID,BOT_TOKEN,WEBHOOK_SECRET,
    GH_DISPATCH_TOKEN,GH_REPO:repo?process.env.GITHUB_REPOSITORY:undefined,GH_WORKFLOW:'node.yml',GH_REF:'main'};
  for(const k of Object.keys(payload))if(payload[k]===undefined||payload[k]==='')delete payload[k];
  writeFileSync(secrets,JSON.stringify(payload),{mode:0o600});
  if(!dry)run('d1','execute','DB','--config',file,'--remote','--yes','--file=schema.sql');
  run('deploy','--config',file,'--secrets-file',secrets,...(dry?['--dry-run']:[]));
}finally{
  rmSync(dir,{recursive:true,force:true});
  rmSync(file,{force:true});
}
