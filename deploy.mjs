import {readFileSync,writeFileSync,rmSync,mkdtempSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {execFileSync} from 'node:child_process';
import {guardedRelease,singleActive} from './release-guard.mjs';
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
  if(!WORKER_NAME||!DB_NAME)throw Error('Set explicit existing WORKER_NAME and DB_NAME');
  config.name=WORKER_NAME;
  await cloud('/workers/scripts/'+encodeURIComponent(WORKER_NAME)+'/settings');
  const name=DB_NAME||config.name+'-db';
  const matches=(await cloud('/d1/database?name='+name)).filter(row=>row.name===name);
  if(matches.length>1)throw Error('Ambiguous database name');
  const db=matches[0];
  if(!db)throw Error('Existing D1 database not found; refusing accidental new database');
  if(!db.uuid||db.name!==name)throw Error('Missing matching D1 identity');
  config.d1_databases=[{binding:'DB',database_name:name,database_id:db.uuid}];
  // The private archive mirror lives in R2. It is part of every deployment so a
  // redeploy can never silently drop the binding and orphan the stored checkpoints.
  const bucket=VAULT_BUCKET_NAME||'hermes-bridge-vault';
  const bucketInfo=await cloud('/r2/buckets/'+encodeURIComponent(bucket));
  if(bucketInfo?.name!==bucket)throw Error('Existing R2 bucket not verified; refusing accidental new bucket');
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
  if(dry)run('deploy','--config',file,'--secrets-file',secrets,'--dry-run');
  else {
    const name=encodeURIComponent(WORKER_NAME),path='/workers/scripts/'+name+'/deployments';
    const subdomain=(await cloud('/workers/subdomain')).subdomain;
    if(!/^[a-z0-9-]+$/.test(WORKER_NAME)||!subdomain||!/^[a-z0-9-]+$/.test(subdomain))throw Error('Workers.dev address not verified');
    const origin='https://'+WORKER_NAME+'.'+subdomain+'.workers.dev';
    const probe=async current=>{
      try{
        for(const suffix of ['/health','/system-health']){
          const res=await fetch(origin+suffix,{redirect:'error',cache:'no-store',signal:AbortSignal.timeout(10000)});
          if(!res.ok)return false;const value=await res.json();
          if(suffix==='/health'&&value.ok!==true)return false;
          if(suffix==='/system-health'&&(!value.storage?.enabled||(current&&!(value.routing_revision>=5))))return false;
        }
        return true;
      }catch{return false}
    };
    await guardedRelease({
      active:async()=>singleActive(await cloud(path)),
      probe,
      deploy:async()=>{
        let output;try{output=execFileSync(process.execPath,['node_modules/wrangler/bin/wrangler.js','deploy','--config',file,'--secrets-file',secrets],{encoding:'utf8',stdio:['ignore','pipe','pipe'],timeout:180000})}
        catch{throw Error('deployment CLI failed; inspect active deployment before any manual rollback')}
        const id=output.match(/Current Version ID:\s*([a-f0-9-]{36})/i)?.[1];
        if(!id)throw Error('CLI did not report deployed version identity');
        console.log('Deployed Worker version',id);return id;
      },
      rollback:async version=>{await cloud(path,{strategy:'percentage',versions:[{version_id:version,percentage:100}]});}
    });
    console.log('Worker live health checks passed');
  }
}finally{
  rmSync(dir,{recursive:true,force:true});
  rmSync(file,{force:true});
}
