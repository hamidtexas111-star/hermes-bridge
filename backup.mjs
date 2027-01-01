// Node 24, built-in cryptography. The Worker never receives the profile encryption key.
import {v2client} from './vault-client.mjs';
import {createCipheriv,createDecipheriv,createHash,randomBytes} from 'node:crypto';
import {readFileSync,writeFileSync,mkdtempSync,rmSync,mkdirSync,renameSync,statSync,realpathSync,existsSync,copyFileSync} from 'node:fs';
import {join,resolve,dirname,sep} from 'node:path';
import {tmpdir,homedir} from 'node:os';
import {pathToFileURL} from 'node:url';
import {execFileSync} from 'node:child_process';
const magic=Buffer.from('HBR1'), unit=262144, max=64*1024*1024;
export const hash=b=>createHash('sha256').update(b).digest('hex');
export function seal(zip,key){
  const iv=randomBytes(12);
  const c=createCipheriv('aes-256-gcm',key,iv);
  c.setAAD(magic);
  return Buffer.concat([magic,iv,c.update(zip),c.final(),c.getAuthTag()]);
}
export function openArchive(packet,key){
  if(packet.length<33||!packet.subarray(0,4).equals(magic))throw Error('format');
  const c=createDecipheriv('aes-256-gcm',key,packet.subarray(4,16));
  c.setAAD(magic);
  c.setAuthTag(packet.subarray(-16));
  return Buffer.concat([c.update(packet.subarray(16,-16)),c.final()]);
}
export function storeClient(origin,token,transport=fetch){
  const url=new URL(origin);
  if(url.protocol!=='https:'||url.username||url.password||url.pathname!=='/'||url.search||url.hash||!token||token.length<32)throw Error('settings');
  async function send(suffix='',method='GET',body,extra={}){
    // All archive operations are idempotent for a fixed digest; retry the same bytes rather than creating a different archive.
    let last;
    for(let attempt=0;attempt<3;attempt++){
      let res;
      try{res=await transport(url.origin+'/backups'+suffix,{method,body,redirect:'error',
        signal:AbortSignal.timeout(15000),headers:{authorization:'Bearer '+token,...(process.env.HERMES_BACKUP_OWNER?{'X-Runner-Label':process.env.HERMES_BACKUP_OWNER}:{}),...extra}})}catch(e){last=e;}
      if(res){
        if(res.ok)return res;
        last=Error('Storage returned '+res.status);
        if(![408,429,500,502,503,504].includes(res.status)&&!(res.status===409&&suffix.endsWith('/start')))throw last;
        await res.body?.cancel().catch(()=>{});
      }
      if(attempt<2)await new Promise(r=>setTimeout(r,1000*2**attempt));
    }
    throw last||Error('storage unavailable');
  }
  const list=async()=>await (await send()).json();
  const collect=async(id,bytes,mirror=false)=>{
    if(!/^[a-f0-9]{64}$/.test(id)||!Number.isInteger(bytes)||bytes<1||bytes>max)throw Error('invalid metadata');
    const parts=[];
    for(let i=0;i<bytes;i+=unit){
      const r=await send('/'+id+'/'+i/unit+(mirror?'?source=r2':''));
      const b=Buffer.from(await r.arrayBuffer());
      if(b.length!==Math.min(unit,bytes-i))throw Error('short read');
      parts.push(b);
    }
    const result=Buffer.concat(parts);
    if(hash(result)!==id)throw Error('different content');
    return result;
  };
  const download=async(id,bytes)=>{
    try{return await collect(id,bytes)}catch(original){
      try{
        const status=await transport(url.origin+'/r2-health',{method:'GET',redirect:'error',signal:AbortSignal.timeout(5000)});
        if(status.ok&&(await status.json()).enabled)return await collect(id,bytes,true);
      }catch{}
      throw original;
    }
  };
  async function upload(packet,key){
    if(packet.length>max)throw Error('remote limit');
    openArchive(packet,key);
    const id=hash(packet),base='/'+id+'/';
    const {ready}=await (await send(base+'start','POST',undefined,{'X-Archive-Bytes':String(packet.length)})).json();
    if(!ready)for(let i=0;i<packet.length;i+=unit){
      await send(base+i/unit,'PUT',packet.subarray(i,i+unit));
    }
    // Require a byte-for-byte authenticated readback before rotating old backups.
    openArchive(await download(id,packet.length),key);
    if(!ready)await send(base+'commit','POST');
    // The durable manifest must contain the newly committed archive before reporting success.
    if(!(await list()).some(x=>x.id===id&&x.bytes===packet.length))throw Error('backup commit not visible');
    return id;
  }
  return {list,download,upload};
}
async function main(){
  process.umask(0o077);
  const [cmd,arg,output]=process.argv.slice(2);
  if(cmd==='create'&&arg&&arg!=='--upload')throw Error('unexpected option');
  const dir=resolve(process.env.BACKUP_DIR||join(homedir(),'.hermes-recovery'));
  const keyfile=join(dir,'recovery.key');
  mkdirSync(dir,{recursive:true,mode:0o700});
  const actual=realpathSync(dir);
  const profile=resolve(process.env.HERMES_HOME||join(homedir(),'.hermes'));
  const roots=[process.cwd(),profile].map(p=>existsSync(p)?realpathSync(p):p);
  if(roots.some(p=>actual===p||actual.startsWith(p+sep)))throw Error('choose private storage outside working directory and profile');
  if(process.platform!=='win32'&&(statSync(dir).mode&0o077))throw Error('directory permissions');
  if(cmd==='init'){
    writeFileSync(keyfile,randomBytes(32),{mode:0o600,flag:'wx'});
    console.log('Recovery key created. Keep an independent private copy before use.');
    return;
  }
  if(process.platform!=='win32'&&(statSync(keyfile).mode&0o077))throw Error('key permissions');
  const key=readFileSync(keyfile);
  if(key.length!==32)throw Error('key');
  const remote=async()=>{
    if(process.env.BACKUP_TOKEN===process.env.BRIDGE_KEY)throw Error('independent tokens required');
    const legacy=storeClient(process.env.BRIDGE_URL,process.env.BACKUP_TOKEN);
    const primary=v2client(process.env.BRIDGE_URL,process.env.BACKUP_TOKEN,key,'hermes',fetch,dir);
    const enabled=await primary.supported();
    const list=async()=>{
      if(!enabled)return legacy.list();
      const p=await primary.list();let old=[];
      try{old=await legacy.list()}catch(e){if(!p.length)throw e;}
      return [...p,...old.filter(x=>!p.some(y=>y.id===x.id))].sort((a,b)=>b.created-a.created);
    };
    return {list,
      upload:async packet=>{
        if(!enabled)return legacy.upload(packet,key);
        const result=await primary.save(openArchive(packet,key));
        console.log('R2 primary checkpoint verified; new blocks',result.uploaded,'reused blocks',result.reused);
        return result.id;
      },
      recover:async item=>item.backend==='r2-v2'?primary.recover(item):openArchive(await legacy.download(item.id,item.bytes),key)
    };
  };
  if(cmd==='create'){
    const tmp=mkdtempSync(join(tmpdir(),'hermes-save-'));
    try{
      const zip=join(tmp,'profile.zip');
      const env={...process.env};
      for(const k of ['BACKUP_TOKEN','BRIDGE_KEY','GITHUB_TOKEN','GH_TOKEN','CLOUDFLARE_API_TOKEN'])delete env[k];
      // SOURCE_ZIP lets an external runtime (a container, or a CI job) hand over
      // an already produced archive instead of running the local `hermes` CLI.
      if(process.env.SOURCE_ZIP)copyFileSync(process.env.SOURCE_ZIP,zip);
      else execFileSync('hermes',['backup','-o',zip],{env,stdio:'ignore',timeout:300000});
      const plain=readFileSync(zip);
      if(plain.length<22||plain.readUInt32LE(0)!==0x04034b50)throw Error('invalid ZIP');
      const encrypted=seal(plain,key);
      const id=hash(encrypted),dst=join(dir,id+'.hbr');
      writeFileSync(dst+'.partial',encrypted,{flag:'wx',mode:0o600,flush:true});
      if(!openArchive(readFileSync(dst+'.partial'),key).equals(plain))throw Error('write failed');
      renameSync(dst+'.partial',dst);
      console.log('Local encrypted backup verified',id);
      if(arg==='--upload'){console.log('Remote backup verified',await (await remote()).upload(encrypted));if(process.env.REMOTE_VERIFIED_ONLY==='1'&&process.env.SOURCE_ZIP)rmSync(dst,{force:true});}
    }finally{rmSync(tmp,{recursive:true,force:true})}
    return;
  }
  if(cmd==='list'){
    const rows=await (await remote()).list();
    if(process.argv.includes('--json'))console.log(JSON.stringify(rows));
    else console.table(rows);
    return;
  }
  if(cmd==='recover-latest'){
    if(!arg?.endsWith('.zip')||(process.platform!=='win32'&&(statSync(dirname(arg)).mode&0o077)))throw Error('private output');
    const store=await remote(),rows=await store.list();
    if(!rows.length){console.log('EMPTY');return}
    for(const item of rows){
      try{const plain=await store.recover(item);if(plain.length<22||plain.readUInt32LE(0)!==0x04034b50)throw Error('bad ZIP');
        writeFileSync(arg,plain,{flag:'wx',mode:0o600,flush:true});console.log(item.id);return}
      catch(e){console.error('Checkpoint rejected; trying older verified copy.');}
    }throw Error('all checkpoints failed');
  }
  if(!arg||!/^[a-f0-9]{64}$/.test(arg))throw Error('invalid id');
  const local=join(dir,arg+'.hbr');
  if(cmd==='upload'){const packet=readFileSync(local);if(hash(packet)!==arg)throw Error('hash');console.log(await (await remote()).upload(packet));return}
  if(!['export','recover'].includes(cmd)||!output||!output.endsWith('.zip'))throw Error('usage');
  if(process.platform!=='win32'&&(statSync(dirname(output)).mode&0o077))throw Error('private folder required');
  let plain;
  if(cmd==='recover'){
    const store=await remote(),item=(await store.list()).find(x=>x.id===arg);
    if(!item)throw Error('not found');
    plain=await store.recover(item);
  }else{
    const packet=readFileSync(local);if(hash(packet)!==arg)throw Error('wrong backup');plain=openArchive(packet,key);
  }
  writeFileSync(output,plain,{flag:'wx',mode:0o600,flush:true});
  console.log('Verified ZIP exported. Import only into an isolated empty profile.');
}
if(process.argv[1]&&pathToFileURL(process.argv[1]).href===import.meta.url){
  main().catch(e=>{console.error('Backup operation stopped.',e.message.startsWith('Storage returned ')?e.message:'Check key, private paths, size, connectivity and CLI arguments.');process.exitCode=1});
}
