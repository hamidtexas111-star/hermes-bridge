// Portable client for the independent, encrypted R2 checkpoint vault.
// Chunks are content-defined; random AES-GCM nonces are used on newly stored
// chunks, while keyed content identifiers allow safe reuse of existing blocks.
import {createHash,createHmac,randomBytes,createCipheriv,createDecipheriv} from 'node:crypto';
import {readFileSync,writeFileSync,renameSync,rmSync} from 'node:fs';
import {join} from 'node:path';
const MAGIC=Buffer.from('HBR1'), MIN=512*1024, MAX=4*1024*1024, mask=(1<<21)-1;
const hex=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
const limits={runtime:384*1024*1024,hermes:128*1024*1024,omni:64*1024*1024,projects:256*1024*1024,tasks:2*1024*1024};
const gear=Array.from({length:256},(_,i)=>createHash('sha256').update('HBR2-gear-'+i).digest().readUInt32LE(0));
export const sha=b=>createHash('sha256').update(b).digest('hex');
const mac=(key,kind,type,bytes)=>createHmac('sha256',key).update('HBR2:'+kind+':'+type+'\0').update(bytes).digest('hex');
function seal(bytes,key){const iv=randomBytes(12),c=createCipheriv('aes-256-gcm',key,iv);c.setAAD(MAGIC);return Buffer.concat([MAGIC,iv,c.update(bytes),c.final(),c.getAuthTag()]);}
function open(b,key){if(b.length<33||!b.subarray(0,4).equals(MAGIC))throw Error('block format');const c=createDecipheriv('aes-256-gcm',key,b.subarray(4,16));c.setAAD(MAGIC);c.setAuthTag(b.subarray(-16));return Buffer.concat([c.update(b.subarray(16,-16)),c.final()]);}
export function splitContent(buf){
  const blocks=[];let start=0,roll=0;
  for(let i=0;i<buf.length;i++){roll=((roll<<1)+gear[buf[i]])>>>0;const len=i-start+1;
    if(len>=MIN&&((roll&mask)===0||len>=MAX)){blocks.push(buf.subarray(start,i+1));start=i+1;roll=0;}}
  if(start<buf.length)blocks.push(buf.subarray(start));return blocks;
}
export function v2client(origin,token,key,kind,transport=fetch,receiptDir){
  const url=new URL(origin);
  if(url.protocol!=='https:'||url.username||url.password||url.pathname!=='/'||url.search||url.hash||token?.length<32||key?.length!==32||!limits[kind])throw Error('vault settings');
  const root=url.origin+'/vault-v2/'+kind;
  async function send(suffix='',method='GET',body,headers={},purpose='restore'){
    let last;
    for(let n=0;n<3;n++){
      try{
        const r=await transport(root+suffix,{method,body,redirect:'error',signal:AbortSignal.timeout(60000),
         headers:{authorization:'Bearer '+token,'X-Vault-Purpose':purpose,...(process.env.HERMES_BACKUP_OWNER?{'X-Runner-Label':process.env.HERMES_BACKUP_OWNER}:{}),...headers}});
        if(r.ok)return r;last=Error('vault returned '+r.status);await r.body?.cancel().catch(()=>{});
        if(![408,429,500,502,503,504].includes(r.status))throw last;
      }catch(e){last=e;if(e.message.startsWith('vault returned ')&&!/ (408|429|500|502|503|504)$/.test(e.message))throw e;}
      if(n<2)await new Promise(r=>setTimeout(r,800*2**n+Math.floor(Math.random()*250)));
    }throw last||Error('vault unavailable');
  }
  async function supported(){
    const r=await transport(url.origin+'/vault-v2/health',{redirect:'error',signal:AbortSignal.timeout(10000),headers:{authorization:'Bearer '+token}});
    if(r.status===404||r.status===405){await r.body?.cancel().catch(()=>{});return false;}
    if(r.status===503){const data=await r.json().catch(()=>({}));if(data.version===2)throw Error('R2 binding unavailable');return false;}
    if(!r.ok)throw Error('primary vault health failed');const data=await r.json().catch(()=>({}));return data.version===2&&data.enabled===true;
  }
  const idOf=b=>mac(key,kind,'archive',b);
  const blockOf=b=>mac(key,kind,'block',b);
  const valid=row=>row&&hex(row.id)&&Number.isSafeInteger(row.bytes)&&row.bytes>0&&row.bytes<=limits[kind]&&
    Array.isArray(row.blocks)&&row.blocks.length>0&&row.blocks.length<=512&&row.blocks.every(b=>hex(b.id)&&Number.isSafeInteger(b.bytes)&&b.bytes>0&&b.bytes<=MAX)&&row.blocks.reduce((n,b)=>n+b.bytes,0)===row.bytes;
  const list=async(purpose='restore')=>{const rows=await(await send('','GET',undefined,{},purpose)).json();if(!Array.isArray(rows)||!rows.every(valid))throw Error('manifest invalid');return rows;};
  async function get(row,part,purpose='restore'){
    const packet=Buffer.from(await(await send('/'+row.id+'/'+part.id,'GET',undefined,{},purpose)).arrayBuffer());
    if(packet.length!==part.bytes+32)throw Error('block length');
    const plain=open(packet,key);if(plain.length!==part.bytes||blockOf(plain)!==part.id)throw Error('block authentication');return plain;
  }
  async function recover(row,purpose='restore'){
    if(!valid(row))throw Error('checkpoint invalid');const out=Buffer.alloc(row.bytes);let offset=0;
    for(const part of row.blocks){const bytes=await get(row,part,purpose);bytes.copy(out,offset);offset+=bytes.length;}
    if(idOf(out)!==row.id)throw Error('checkpoint identity');return out;
  }
  // The receipt is authenticated locally. It is an optimization, never a recovery
  // source. Only blocks previously read and authenticated from a committed checkpoint
  // qualify. Old receipts expire even if the same block is reused repeatedly.
  const windowMs=6*60*60*1000;
  const receiptPath=receiptDir?join(receiptDir,'vault-receipt-'+kind+'.json'):null;
  const receiptMAC=data=>mac(key,kind,'receipt:'+url.origin,Buffer.from(data));
  let stamps={};
  if(receiptPath)try{
    const raw=JSON.parse(readFileSync(receiptPath,'utf8'));
    if(typeof raw.data==='string'&&raw.data.length<=200000&&raw.mac===receiptMAC(raw.data))stamps=JSON.parse(raw.data);
  }catch{}
  const fresh=id=>Number.isSafeInteger(stamps[id])&&Date.now()-stamps[id]>=0&&Date.now()-stamps[id]<windowMs;
  const record=async(rows,verified)=>{
    const refs=new Set(rows.flatMap(r=>r.blocks.map(b=>b.id)));
    const next={};
    for(const id of refs)if(verified.has(id))next[id]=verified.get(id);else if(fresh(id))next[id]=stamps[id];
    stamps=next;
    if(receiptPath){const path=receiptPath+'.'+randomBytes(8).toString('hex')+'.tmp',data=JSON.stringify(next);
      try{writeFileSync(path,JSON.stringify({data,mac:receiptMAC(data)}),{flag:'wx',mode:0o600});renameSync(path,receiptPath);}catch{}finally{rmSync(path,{force:true});}}
  };
  async function save(plain,options={}){
    if(!Buffer.isBuffer(plain)||plain.length<1||plain.length>limits[kind])throw Error('archive exceeds vault limit');
    const id=idOf(plain),prior=await list('verify'),existing=prior[0]?.id===id?prior[0]:null;
    if(kind==='runtime'&&(!Object.hasOwn(options,'expectedHead')||options.expectedHead!==(prior[0]?.id||null)))throw Error('runtime head conflict');
    const verified=new Map(),committed=new Set(prior.flatMap(r=>r.blocks.map(b=>b.id)));
    async function verifyExisting(row,rows){
      let checked=0;
      // Do not renew timestamp for skipped reads. Every six hours, scrub even
      // identical archives again. Actual restore() always authenticates every block.
      if(row.blocks.some(b=>!fresh(b.id))){
        await recover(row,'verify');for(const b of row.blocks)verified.set(b.id,Date.now());checked=row.blocks.length;
      }
      await record(rows,verified);
      return {id,uploaded:0,reused:row.blocks.length,checked};
    }
    if(existing)return verifyExisting(existing,prior);
    const data=splitContent(plain),blocks=data.map(b=>({id:blockOf(b),bytes:b.length})),row={id,bytes:plain.length,blocks};
    if(!valid(row))throw Error('checkpoint limits');
    const begun=await(await send('/begin','POST',JSON.stringify({...row,...(kind==='runtime'?{expectedHead:options.expectedHead}:{})}),{'Content-Type':'application/json'},'verify')).json();
    if(begun.ready){const rows=await list('verify'),old=rows.find(x=>x.id===id);if(!old)throw Error('checkpoint not visible');return verifyExisting(old,rows);}
    if(!Array.isArray(begun.missing))throw Error('stage invalid');
    const missing=new Set(begun.missing),seen=new Set();let uploaded=0,checked=0;
    for(let i=0;i<blocks.length;i++){
      const part=blocks[i];if(seen.has(part.id))continue;seen.add(part.id);
      if(missing.has(part.id)){const packet=seal(data[i],key);
        await send('/'+id+'/'+part.id,'PUT',packet,{'X-Archive-Bytes':String(packet.length),'X-Cipher-SHA256':sha(packet)},'verify');uploaded++;}
      else if(committed.has(part.id)&&fresh(part.id))continue;
      if(!(await get(row,part,'verify')).equals(data[i]))throw Error('readback mismatch');
      verified.set(part.id,Date.now());checked++;
    }
    const result=await(await send('/commit','POST',JSON.stringify({id}),{'Content-Type':'application/json'},'verify')).json();
    const rows=await list('verify');
    if(result.id!==id||rows[0]?.id!==id)throw Error('checkpoint not committed');
    await record(rows,verified);
    return {id,uploaded,reused:seen.size-uploaded,checked};
  }
  return {supported,list,save,recover};
}
