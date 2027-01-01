// Authoritative encrypted runtime head; older generations are for manual disaster
// recovery only, never auto-promoted. R2 remains the source; runner disk is a cache.
import {mkdirSync,mkdtempSync,readFileSync,writeFileSync,renameSync,rmSync,existsSync} from 'node:fs';
import {resolve,dirname,join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {execFileSync} from 'node:child_process';
import {v2client} from '../vault-client.mjs';
process.umask(0o077);
const python=fileURLToPath(new URL('./durable-state.py',import.meta.url));
const run=(mode,...args)=>execFileSync('python3',[python,mode,...args],{stdio:'inherit',timeout:180000});
const hex=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
async function main(){
 const [mode,profilePath,projectPath,vaultPath,workPath]=process.argv.slice(2);
 if(!['restore','save','assert-head'].includes(mode)||!profilePath||!projectPath||!vaultPath||!workPath)throw Error('usage');
 const [profile,project,vault,work]=[profilePath,projectPath,vaultPath,workPath].map(x=>resolve(x));
 const roots=[profile,project,vault,work];
 if(roots.some((r,i)=>roots.some((s,j)=>i!==j&&(r===s||r.startsWith(s+'/')))))throw Error('state roots must be separate');
 mkdirSync(work,{recursive:true,mode:0o700});mkdirSync(dirname(profile),{recursive:true});mkdirSync(dirname(project),{recursive:true});
 const marker=join(work,'runtime-head.json');
 const key=readFileSync(join(vault,'recovery.key'));
 const c=v2client(process.env.BRIDGE_URL,process.env.BACKUP_TOKEN,key,'runtime',fetch,vault);
 if(!await c.supported())throw Error('runtime vault unavailable');
 const rows=await c.list(),head=rows[0]?.id||null;
 const record=id=>{const tmp=marker+'.tmp';writeFileSync(tmp,JSON.stringify({id}),{mode:0o600});renameSync(tmp,marker)};
 if(mode==='assert-head'||mode==='save'){
   const expected=JSON.parse(readFileSync(marker,'utf8')).id;
   if((expected!==null&&!hex(expected))||expected!==head)throw Error('runtime head advanced; refusing to overwrite newer state');
   if(mode==='assert-head')return;
   const tmp=mkdtempSync(join(work,'runtime-pack-'));
   try{
     const archive=join(tmp,'runtime.zip');
     let packed=false;
     for(let n=0;n<3;n++)try{run('pack',archive,profile,project);packed=true;break}catch{rmSync(archive,{force:true});}
     if(!packed)throw Error('consistent runtime checkpoint could not be produced');
     const result=await c.save(readFileSync(archive),{expectedHead:expected});
     record(result.id);
     console.log('Authoritative runtime checkpoint verified:',result.id,'uploaded',result.uploaded,'reused',result.reused);
   }finally{rmSync(tmp,{recursive:true,force:true})}
 }else{
   if(!head){record(null);console.log('LEGACY');return;}
   const tmp=mkdtempSync(join(work,'runtime-restore-'));
   try{
     const archive=join(tmp,'runtime.zip'),stage=join(tmp,'stage');mkdirSync(stage,{mode:0o700});
     writeFileSync(archive,await c.recover(rows[0]),{mode:0o600});
     run('unpack',archive,stage);
     const targets=[[join(stage,'profile'),profile],[join(stage,'workspace'),project]],swapped=[];
     try{
       for(const [src,dst] of targets){
         const old=dst+'.previous-'+Date.now();
         if(existsSync(dst))renameSync(dst,old);
         swapped.push({dst,old,had:existsSync(old),installed:false});
         renameSync(src,dst);swapped.at(-1).installed=true;
       }
       record(head);
     }catch(e){for(const item of swapped.reverse()){if(item.installed)rmSync(item.dst,{recursive:true,force:true});if(item.had)renameSync(item.old,item.dst)}throw e}
     console.log('RESTORED');
   }finally{rmSync(tmp,{recursive:true,force:true})}
 }
}
main().catch(e=>{console.error('Runtime checkpoint stopped; previous head retained:',e.message);process.exitCode=1});
