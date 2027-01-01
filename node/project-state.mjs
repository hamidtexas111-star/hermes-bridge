// Explicit, separate workspace. Do not copy the host home directory or secrets.
import {mkdirSync,mkdtempSync,readFileSync,writeFileSync,renameSync,rmSync,existsSync,readdirSync} from 'node:fs';
import {resolve,dirname,join} from 'node:path';
import {execFileSync} from 'node:child_process';
import {v2client} from '../vault-client.mjs';
process.umask(0o077);
const PY=String.raw`import os,sys,stat,zipfile,sqlite3,tempfile,shutil,contextlib
from pathlib import Path,PurePosixPath
mode,src,dst=sys.argv[1:]; src=Path(src); dst=Path(dst)
LIMIT=512*1024*1024
if mode=='pack':
  if not src.is_dir(): raise ValueError('workspace missing')
  files=[]; total=0
  for root,dirs,names in os.walk(src,followlinks=False):
    for name in sorted(dirs+names):
      p=Path(root)/name
      if p.is_symlink(): raise ValueError('workspace contains a symlink; resolve it explicitly')
      if p.is_file(): files.append(p)
      elif not p.is_dir(): raise ValueError('unsupported file')
    dirs.sort()
  if not files: sys.exit(3)
  dbs=set()
  for p in files:
    with p.open('rb') as f:
      if f.read(16)==b'SQLite format 3\x00': dbs.add(p)
  files=[p for p in files if not any(p.name.endswith(x) and p.with_name(p.name[:-len(x)]) in dbs for x in ('-wal','-shm','-journal'))]
  with tempfile.TemporaryDirectory() as temp,zipfile.ZipFile(dst,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as z:
    for i,p in enumerate(sorted(files)):
      item=p
      if p in dbs:
        item=Path(temp)/('db-'+str(i))
        with contextlib.closing(sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True,timeout=5)) as s,contextlib.closing(sqlite3.connect(item)) as d:
          s.backup(d)
          if d.execute('PRAGMA quick_check').fetchone()!=('ok',): raise ValueError('invalid SQLite')
      before=item.stat(); total+=before.st_size
      if total>LIMIT: raise ValueError('workspace exceeds uncompressed limit')
      info=zipfile.ZipInfo(p.relative_to(src).as_posix(),(1980,1,1,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
      info.external_attr=(0o700 if before.st_mode&0o100 else 0o600)<<16
      with item.open('rb') as f,z.open(info,'w') as o: shutil.copyfileobj(f,o)
      after=item.stat()
      if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns): raise ValueError('workspace changed during snapshot')
elif mode=='unpack':
  count=0;total=0;seen=set()
  with zipfile.ZipFile(src) as z:
    for info in z.infolist():
      p=PurePosixPath(info.filename)
      if p.is_absolute() or '..' in p.parts or '\\' in info.filename or info.filename in seen or info.is_dir() or stat.S_ISLNK(info.external_attr>>16): raise ValueError('invalid workspace path')
      seen.add(info.filename);total+=info.file_size
      if total>LIMIT: raise ValueError('workspace restore limit')
      out=dst.joinpath(*p.parts);out.parent.mkdir(parents=True,exist_ok=True)
      with z.open(info) as f,out.open('xb') as o: shutil.copyfileobj(f,o)
      os.chmod(out,0o700 if (info.external_attr>>16)&0o100 else 0o600);count+=1
  if not count: raise ValueError('empty checkpoint')
else: raise ValueError('mode')
`;
const py=(mode,src,dst)=>execFileSync('python3',['-c',PY,mode,src,dst],{stdio:'ignore',timeout:120000});
async function main(){
 const [mode,source,vault,work]=process.argv.slice(2);
 if(!['save','restore'].includes(mode)||!source||!vault||!work)throw Error('usage');
 const data=resolve(source),tmpRoot=resolve(work);
 mkdirSync(tmpRoot,{recursive:true,mode:0o700});mkdirSync(dirname(data),{recursive:true});
 if(data===tmpRoot||data.startsWith(tmpRoot+'/')||tmpRoot.startsWith(data+'/'))throw Error('workspace must be separate');
 const key=readFileSync(join(resolve(vault),'recovery.key'));
 const client=v2client(process.env.BRIDGE_URL,process.env.BACKUP_TOKEN,key,'projects',fetch,resolve(vault));
 if(!await client.supported())throw Error('R2 primary workspace vault unavailable');
 const temp=mkdtempSync(join(tmpRoot,'projects-'));
 try{
   if(mode==='save'){
     if(!existsSync(data))throw Error('workspace missing');
     const archive=join(temp,'projects.zip');
     try{py('pack',data,archive)}catch(e){if(e.status===3){console.log('No project files; previous snapshots retained');return}throw e}
     const result=await client.save(readFileSync(archive));
     console.log('Independent projects checkpoint verified; new blocks',result.uploaded,'reused blocks',result.reused);
   }else{
     const rows=await client.list();
     if(!rows.length){mkdirSync(data,{recursive:true,mode:0o700});console.log('New dedicated workspace; no stored projects');return}
     for(const row of rows.slice(0,1)){
       const stage=mkdtempSync(join(dirname(data),'.projects-stage-'));let old;
       try{
         const archive=join(temp,'projects.zip');writeFileSync(archive,await client.recover(row),{mode:0o600});py('unpack',archive,stage);
         if(existsSync(data)){old=join(dirname(data),'.projects-before-'+Date.now());renameSync(data,old)}
         try{renameSync(stage,data)}catch(e){if(old)renameSync(old,data);throw e}
         console.log('Independent workspace restored and verified');return
       }catch(e){console.warn('Latest project checkpoint failed; refusing rollback');}
       finally{rmSync(stage,{recursive:true,force:true})}
     }throw Error('no valid workspace checkpoint');
   }
 }finally{rmSync(temp,{recursive:true,force:true})}
}
main().catch(e=>{console.error('Project checkpoint stopped; earlier versions retained:',e.message);process.exitCode=1});
