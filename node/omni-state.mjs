import {readFileSync,writeFileSync,mkdirSync,mkdtempSync,renameSync,rmSync,existsSync,chmodSync} from 'node:fs';
import {join,resolve,dirname} from 'node:path';
import {tmpdir} from 'node:os';
import {execFileSync,spawn} from 'node:child_process';
import {seal,openArchive,hash} from '../backup.mjs';
import {v2client} from '../vault-client.mjs';
const PY="import contextlib, os, shutil, sqlite3, stat, sys, tempfile, time, zipfile\nfrom pathlib import Path, PurePosixPath\nmode, source, target = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])\nlimit=256*1024*1024\nskip={'logs','db_backups','cache','__pycache__','tmp','temp'}\ndef sqlite_file(p):\n    with p.open('rb') as f: return f.read(16)==b'SQLite format 3\\x00'\nif mode=='pack':\n    if not source.is_dir(): raise ValueError('state directory absent')\n    files=[]\n    for root, dirs, names in os.walk(source,followlinks=False):\n        dirs[:]=sorted(d for d in dirs if d not in skip and not (Path(root)/d).is_symlink())\n        for name in sorted(names):\n            p=Path(root)/name\n            if not name.endswith('.log') and not p.is_symlink() and p.is_file(): files.append(p)\n    databases={p for p in files if sqlite_file(p)}\n    files=[p for p in files if not any(p.name.endswith(suffix) and p.with_name(p.name[:-len(suffix)]) in databases for suffix in ('-wal','-shm','-journal'))]\n    if not files: raise ValueError('refusing empty router checkpoint')\n    used=0\n    with tempfile.TemporaryDirectory() as temp, zipfile.ZipFile(target,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=5) as z:\n        for i,p in enumerate(sorted(files)):\n            item=p\n            if p in databases:\n                item=Path(temp)/('db-'+str(i)); deadline=time.monotonic()+15\n                def progress(status,remaining,total):\n                    if time.monotonic()>deadline: raise TimeoutError('SQLite backup took too long')\n                with contextlib.closing(sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True,timeout=5)) as src, contextlib.closing(sqlite3.connect(item)) as dst:\n                    src.backup(dst,pages=128,sleep=.05,progress=progress)\n                    if dst.execute('PRAGMA quick_check').fetchone()!=('ok',): raise ValueError('SQLite check failed')\n            before=item.stat(); used+=before.st_size\n            if used>limit: raise ValueError('uncompressed router limit')\n            info=zipfile.ZipInfo(p.relative_to(source).as_posix(),date_time=(1980,1,1,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED;info.external_attr=0o600<<16\n            with item.open('rb') as inp,z.open(info,'w') as out: shutil.copyfileobj(inp,out,1024*1024)\n            after=item.stat()\n            if before.st_size!=after.st_size or before.st_mtime_ns!=after.st_mtime_ns: raise ValueError('file changed during checkpoint')\n    os.chmod(target,0o600)\nelif mode=='unpack':\n    seen=set(); used=0\n    with zipfile.ZipFile(source) as z:\n        for info in z.infolist():\n            p=PurePosixPath(info.filename)\n            if p.is_absolute() or '..' in p.parts or '\\\\' in info.filename or info.filename in seen or info.is_dir(): raise ValueError('invalid router archive path')\n            if stat.S_ISLNK(info.external_attr>>16): raise ValueError('symbolic link in archive')\n            seen.add(info.filename);used+=info.file_size\n            if used>limit: raise ValueError('router restore size limit')\n            dst=target.joinpath(*p.parts);dst.parent.mkdir(parents=True,exist_ok=True)\n            with z.open(info) as inp,dst.open('xb') as out: shutil.copyfileobj(inp,out,1024*1024)\n            os.chmod(dst,0o600)\n        if not seen: raise ValueError('empty router archive')\nelse: raise ValueError('unknown action')";
const MAX=64*1024*1024;
process.umask(0o077);
function py(mode,src,dst){execFileSync('python3',['-c',PY,mode,src,dst],{stdio:'ignore',timeout:60000});}
function pack(source,archive){
  try{py('pack',source,archive)}catch(e){
    rmSync(archive,{force:true});
    // Router files can belong to root. Only the offline archive process receives sudo; no key is passed.
    execFileSync('sudo',['-n','python3','-c',PY,'pack',source,archive],{stdio:'ignore',timeout:60000});
    execFileSync('sudo',['-n','chown',String(process.getuid())+':'+String(process.getgid()),archive],{stdio:'ignore'});chmodSync(archive,0o600);
  }
}
function settings(vault){
  const url=new URL(process.env.BRIDGE_URL||'');const token=process.env.BACKUP_TOKEN||'';
  if(url.protocol!=='https:'||url.username||url.password||url.pathname!=='/'||url.search||url.hash||token.length<32)throw Error('settings');
  const key=readFileSync(join(vault,'recovery.key'));if(key.length!==32)throw Error('recovery key');
  async function call(suffix='',method='GET',body){
    const headers={authorization:'Bearer '+token};
    if(body){headers['X-Archive-Bytes']=String(body.length);headers['X-Runner-Label']=process.env.HERMES_BACKUP_OWNER||'';if(!headers['X-Runner-Label'])throw Error('owner required');}
    let last;
    for(let i=0;i<2;i++){
      try{const r=await fetch(url.origin+'/omni-backups'+suffix,{method,headers,body,redirect:'error',signal:AbortSignal.timeout(30000)});if(r.ok)return r;last=Error('router vault returned '+r.status);if(![408,429,500,502,503,504].includes(r.status))throw last;await r.body?.cancel().catch(()=>{});}catch(e){last=e;if(e.message.startsWith('router vault returned ')&&!/ (408|429|500|502|503|504)$/.test(e.message))throw e;}
      if(i===0)await new Promise(r=>setTimeout(r,1500));
    }throw last||Error('router vault unreachable');
  }
  const list=async()=>{const r=await (await call()).json();if(!Array.isArray(r))throw Error('invalid manifest');return r.filter(x=>/^[a-f0-9]{64}$/.test(x.id)&&Number.isSafeInteger(x.bytes)&&x.bytes>=33&&x.bytes<=MAX).sort((a,b)=>b.created-a.created)};
  const get=async(item)=>{const response=await call('/'+item.id);const packet=Buffer.from(await response.arrayBuffer());if(packet.length!==item.bytes||hash(packet)!==item.id)throw Error('router archive integrity');return openArchive(packet,key)};
  const primary=v2client(url.origin,token,key,'omni',fetch,vault);
  return {key,call,list,get,primary};
}
async function save(data,vault,work){
  const store=settings(vault),tmp=mkdtempSync(join(work,'omni-save-'));
  try{
    const archive=join(tmp,'router.zip');pack(data,archive);const plain=readFileSync(archive);if(plain.length+32>MAX)throw Error('router archive too large');
    if(await store.primary.supported()){const result=await store.primary.save(plain);console.log('Independent OmniRoute R2 primary checkpoint verified; new blocks',result.uploaded,'reused blocks',result.reused);return;}
    const fingerprint=hash(plain),marker=join(work,'last-omni-verified');
    if(existsSync(marker)){const [previous,id]=readFileSync(marker,'utf8').trim().split(' ');if(previous===fingerprint&&(await store.list()).some(x=>x.id===id)){console.log('OmniRoute unchanged; private remote copy retained');return}}
    const packet=seal(plain,store.key),id=hash(packet);console.log('router checkpoint prepared',plain.length,'bytes sealed',packet.length,'bytes');
    const result=await (await store.call('/'+id,'PUT',packet)).json();if(result.id!==id||result.bytes!==packet.length)throw Error('router commit not verified');
    const confirmed=await store.get({id,bytes:packet.length});if(!confirmed.equals(plain))throw Error('router readback mismatch');
    writeFileSync(marker,fingerprint+' '+id+'\n',{mode:0o600});console.log('Independent OmniRoute R2 checkpoint verified');
  }finally{rmSync(tmp,{recursive:true,force:true})}
}
async function restore(data,vault,work){
  const store=settings(vault);let rows=[];const primary=await store.primary.supported();
  if(primary)rows=await store.primary.list();
  try{rows.push(...await store.list())}catch(e){if(!rows.length)throw e;}
  rows.sort((a,b)=>b.created-a.created);if(!rows.length){console.log('No independent router checkpoint yet; keeping recovered profile');return}
  mkdirSync(dirname(data),{recursive:true});
  for(const item of rows){
    const temp=mkdtempSync(join(work,'omni-restore-')),stage=mkdtempSync(join(dirname(data),'.omni-stage-'));let old;
    try{
      const plain=item.backend==='r2-v2'?await store.primary.recover(item):await store.get(item),archive=join(temp,'router.zip');writeFileSync(archive,plain,{mode:0o600});py('unpack',archive,stage);
      if(existsSync(data)){old=join(work,'omni-before-'+Date.now());renameSync(data,old)}
      try{renameSync(stage,data)}catch(e){if(old)renameSync(old,data);throw e}
      console.log('Independent OmniRoute profile restored and verified');return;
    }catch{console.warn('An independent router checkpoint could not be restored; trying an older verified copy')}
    finally{rmSync(temp,{recursive:true,force:true});rmSync(stage,{recursive:true,force:true})}
  }throw Error('no valid independent router checkpoint');
}
async function selftest(){
  const root=mkdtempSync(join(tmpdir(),'omni-state-test-')),source=join(root,'src'),output=join(root,'out');mkdirSync(source);mkdirSync(output);
  writeFileSync(join(source,'config.json'),'{"synthetic":true}');
  const child=spawn('python3',['-c',"import sqlite3,sys,time,pathlib; p=pathlib.Path(sys.argv[1]); c=sqlite3.connect(p/'db.sqlite'); c.execute('PRAGMA journal_mode=WAL'); c.execute('CREATE TABLE IF NOT EXISTS t(x)'); c.execute('INSERT INTO t VALUES (42)'); c.commit(); (p/'ready').touch(); time.sleep(20)",source],{stdio:'ignore'});
  try{for(let i=0;i<50&&!existsSync(join(source,'ready'));i++)await new Promise(r=>setTimeout(r,100));if(!existsSync(join(source,'ready')))throw Error('fixture failed');const archive=join(root,'state.zip');pack(source,archive);py('unpack',archive,output);
    execFileSync('python3',['-c',"import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); assert c.execute('SELECT x FROM t').fetchone()==(42,)",join(output,'db.sqlite')]);if(readFileSync(join(output,'config.json'),'utf8')!=='{"synthetic":true}')throw Error('config fixture mismatch');console.log('Live SQLite and router configuration recovery test passed');
  }finally{if(child.exitCode===null&&child.signalCode===null){const exited=new Promise(r=>child.once('exit',r));child.kill();await exited}rmSync(root,{recursive:true,force:true})}
}
async function main(){const [mode,data,vault,work]=process.argv.slice(2);if(mode==='self-test')return selftest();if(!['save','restore'].includes(mode)||!data||!vault||!work)throw Error('usage');mkdirSync(work,{recursive:true,mode:0o700});return (mode==='save'?save:restore)(resolve(data),resolve(vault),resolve(work));}
main().catch(e=>{console.error('OmniRoute checkpoint operation stopped; existing data retained: '+(e&&e.message?e.message:'unknown'));process.exitCode=1});
