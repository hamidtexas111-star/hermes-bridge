import test from 'node:test';
import assert from 'node:assert/strict';
import {Miniflare} from 'miniflare';
import {readFileSync,mkdirSync,mkdtempSync,writeFileSync,rmSync,symlinkSync,lstatSync,readlinkSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomBytes} from 'node:crypto';
import {execFileSync} from 'node:child_process';
import {v2client} from './vault-client.mjs';

test('runtime archives all profile/project files, SQLite WAL sessions and tool links; updated and deleted state is exact',()=>{
 const root=mkdtempSync(join(tmpdir(),'runtime-test-')),profile=join(root,'profile'),projects=join(root,'projects');
 try{
   mkdirSync(profile);mkdirSync(projects);
   for(const d of ['skills/new-skill','runtime-home/.local/bin','unknown/new-module','empty','mcp'])mkdirSync(join(profile,d),{recursive:true});
   writeFileSync(join(profile,'config.yaml'),'model: updated\n');
   writeFileSync(join(profile,'auth.json'),'{"synthetic":"auth-session"}');
   writeFileSync(join(profile,'skills/new-skill/SKILL.md'),'test');
   writeFileSync(join(profile,'mcp/new-provider.json'),'{"synthetic":true}');
   writeFileSync(join(profile,'unknown/new-module/.novel'),'unknown bytes');
   writeFileSync(join(profile,'runtime-home/.local/bin/tool'),'#!/bin/sh\nexit 0\n',{mode:0o755});
   symlinkSync('tool',join(profile,'runtime-home/.local/bin/alias'));
   writeFileSync(join(projects,'active.txt'),'latest workspace');
   // Keep WAL in use while capturing. Synthetic data only.
   execFileSync('python3',['-c',`
import sqlite3, subprocess, sys
from pathlib import Path
root, profile, projects = map(Path,sys.argv[1:])
db = sqlite3.connect(profile/'sessions.db')
db.execute('PRAGMA journal_mode=WAL')
db.execute('CREATE TABLE sessions (id TEXT, current TEXT)')
db.execute("INSERT INTO sessions VALUES ('chat-123', 'active message')")
db.commit()
subprocess.run(['python3','node/durable-state.py','pack',str(root/'first.zip'),str(profile),str(projects)],check=True)
db.execute("UPDATE sessions SET current='later message'");db.commit()
(profile/'config.yaml').write_text('model: newest\\n')
(profile/'unknown/new-module/.novel').unlink()
subprocess.run(['python3','node/durable-state.py','pack',str(root/'latest.zip'),str(profile),str(projects)],check=True)
for name,expected in [('first','active message'),('latest','later message')]:
 out=root/name;out.mkdir()
 subprocess.run(['python3','node/durable-state.py','unpack',str(root/(name+'.zip')),str(out)],check=True)
 restored=sqlite3.connect(out/'profile/sessions.db')
 assert restored.execute('SELECT current FROM sessions WHERE id="chat-123"').fetchone()==(expected,)
 assert (out/'profile/unknown/new-module/.novel').exists()==(name=='first')
 assert (out/'profile/config.yaml').read_text()==('model: newest\\n' if name=='latest' else 'model: updated\\n')
 assert not (out/'profile/sessions.db-wal').exists() or restored.execute('PRAGMA quick_check').fetchone()==('ok',)
`,root,profile,projects],{stdio:'pipe'});
   const out=join(root,'latest','profile');
   assert.equal(readFileSync(join(out,'auth.json'),'utf8'),'{"synthetic":"auth-session"}');
   assert.equal(readFileSync(join(out,'mcp/new-provider.json'),'utf8'),'{"synthetic":true}');
   assert.equal(readFileSync(join(out,'skills/new-skill/SKILL.md'),'utf8'),'test');
   assert.equal(readlinkSync(join(out,'runtime-home/.local/bin/alias')),'tool');
   assert.ok(lstatSync(join(out,'runtime-home/.local/bin/tool')).mode&0o100);
   assert.ok(lstatSync(join(out,'empty')).isDirectory());
   assert.equal(readFileSync(join(root,'latest/workspace/active.txt'),'utf8'),'latest workspace');
 }finally{rmSync(root,{recursive:true,force:true})}
});

test('authoritative R2 head cannot be overwritten by a stale writer; intentional reversion promotes exact content',async()=>{
 const token='p'.repeat(40),nodeKey='n'.repeat(40),key=randomBytes(32);
 const mf=new Miniflare({modules:true,scriptPath:'worker.mjs',compatibilityDate:'2026-06-01',d1Databases:['DB'],r2Buckets:['VAULT'],bindings:{BACKUP_TOKEN:token,BRIDGE_KEY:'b'.repeat(40),NODE_KEY:nodeKey}});
 try{
   const db=await mf.getD1Database('DB');
   for(const s of readFileSync('schema.sql','utf8').split(';'))if(s.trim())await db.prepare(s).run();
   const call=(url,options)=>mf.dispatchFetch(url,options);
   const register=label=>call('https://bridge.test/node/register',{method:'POST',headers:{authorization:'Bearer '+nodeKey},body:JSON.stringify({url:'https://example.trycloudflare.com',label})});
   const c=v2client('https://bridge.test',token,key,'runtime',call);
   assert.deepEqual(await c.list(),[]);
   process.env.HERMES_BACKUP_OWNER='writer1';
   assert.equal((await register('writer1')).status,200);
   const a=Buffer.from('chat1 config1 auth1 tool1'),b=Buffer.from('chat1 config2 auth1 tool2');
   const first=await c.save(a,{expectedHead:null});
   const second=await c.save(b,{expectedHead:first.id});
   await assert.rejects(c.save(a,{expectedHead:first.id}),/head conflict/);
   assert.deepEqual(await c.recover((await c.list())[0]),b);
   const reversed=await c.save(a,{expectedHead:second.id});
   assert.equal(reversed.id,first.id);
   assert.deepEqual(await c.recover((await c.list())[0]),a);
   const rows=await c.list();assert.equal(rows.length,2);assert.ok(rows[0].created>rows[1].created);
   await db.prepare('UPDATE nodes SET heartbeat=0').run();
   assert.equal((await register('writer2')).status,200);
   await assert.rejects(c.save(Buffer.from('stale writer'),{expectedHead:first.id}),/409/);
   process.env.HERMES_BACKUP_OWNER='writer2';
   const third=await c.save(Buffer.from('new owner keeps latest'),{expectedHead:first.id});
   assert.equal((await c.list())[0].id,third.id);
   // R2 remains readable even if facts/registry in D1 disappear.
   await db.prepare('DROP TABLE control').run();
   assert.deepEqual(await c.recover((await c.list())[0]),Buffer.from('new owner keeps latest'));
 }finally{delete process.env.HERMES_BACKUP_OWNER;await mf.dispose()}
});
