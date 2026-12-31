import test from 'node:test';
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {mkdtempSync, rmSync, existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {healRouterProxies} from './node/omni-heal.mjs';

const SCHEMA = `
CREATE TABLE proxy_registry (id TEXT PRIMARY KEY, name TEXT, type TEXT, host TEXT, port INTEGER, status TEXT);
CREATE TABLE proxy_assignments (id INTEGER PRIMARY KEY, proxy_id TEXT, scope TEXT, scope_id TEXT, position INTEGER);
CREATE TABLE provider_connections (id TEXT PRIMARY KEY, provider TEXT, proxy_enabled INTEGER, per_key_proxy_enabled INTEGER);
CREATE TABLE api_keys (id TEXT PRIMARY KEY, name TEXT, proxy_id TEXT);
CREATE TABLE combos (id TEXT PRIMARY KEY, name TEXT);
`;

function fixture() {
  const dir = mkdtempSync(join(tmpdir(), 'omni-heal-'));
  const script = `
import sqlite3, sys
con = sqlite3.connect(sys.argv[1] + '/storage.sqlite')
con.executescript(sys.argv[2])
con.execute("insert into proxy_registry values('p-local','warp','http','127.0.0.1',18080,'active')")
con.execute("insert into proxy_registry values('p-remote','dc','http','10.1.2.3',8080,'active')")
con.execute("insert into proxy_assignments values(1,'p-local','provider','gemini',0)")
con.execute("insert into proxy_assignments values(2,'p-remote','provider','openrouter',0)")
con.execute("insert into provider_connections values('c1','gemini',1,0)")
con.execute("insert into provider_connections values('c2','openrouter',1,1)")
con.execute("insert into api_keys values('k1','hermes','p-local')")
con.execute("insert into combos values('b1','OmniGemini3.5-Flash')")
con.commit()`;
  execFileSync('python3', ['-c', script, dir, SCHEMA], {stdio: 'ignore'});
  return dir;
}

const read = (dir, sql) => execFileSync('python3', ['-c',
  `import sqlite3,sys;print(sqlite3.connect(sys.argv[1]+'/storage.sqlite').execute(sys.argv[2]).fetchall())`, dir, sql],
{encoding: 'utf8'}).trim();

test('a loopback proxy assignment is dropped and its provider goes direct', () => {
  const dir = fixture();
  try {
    const out = healRouterProxies(dir);
    assert.equal(out.changed, 1);
    assert.deepEqual(out.providers, ['gemini']);
    assert.equal(out.connections, 1);
    assert.equal(out.api_keys, 1);
    assert.equal(read(dir, 'select count(*) from proxy_assignments where proxy_id="p-local"'), '[(0,)]');
    assert.equal(read(dir, 'select proxy_enabled from provider_connections where id="c1"'), '[(0,)]');
    assert.equal(read(dir, 'select per_key_proxy_enabled from provider_connections where id="c2"'), '[(1,)]');
    assert.equal(read(dir, 'select proxy_id from api_keys where id="k1"'), '[(None,)]');
    assert.equal(read(dir, 'select status from proxy_registry where id="p-local"'), "[('error',)]");
    // A reachable (non-loopback) proxy keeps its assignment and its connection flag.
    assert.equal(read(dir, 'select count(*) from proxy_assignments where proxy_id="p-remote"'), '[(1,)]');
    assert.equal(read(dir, 'select proxy_enabled from provider_connections where id="c2"'), '[(1,)]');
    // Combos are never touched.
    assert.equal(read(dir, 'select count(*) from combos'), '[(1,)]');
    // Idempotent: nothing left to do on the next boot.
    assert.equal(healRouterProxies(dir).changed, 0);
  } finally {
    rmSync(dir, {recursive: true, force: true});
  }
});

test('a checkpoint without proxy tables is left alone', () => {
  const dir = mkdtempSync(join(tmpdir(), 'omni-heal-'));
  try {
    execFileSync('python3', ['-c', `import sqlite3,sys;c=sqlite3.connect(sys.argv[1]+'/storage.sqlite');c.execute('create table t(x)');c.commit()`, dir], {stdio: 'ignore'});
    const out = healRouterProxies(dir);
    assert.equal(out.changed, 0);
    assert.equal(out.reason, 'no proxy tables');
  } finally {
    rmSync(dir, {recursive: true, force: true});
  }
});

test('a missing state directory is not an error', () => {
  assert.equal(healRouterProxies(join(tmpdir(), 'omni-heal-absent-' + Date.now())).changed, 0);
  const out = execFileSync('node', ['node/omni-heal.mjs', join(tmpdir(), 'nope-' + Date.now())], {encoding: 'utf8'}).trim();
  assert.equal(JSON.parse(out).changed, 0);
});
