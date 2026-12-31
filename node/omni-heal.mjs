import {execFileSync} from 'node:child_process';
import {existsSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {join} from 'node:path';

// OmniRoute stores provider egress proxies by host/port. A proxy that lives on
// 127.0.0.1 was written for a machine where the router shared a network
// namespace with that proxy (the old host). In this runtime the router is a
// container on its own bridge network, so anything addressed to its loopback is
// unreachable: every request routed through such an assignment is skipped before
// dispatch, which surfaces as
//   503 "all targets were skipped by pre-dispatch filters"
// for every combo whose targets sit on the affected provider.
//
// This repairs the checkpoint *before* the router boots, so it is idempotent and
// needs no admin session. It never deletes credentials or combos; it only drops
// the unusable assignment, turns the per-connection proxy flag off for the
// affected providers and keeps the registry row (marked error) for the operator.
const PY = `import json, sqlite3, sys
from pathlib import Path
db = Path(sys.argv[1]) / 'storage.sqlite'
out = {'changed': 0, 'reason': ''}
if not db.exists():
    out['reason'] = 'no database yet'
    print(json.dumps(out)); sys.exit(0)
con = sqlite3.connect(str(db), timeout=20)
def has(name):
    return con.execute("select 1 from sqlite_master where type='table' and name=?", (name,)).fetchone() is not None
if not has('proxy_registry'):
    out['reason'] = 'no proxy tables'
    print(json.dumps(out)); sys.exit(0)
local = [r[0] for r in con.execute(
    "select id from proxy_registry where lower(coalesce(host,'')) in ('127.0.0.1','localhost','::1','0.0.0.0','[::1]')")]
if not local:
    out['reason'] = 'no container-local proxy'
    print(json.dumps(out)); sys.exit(0)
marks = ','.join('?' * len(local))
providers = []
dropped = 0
if has('proxy_assignments'):
    providers = [r[0] for r in con.execute(
        "select distinct scope_id from proxy_assignments where proxy_id in (%s) and scope='provider'" % marks, local)]
    dropped = con.execute("delete from proxy_assignments where proxy_id in (%s)" % marks, local).rowcount or 0
keys = 0
if has('api_keys'):
    keys = con.execute("update api_keys set proxy_id=null where proxy_id in (%s)" % marks, local).rowcount or 0
conns = 0
if providers and has('provider_connections'):
    pm = ','.join('?' * len(providers))
    conns = con.execute(
        "update provider_connections set proxy_enabled=0, per_key_proxy_enabled=0 where provider in (%s)" % pm,
        providers).rowcount or 0
con.execute("update proxy_registry set status='error' where id in (%s)" % marks, local)
con.commit()
touched = dropped + keys + conns
out.update({'changed': 1 if touched else 0, 'providers': providers, 'connections': conns,
            'api_keys': keys, 'assignments': dropped, 'registry': len(local),
            'reason': '' if touched else 'loopback proxy already detached'})
print(json.dumps(out))`;

export function healRouterProxies(dataDir, {run = execFileSync} = {}) {
  const py = ['-c', PY, String(dataDir)];
  try {
    return JSON.parse(run('python3', py, {encoding: 'utf8', timeout: 60000, stdio: ['ignore', 'pipe', 'ignore']}));
  } catch {
    // Router files are owned by root once the container has booted once.
    run('sudo', ['-n', 'python3', ...py], {encoding: 'utf8', timeout: 60000, stdio: ['ignore', 'pipe', 'ignore']});
    run('sudo', ['-n', 'chown', '-R', String(process.getuid()) + ':' + String(process.getgid()), join(String(dataDir), 'storage.sqlite')],
      {stdio: 'ignore', timeout: 60000});
    return JSON.parse(run('python3', py, {encoding: 'utf8', timeout: 60000, stdio: ['ignore', 'pipe', 'ignore']}));
  }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const dir = process.argv[2];
  if (!dir || !existsSync(dir)) {
    console.log(JSON.stringify({changed: 0, reason: 'no state directory'}));
    process.exit(0);
  }
  try {
    console.log(JSON.stringify(healRouterProxies(dir)));
  } catch (e) {
    console.log(JSON.stringify({changed: 0, reason: 'repair failed: ' + (e?.message || e)}));
  }
}
