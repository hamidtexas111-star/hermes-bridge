// Minimal stand-in for the Worker's node routes, used by supervisor.test.sh.
// It mirrors the real semantics that matter to a running shift: registration,
// heartbeat (an explicit empty `omni` clears the panel address), stop, and the
// read-back the shift uses to notice that somebody else owns the front door.
import {createServer} from 'node:http';
import {appendFileSync, writeFileSync, readFileSync, existsSync} from 'node:fs';

const state = {node: null, log: process.env.HARNESS_LOG || '/tmp/harness.log'};
writeFileSync(state.log, '');
const record = (kind, body) => appendFileSync(state.log, JSON.stringify({kind, body, t: Date.now()}) + '\n');
const now = () => Math.floor(Date.now() / 1000);

function readBody(req) {
  return new Promise(resolve => {
    let raw = '';
    req.on('data', c => raw += c).on('end', () => {
      try { resolve(raw ? JSON.parse(raw) : {}); } catch { resolve({}); }
    });
  });
}

const reply = (res, data, code = 200) => {
  res.writeHead(code, {'content-type': 'application/json'});
  res.end(JSON.stringify(data));
};

createServer(async (req, res) => {
  const path = new URL(req.url, 'http://x').pathname;
  const body = await readBody(req);
  if (path === '/backups') return reply(res, []);
  if (path === '/health') return reply(res, {ok: true});
  if (path === '/node/register') {
    const url = body.url || '';
    if (!url) return reply(res, {error: 'https url required'}, 400);
    const started = state.node && state.node.url === url ? state.node.started : now();
    state.node = {url, omni_url: body.omni || null, heartbeat: now(), started, label: body.label || ''};
    record('register', {url, omni: state.node.omni_url});
    return reply(res, {ok: true, url, omni: state.node.omni_url});
  }
  if (path === '/node/heartbeat') {
    if (!state.node) {
      state.node = {url: body.url, omni_url: body.omni || null, heartbeat: now(), started: now(), label: body.label || ''};
    } else {
      state.node.heartbeat = now();
      if (body.url) state.node.url = body.url;
      if (body.omni !== undefined) state.node.omni_url = body.omni === '' ? null : body.omni;
    }
    record('heartbeat', {url: state.node.url, omni: state.node.omni_url});
    return reply(res, {ok: true});
  }
  if (path === '/node/stop') {
    record('stop', {label: state.node?.label || ''});
    state.node = null;
    return reply(res, {ok: true});
  }
  if (path === '/node') {
    if (existsSync((process.env.HARNESS_STATE || '/tmp') + '/free')) return reply(res, {node: null});
    if (!state.node) return reply(res, {node: null});
    // the harness can pretend a newer shift registered itself
    const ownerFile = (process.env.HARNESS_STATE || '/tmp') + '/owner';
    if (existsSync(ownerFile)) {
      const label = readFileSync(ownerFile, 'utf8').trim();
      return reply(res, {node: {...state.node, label, age: 1, stale: false}});
    }
    return reply(res, {node: {...state.node, age: now() - state.node.heartbeat, stale: now() - state.node.heartbeat >= 150}});
  }
  return reply(res, {}, 404);
}).listen(Number(process.env.HARNESS_PORT || 8799), '127.0.0.1', () => {
  appendFileSync(state.log, JSON.stringify({kind: 'ready'}) + '\n');
});
