// Stable front door for the OmniRoute dashboard.
//
// OmniRoute is a Next.js app that assumes it lives at the root of a host, so it cannot
// share the Hermes address (its assets are root-relative). This Worker therefore gets
// its own workers.dev hostname and forwards everything to the OmniRoute tunnel that the
// runtime node registers in D1 next to the agent's own address.
//
// The inference plane (/v1) is deliberately not proxied: OmniRoute ships with
// REQUIRE_API_KEY=false, and the agent reaches /v1 over loopback anyway. Only the
// password-protected dashboard is exposed to the internet.
const reply = (x, status = 200) => Response.json(x, { status, headers: { 'Cache-Control': 'no-store', ...([429,502,503,504].includes(status)?{'Retry-After':'5'}:{}) } });
const now = () => Math.floor(Date.now() / 1000);
const nodeStale = 150;

function safeUrl(value) {
  try {
    const u = new URL(value);
    return u.protocol === 'https:' && !u.username && !u.password ? u : null;
  } catch { return null; }
}

const LOGIN = '/api/auth/login';
const minute = () => Math.floor(Date.now() / 60000);

async function throttled(env, ip) {
  if (!ip) return false;
  const row = await env.DB.prepare('SELECT minute,n FROM auth_fails WHERE ip=?').bind(ip).first();
  return !!row && row.minute === minute() && row.n >= 20;
}

async function noteFail(env, ip) {
  if (!ip) return;
  await env.DB.prepare(`INSERT INTO auth_fails(ip,minute,n) VALUES(?,?,1)
    ON CONFLICT(ip) DO UPDATE SET n=CASE WHEN minute=excluded.minute THEN n+1 ELSE 1 END,
      minute=excluded.minute`).bind(ip, minute()).run();
}

async function activeOmni(env) {
  const row = await env.DB.prepare('SELECT omni_url,heartbeat FROM nodes WHERE id=1').first();
  if (!row || !row.omni_url || now() - row.heartbeat >= nodeStale) return null;
  return row.omni_url;
}

async function proxy(req, env) {
  const target = new URL(req.url);
  const ip = req.headers.get('cf-connecting-ip') || '';
  const isLogin = target.pathname === LOGIN && req.method === 'POST';
  if (isLogin && await throttled(env, ip)) return reply({ error: 'too many attempts, wait a minute' }, 429);
  const base = safeUrl(await activeOmni(env) || '');
  if (!base) return reply({ error: 'omniroute offline' }, 503);
  target.protocol = 'https:';
  target.host = base.host;
  target.pathname = base.pathname.replace(/\/$/, '') + target.pathname;
  const headers = new Headers(req.headers);
  headers.delete('host');
  for (const h of ['cf-connecting-ip', 'cf-ray', 'cf-ipcountry', 'cf-visitor', 'cf-worker',
    'cdn-loop', 'true-client-ip', 'x-real-ip', 'forwarded', 'x-forwarded-for', 'x-forwarded-server']) {
    headers.delete(h);
  }
  headers.set('X-Forwarded-Host', new URL(req.url).host);
  headers.set('X-Forwarded-Proto', 'https');
  headers.set('X-Forwarded-For', '127.0.0.1');
  const init = { method: req.method, headers, redirect: 'manual' };
  if (req.method !== 'GET' && req.method !== 'HEAD') init.body = req.body;
  let upstream;
  try {
    upstream = await fetch(target.toString(), init);
  } catch {
    return reply({ error: 'omniroute unreachable' }, 503);
  }
  // Transient upstream failures must not mutate the shared registration.
  // An outdated request could otherwise erase the current owner's new route.
  // Preserve original application errors (including its 503 diagnostics).
  if (upstream.status === 502 || upstream.status === 504 ||
      (upstream.status >= 520 && upstream.status <= 530)) {
    return reply({ error: 'omniroute offline' }, 503);
  }
  if (isLogin && (upstream.status === 401 || upstream.status === 403)) await noteFail(env, ip);
  return upstream;
}

export default {
  async fetch(req, env) {
    try {
      const { pathname } = new URL(req.url);
      if (pathname === '/health') {
        await env.DB.prepare('SELECT id FROM nodes LIMIT 1').first();
        return reply({ ok: true, omni: !!(await activeOmni(env)) });
      }
      if (pathname === '/state') {
        const row = await env.DB.prepare('SELECT omni_url,heartbeat FROM nodes WHERE id=1').first();
        const live = !!row?.omni_url && now() - row.heartbeat < nodeStale;
        return reply({ ok: true, online: live, age: row ? now() - row.heartbeat : null });
      }
      if (pathname === '/v1' || pathname.startsWith('/v1/')) {
        return reply({ error: 'the inference API is not exposed; use it over loopback' }, 403);
      }
      return await proxy(req, env);
    } catch {
      return reply({ error: 'unavailable' }, 503);
    }
  },
};
