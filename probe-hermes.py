"""Run inside the offline integration container against synthetic data only."""
import json
import os
from pathlib import Path
import sys
import time
from urllib import error, request

origin = "http://127.0.0.1:9120"
key = os.environ["HERMES_DASHBOARD_SESSION_TOKEN"]
phase = sys.argv[1]
folder = Path('/opt/data')
marker = "تست بازیابی حافظه"
files = {
    "memories/MEMORY.md": marker,
    "memories/USER.md": "Synthetic preferences",
    "skills/recovery-probe/SKILL.md": "---\nname: recovery-probe\ndescription: Test fixture\n---\nHello",
    "workspace/probe.txt": "sample file",
}
sid = 'bridge-ci-restore-001'


def get(path, token=None):
    headers = {"Authorization": "Bearer " + token} if token else {}
    req = request.Request(origin + path, headers=headers)
    try:
        with request.urlopen(req, timeout=4) as r:
            assert r.geturl().startswith(origin + "/")
            return r.status, r.read(2_000_000)
    except error.HTTPError as ex:
        return ex.code, ex.read(5000)


for _ in range(60):
    try:
        code, data = get('/api/status')
        if code == 200 and 'auth_required' in json.loads(data):
            break
    except (OSError, ValueError):
        pass
    time.sleep(2)
else:
    raise SystemExit("Webapp did not become ready in isolation")
status = json.loads(data)
assert status['auth_required'] is True, "sign-in gate not active"
assert 'session-token' in status['auth_providers'], "token provider missing"
for bad in (None, 'invalid-test-only'):
    code, body = get('/api/auth/me', bad)
    assert code in (401, 403) or (code == 200 and json.loads(body).get("authenticated") is False), ('auth rejection', code)
assert get('/api/auth/me', key)[0] == 200, 'valid test credential rejected'
code, html = get('/', key)
assert code == 200 and b'<html' in html.lower(), ('Webapp', code)
print(phase, 'Webapp, authentication gate and status API passed', flush=True)
sys.path.insert(0, '/opt/hermes')
from hermes_state import SessionDB
db = SessionDB()
try:
    if phase == 'seed':
        db.create_session(sid, 'cli')
        db.append_message(sid, 'user', marker)
        db.append_message(sid, 'assistant', 'Persisted answer')
        for rel, text in files.items():
            dest = folder / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(text, encoding='utf-8')
    assert db.get_session(sid), "missing session"
    messages = db.get_messages(sid)
    assert [m['content'] for m in messages] == [marker, 'Persisted answer'], "message mismatch"
    for rel, text in files.items():
        assert (folder / rel).read_text(encoding='utf-8') == text, rel
    assert '9120' in (folder / 'config.yaml').read_text()
finally:
    db.close()
print(phase, 'session, exact messages, config, memories, skill and workspace passed', flush=True)
