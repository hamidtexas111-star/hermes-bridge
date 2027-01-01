#!/usr/bin/env python3
"""Rebase only same-profile frozen credential homes after the verified host migration.

Runs with the gateway stopped, on the newly recovered authoritative local copy.
Does not alter identity/lineage, secret values, fingerprints or endpoint binding.
The gateway still validates every credential before use.
"""
import collections
import json
import pathlib
import sqlite3
import sys

PREFIX = 'profile-config-v1:'
RECEIPT = 'gateway.local_policy.v1:'

def rebase(root):
    root = pathlib.Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError('invalid restored profile root')
    homes = [root]
    profiles = root / 'profiles'
    if profiles.is_dir() and not profiles.is_symlink():
        homes += sorted(p for p in profiles.iterdir() if p.is_dir() and not p.is_symlink())
    total = collections.Counter()
    for home in homes:
        name = 'default' if home == root else home.name
        target = '/opt/data' if home == root else '/opt/data/profiles/' + name
        path = home / 'state.db'
        if not path.is_file() or path.is_symlink():
            continue
        with sqlite3.connect(path, timeout=30) as db:
            cols = {r[1] for r in db.execute('pragma table_info(sessions)')}
            meta = {r[1] for r in db.execute('pragma table_info(state_meta)')}
            if not {'id', 'profile_name'} <= cols or not {'key','value'} <= meta:
                total['unsupported_schema'] += 1
                continue
            db.execute('BEGIN IMMEDIATE')
            rows = db.execute("select key,value from state_meta where key like 'gateway.local_policy.v1:%'").fetchall()
            changed = 0
            for key, value in rows:
                total['receipts'] += 1
                try:
                    receipt = json.loads(value)
                    policy = receipt['policy']
                    ref = policy.get('config_secret_ref')
                    if not isinstance(ref, str) or not ref.startswith(PREFIX):
                        continue
                    data = json.loads(ref[len(PREFIX):])
                    if not isinstance(data, dict):
                        total['unsupported_reference'] += 1
                        continue
                    old = data.get('home')
                    if old == target and data.get('profile') == target:
                        continue
                    if not isinstance(old, str) or data.get('profile') != old:
                        total['unverified_scope'] += 1
                        continue
                    pp = pathlib.PurePosixPath(old)
                    same = pp.is_absolute() and '..' not in pp.parts and (
                        (home == root and pp.name == '.hermes') or
                        (home != root and pp.parts[-3:] == ('.hermes', 'profiles', name))
                    )
                    if not same:
                        total['unverified_scope'] += 1
                        continue
                    sid = key[len(RECEIPT):]
                    owner = db.execute('select profile_name from sessions where id=?', (sid,)).fetchone()
                    if owner != (name,) or receipt.get('session_id') != sid:
                        total['unverified_owner'] += 1
                        continue
                    # Keep every other field EXACTLY as recovered.
                    data['home'] = target
                    data['profile'] = target
                    policy['config_secret_ref'] = PREFIX + json.dumps(data, sort_keys=True, separators=(',', ':'))
                    encoded = json.dumps(receipt, separators=(',', ':'))
                except (KeyError, ValueError, TypeError, AttributeError):
                    total['unsupported_reference'] += 1
                    continue
                cur = db.execute('update state_meta set value=? where key=? and value=?', (encoded, key, value))
                if cur.rowcount != 1:
                    raise RuntimeError('credential reference concurrent modification')
                changed += 1
            if changed and db.execute('pragma quick_check').fetchone() != ('ok',):
                raise RuntimeError('profile database integrity check failed')
            total['rebound'] += changed
    return dict(total)

if __name__ == '__main__':
    # Report only aggregate counts; no user data, credentials, names or session IDs.
    print('Restored session credential scope:', json.dumps(rebase(sys.argv[1]), sort_keys=True))
