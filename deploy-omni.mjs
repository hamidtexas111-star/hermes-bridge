// Deploys the OmniRoute dashboard front door as a second Worker on the same D1.
// Usage: CLOUDFLARE_ACCOUNT_ID=… CLOUDFLARE_API_TOKEN=… DB_ID=… node deploy-omni.mjs
import {readFileSync, writeFileSync, rmSync} from 'node:fs';
import {execFileSync} from 'node:child_process';

const {CLOUDFLARE_ACCOUNT_ID: account, CLOUDFLARE_API_TOKEN: api, DB_ID: db,
  DB_NAME: dbName = 'hermes-bridge-1518610599-db', OMNI_WORKER_NAME: name = 'hermes-omni'} = process.env;
const dry = process.argv.includes('--dry-run');
if (!dry && (!/^[a-f0-9]{32}$/i.test(account || '') || !api || !/^[0-9a-f-]{36}$/i.test(db || ''))) {
  throw Error('Check account, token and DB_ID.');
}
const file = `wrangler-omni-${crypto.randomUUID()}.local.json`;
const config = {
  name,
  main: 'omni.mjs',
  compatibility_date: '2026-06-01',
  workers_dev: true,
  preview_urls: false,
  observability: {enabled: true, head_sampling_rate: 1},
  d1_databases: [{binding: 'DB', database_name: dbName, database_id: db}],
};
try {
  writeFileSync(file, JSON.stringify(config), {flag: 'wx'});
  execFileSync(process.execPath,
    ['node_modules/wrangler/bin/wrangler.js', 'deploy', '--config', file, ...(dry ? ['--dry-run'] : [])],
    {stdio: 'inherit'});
} finally {
  rmSync(file, {force: true});
}
