// Listing photo job for seanandbarb.com.
//
// Copies the photos of every home on the seanandbarb.com home search from MLS Grid, shrinks each one
// to 1024 pixels on its longest side as WebP, and keeps it in Cloudflare R2, where the site shows it
// from photos.seanandbarb.com. When a home leaves the search, its photos are deleted.
//
// This repo holds only this job. The site, its listing data and its leads live elsewhere.
// Run logs print counts only: never a listing, an address, a link or a key.
//
// MLS Grid rules followed (MLS Grid v2 best practices):
//  - one call at a time, about one a second, and well under 7,200 calls an hour and 40,000 a day
//    (each photo download is counted as a call to be safe)
//  - a photo link is used once, right after it is received, and never stored or shown
//  - a changed photo gets a new MediaKey, so only new keys are downloaded and missing ones deleted
//  - the job pauses while the site's own listing sync is running
//
// Secrets: MLSGRID_TOKEN, CF_API_TOKEN (D1 edit), R2_KEY_ID, R2_SECRET (R2 object read and write on sb-photos).
// Without the secrets the run ends quietly.

import crypto from 'node:crypto';
import sharp from 'sharp';
import { AwsClient } from 'aws4fetch';

const E = process.env;
const ACCOUNT = E.CF_ACCOUNT_ID || '48c14d822f17db9187c7cfb24aafbe02'; // ids, not secrets; the tokens are the secrets
const DB = E.IDX_DB_ID || '7a32fe3b-84ca-4807-add3-cb4658613550';
const MLS_TOKEN = E.MLSGRID_TOKEN || '';
const CF_TOKEN = E.CF_API_TOKEN || '';
const BUCKET = 'sb-photos';
const PUBLIC = 'https://photos.seanandbarb.com/';
const MLS = 'https://api.mlsgrid.com/v2/Property';
const OSN = 'mfrmls';
const GAP_MS = 1000;
const CALL_CAP = Number(E.PHOTO_CALL_CAP || 1100);
const BUDGET_MS = Number(E.PHOTO_BUDGET_MIN || 36) * 60000;
const MAX_PHOTOS = 60;
const T0 = Date.now();
const SECRETS = [MLS_TOKEN, CF_TOKEN, E.R2_KEY_ID, E.R2_SECRET].filter((x) => x && x.length > 3);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (s) => console.log(s);
// Errors are reduced to a short reason with no links, ids or keys in them.
function safe(e){
  let s = String((e && e.message) || e || 'error');
  for (const k of SECRETS) s = s.split(k).join('***');
  return s.replace(/https?:\/\/\S+/g, '<link>').replace(/[A-Z]{2,4}\d{5,}/g, '<id>').slice(0, 120);
}
const timeLeft = () => BUDGET_MS - (Date.now() - T0);

// ── Cloudflare D1 ──────────────────────────────────────────────────────────
async function d1(batch){
  const url = 'https://api.cloudflare.com/client/v4/accounts/' + ACCOUNT + '/d1/database/' + DB + '/query';
  for (let attempt = 1; ; attempt++){
    const r = await fetch(url, { method: 'POST', headers: { 'Authorization': 'Bearer ' + CF_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(Array.isArray(batch) ? { batch } : batch) });
    const j = await r.json().catch(() => ({}));
    if (r.ok && j.success !== false) return j.result || [];
    if (attempt >= 4 || r.status === 400 || r.status === 401 || r.status === 403) throw new Error('D1 HTTP ' + r.status);
    await sleep(2000 * attempt);
  }
}
async function rows(sql){ const res = await d1({ sql }); return (res[0] && res[0].results) || []; }
function lit(v){
  if (v === null || v === undefined) return 'NULL';
  if (typeof v === 'number') return Number.isFinite(v) ? String(v) : 'NULL';
  return "'" + String(v).replace(/'/g, "''") + "'";
}

// ── R2 through its S3 endpoint ─────────────────────────────────────────────
let r2, R2;
async function r2Do(method, key, body){
  for (let attempt = 1; ; attempt++){
    const headers = method === 'PUT' ? { 'Content-Type': 'image/webp', 'Cache-Control': 'public, max-age=31536000, immutable' } : {};
    const r = await r2.fetch(R2 + '/' + key, { method, body, headers });
    if (r.ok || (method === 'DELETE' && r.status === 404)) return r;
    if (attempt >= 3 || r.status === 401 || r.status === 403) throw new Error('R2 ' + method + ' HTTP ' + r.status);
    await sleep(1500 * attempt);
  }
}
async function r2List(prefix, delimiter){
  const out = { keys: [], prefixes: [] };
  let token = null;
  do {
    const u = R2 + '?list-type=2' + (prefix ? '&prefix=' + encodeURIComponent(prefix) : '') + (delimiter ? '&delimiter=' + encodeURIComponent(delimiter) : '') + (token ? '&continuation-token=' + encodeURIComponent(token) : '');
    const r = await r2.fetch(u);
    if (!r.ok) throw new Error('R2 list HTTP ' + r.status);
    const x = await r.text();
    for (const m of x.matchAll(/<Contents>[\s\S]*?<Key>([^<]+)<\/Key>/g)) out.keys.push(m[1]);
    for (const m of x.matchAll(/<CommonPrefixes>\s*<Prefix>([^<]+)<\/Prefix>/g)) out.prefixes.push(m[1]);
    const t = x.match(/<NextContinuationToken>([^<]+)<\/NextContinuationToken>/);
    token = /<IsTruncated>true<\/IsTruncated>/.test(x) && t ? t[1] : null;
  } while (token);
  return out;
}

// ── MLS Grid, one call at a time ───────────────────────────────────────────
let calls = 0, lastCall = 0;
class Stop extends Error {}
async function pace(){
  if (calls >= CALL_CAP) throw new Stop('call cap reached');
  const wait = lastCall + GAP_MS - Date.now();
  if (wait > 0) await sleep(wait);
  lastCall = Date.now(); calls++;
}
async function mlsQuery(ids){
  await pace();
  const filter = "OriginatingSystemName eq '" + OSN + "' and ListingId in (" + ids.map((x) => lit(x)).join(',') + ')';
  const u = MLS + '?$filter=' + encodeURIComponent(filter) + '&$expand=Media&$top=1000';
  const r = await fetch(u, { headers: { 'Authorization': 'Bearer ' + MLS_TOKEN, 'Accept-Encoding': 'gzip, deflate' } });
  if (r.status === 429) throw new Stop('MLS Grid asked to slow down');
  if (!r.ok) throw new Error('MLS Grid HTTP ' + r.status);
  return (await r.json()).value || [];
}
async function download(url){
  await pace();
  const r = await fetch(url);
  if (r.status === 429) throw new Stop('photo server asked to slow down');
  if (!r.ok) throw new Error('photo HTTP ' + r.status);
  return Buffer.from(await r.arrayBuffer());
}

// ── Pausing for the site's sync ────────────────────────────────────────────
async function syncBusy(){
  const r = (await rows("SELECT v FROM sync_state WHERE k = 'sync_busy'"))[0];
  return !!(r && Date.now() - Date.parse(r.v) < 40 * 60000);
}
async function heartbeat(){
  if (await syncBusy()){
    await d1([{ sql: "DELETE FROM sync_state WHERE k = 'photo_busy'" }]);
    log('the listing sync is running, waiting');
    while (await syncBusy()){ if (timeLeft() < 120000) throw new Stop('time used while waiting for the sync'); await sleep(60000); }
  }
  await d1([{ sql: "INSERT OR REPLACE INTO sync_state (k, v) VALUES ('photo_busy', " + lit(new Date().toISOString()) + ')' }]);
}

const hashOf = (mediaKey) => crypto.createHash('sha1').update(String(mediaKey)).digest('hex').slice(0, 12);
const n = { homes: 0, partial: 0, stored: 0, kept: 0, deleted: 0, failed: 0, gone: 0, swept: 0 };

// One home: download the new photos, keep the ones already hosted, delete the ones that left.
async function doHome(cand, rec, prevKeys){
  const prev = new Set(prevKeys);
  const media = (rec.Media || []).filter((m) => m.MediaKey && m.MediaURL && (!m.MediaCategory || /photo/i.test(m.MediaCategory)))
    .sort((a, b) => (a.Order ?? 999) - (b.Order ?? 999)).slice(0, MAX_PHOTOS);
  const done = [];
  let complete = true, sinceBeat = 0;
  for (const m of media){
    const h = hashOf(m.MediaKey);
    if (prev.has(h)){ done.push(h); n.kept++; continue; }
    if (timeLeft() < 60000 || calls >= CALL_CAP){ complete = false; break; }
    if (++sinceBeat % 10 === 0) await heartbeat();
    try {
      const raw = await download(m.MediaURL);
      const img = await sharp(raw, { failOn: 'none' }).rotate().resize({ width: 1024, height: 1024, fit: 'inside', withoutEnlargement: true }).webp({ quality: 72 }).toBuffer();
      await r2Do('PUT', cand.listing_key + '/' + h + '.webp', img);
      done.push(h); n.stored++;
    } catch (e){
      if (e instanceof Stop){ complete = false; await save(cand, done, prev, false); throw e; }
      n.failed++; complete = false;
    }
  }
  await save(cand, done, prev, complete);
  if (complete) n.homes++; else n.partial++;
}
async function save(cand, done, prev, complete){
  const keep = new Set(done);
  for (const h of prev) if (!keep.has(h)){ await r2Do('DELETE', cand.listing_key + '/' + h + '.webp').catch(() => {}); n.deleted++; }
  const urls = done.map((h) => PUBLIC + cand.listing_key + '/' + h + '.webp');
  await d1([
    { sql: 'UPDATE listings SET photos = ' + lit(JSON.stringify(urls)) + ', photo_count = ' + urls.length + ' WHERE listing_key = ' + lit(cand.listing_key) },
    { sql: 'INSERT OR REPLACE INTO photo_state (listing_key, keys, mod_ts, at) VALUES (' + lit(cand.listing_key) + ',' + lit(JSON.stringify(done)) + ',' + lit(complete ? (cand.mod_ts || '') : null) + ',' + lit(new Date().toISOString()) + ')' }
  ]);
}

// Homes that left the search: delete their photos, then forget them.
async function removeGone(){
  const gone = await rows('SELECT p.listing_key, p.keys FROM photo_state p LEFT JOIN listings l ON l.listing_key = p.listing_key WHERE l.listing_key IS NULL LIMIT 400');
  for (const g of gone){
    let keys = []; try { keys = JSON.parse(g.keys || '[]'); } catch (e){}
    for (const h of keys){ await r2Do('DELETE', g.listing_key + '/' + h + '.webp').catch(() => {}); n.deleted++; }
    await d1([{ sql: 'DELETE FROM photo_state WHERE listing_key = ' + lit(g.listing_key) }]);
    n.gone++;
  }
}
// Once a day: any folder in the bucket with no home behind it is deleted, in case a run stopped halfway.
async function sweep(){
  const last = (await rows("SELECT v FROM sync_state WHERE k = 'photo_sweep'"))[0];
  if (last && Date.now() - Date.parse(last.v) < 23 * 3600000) return;
  const live = new Set((await rows('SELECT listing_key FROM listings')).map((r) => r.listing_key));
  const tracked = new Set((await rows('SELECT listing_key FROM photo_state')).map((r) => r.listing_key));
  const { prefixes } = await r2List('', '/');
  for (const p of prefixes){
    const key = p.replace(/\/$/, '');
    if (live.has(key) || tracked.has(key)) continue;
    const { keys } = await r2List(p, '');
    for (const k of keys){ await r2Do('DELETE', k).catch(() => {}); n.deleted++; }
    n.swept++;
  }
  await d1([{ sql: "INSERT OR REPLACE INTO sync_state (k, v) VALUES ('photo_sweep', " + lit(new Date().toISOString()) + ')' }]);
}

async function main(){
  if (!MLS_TOKEN || !CF_TOKEN || !E.R2_KEY_ID || !E.R2_SECRET || !ACCOUNT || !DB){ log('The keys are not all set yet, so there is nothing to do.'); return; }
  r2 = new AwsClient({ accessKeyId: E.R2_KEY_ID, secretAccessKey: E.R2_SECRET, service: 's3', region: 'auto' });
  R2 = 'https://' + ACCOUNT + '.r2.cloudflarestorage.com/' + BUCKET;
  await d1([{ sql: 'CREATE TABLE IF NOT EXISTS photo_state (listing_key TEXT PRIMARY KEY, keys TEXT, mod_ts TEXT, at TEXT)' }]);
  let stopped = '';
  try {
    await removeGone();
    await sweep();
    const skip = new Set();
    while (timeLeft() > 90000 && calls < CALL_CAP){
      await heartbeat();
      // Order, Sean's picks Dec 18: Premier Sotheby's homes over $800K in the 4 home page cities first (home page cards), then homes listed in the last 3 days first, then $500K and up, then the rest, newest first in each.
      // A home is due when it has no photos yet or changed since its photos were copied.
      const not = skip.size ? ' AND l.listing_key NOT IN (' + [...skip].map(lit).join(',') + ')' : '';
      const cands = await rows('SELECT l.listing_key, l.listing_id, l.mod_ts, p.keys FROM listings l LEFT JOIN photo_state p ON p.listing_key = l.listing_key'
        + " WHERE (p.listing_key IS NULL OR p.mod_ts IS NULL OR p.mod_ts != COALESCE(l.mod_ts, ''))" + not + " ORDER BY CASE WHEN l.status = 'Active' AND l.price > 800000 AND UPPER(l.city) IN ('WINTER GARDEN', 'ORLANDO', 'WINDERMERE', 'WINTER PARK') AND UPPER(l.office_name) LIKE '%PREMIER SOTHEBY%' THEN 0 WHEN l.list_date >= date('now', '-3 day') THEN 1 WHEN l.price >= 500000 THEN 2 ELSE 3 END, l.list_date DESC LIMIT 25");
      if (!cands.length) break;
      cands.forEach((c) => skip.add(c.listing_key));
      const recs = await mlsQuery(cands.map((c) => c.listing_id));
      const byKey = new Map(recs.map((r) => [r.ListingKey, r]));
      for (const c of cands){
        let prev = []; try { prev = JSON.parse(c.keys || '[]'); } catch (e){}
        const rec = byKey.get(c.listing_key);
        if (!rec || rec.MlgCanView === false){ continue; } // the listing sync removes it; nothing to copy
        await doHome(c, rec, prev);
        if (timeLeft() < 60000 || calls >= CALL_CAP) break;
      }
    }
  } catch (e){
    if (e instanceof Stop) stopped = e.message; else throw e;
  } finally {
    await d1([{ sql: "DELETE FROM sync_state WHERE k = 'photo_busy'" }]).catch(() => {});
    // The search page's photo comes from a snapshot the listing sync writes; ask it to rewrite.
    if (n.homes || n.partial || n.gone) await d1([{ sql: "DELETE FROM sync_state WHERE k = 'snap_ok'" }]).catch(() => {});
  }
  const left = (await rows("SELECT COUNT(*) AS c FROM listings l LEFT JOIN photo_state p ON p.listing_key = l.listing_key WHERE p.listing_key IS NULL OR p.mod_ts IS NULL OR p.mod_ts != COALESCE(l.mod_ts, '')"))[0];
  log('homes finished ' + n.homes + ', homes part done ' + n.partial + ', photos stored ' + n.stored + ', photos kept ' + n.kept + ', photos deleted ' + n.deleted
    + ', photos failed ' + n.failed + ', homes gone ' + n.gone + ', folders swept ' + n.swept + ', MLS Grid calls ' + calls + ', homes still to do ' + (left ? left.c : '?')
    + (stopped ? ', stopped early: ' + stopped : ''));
}

main().catch((e) => { console.error('photo job stopped: ' + safe(e)); process.exit(1); });
