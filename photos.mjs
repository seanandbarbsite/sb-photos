// Listing photo job for seanandbarb.com.
//
// Copies the photos of every home on the seanandbarb.com home search from MLS Grid, shrinks each one
// to 1024 pixels on its longest side as WebP, and keeps it in Cloudflare R2, where the site shows it
// from photos.seanandbarb.com. When a home leaves the search, its photos are deleted.
//
// This repo holds only this job. The site, its listing data and its leads live elsewhere.
// Run logs print counts only: never a listing, an address, a link or a key.
//
// MLS Grid rules followed (MLS Grid v2 best practices, Developer Starter collection, Nov 2026):
//  - one request at a time, in order, never in parallel, under the per second limit in budget.mjs
//  - every request and every downloaded byte, photos included, is counted in one budget in D1 that the
//    listing feed shares; the feed always comes first and the backfill uses what's left (budget.mjs)
//  - a photo link is used once, right after it is received, within the hour, and never stored or shown
//  - a changed photo gets a new MediaKey, so only new keys are downloaded and missing ones deleted
//  - on a 429 the job waits as asked, and stops after 3 in a row until someone clears photo_halt
//  - the job pauses while the site's own listing sync is running
//
// Photo source. Today photos are copied to R2. When MLS Grid's photo CDN is turned on for this account,
// CDN links may be stored and shown directly and the copying stops. That switch goes where PHOTO_SOURCE
// is read in main(); it is not built yet.
//
// Secrets: MLSGRID_TOKEN, CF_API_TOKEN (D1 edit), R2_KEY_ID, R2_SECRET (R2 object read and write on sb-photos).
// Without the secrets the run ends quietly.

import crypto from 'node:crypto';
import sharp from 'sharp';
import { AwsClient } from 'aws4fetch';
import { limits, makeBudget, backfillRoom } from './budget.mjs';

const E = process.env;
const ACCOUNT = E.CF_ACCOUNT_ID || '48c14d822f17db9187c7cfb24aafbe02'; // ids, not secrets; the tokens are the secrets
const DB = E.IDX_DB_ID || '7a32fe3b-84ca-4807-add3-cb4658613550';
const MLS_TOKEN = E.MLSGRID_TOKEN || '';
const CF_TOKEN = E.CF_API_TOKEN || '';
const BUCKET = 'sb-photos';
const PUBLIC = 'https://photos.seanandbarb.com/';
const MLS = 'https://api.mlsgrid.com/v2/Property';
const OSN = 'mfrmls';
const L = limits(E);
const GAP_MS = Math.ceil(1000 / L.perSec);
const CALL_CAP = Number(E.PHOTO_CALL_CAP || 1e9);          // optional cap per run, for tests
const BUDGET_MS = Number(E.PHOTO_BUDGET_MIN || 330) * 60000; // a run lasts up to 5.5 hours, then the next one starts
const HOMES_LIMIT = Number(E.PHOTO_HOMES_LIMIT || 0);       // dry run: stop after this many homes
const LINK_MAX_MS = 50 * 60000;                             // MLS Grid photo links expire an hour after the query
const MAX_PHOTOS = Number(E.PHOTO_MAX || 100);       // photos kept per home (Sean, Dec 20: 100)
const POOL = 4;                                             // photos shrunk and saved to R2 at once (not MLS Grid calls)
const LISTINGS_DB = 'd84bf85f-215a-45e3-9e78-bbc483e0011a'; // sb-listings, for the bridge_events alert
const PHOTO_SOURCE = E.PHOTO_SOURCE || 'copy';
// Priority run: only these listing ids, ahead of the queue. The running backfill is paused for it the same
// way the listing feed pauses it (sync_busy), so MLS Grid still gets one request at a time.
const ONLY = String(E.PHOTO_ONLY_IDS || '').split(/[\s,]+/).filter((x) => /^[A-Z0-9]{4,20}$/.test(x)).slice(0, 25);              // 'copy' today; 'cdn' reserved for MLS Grid's photo CDN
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
async function d1(batch, db = DB){
  const url = 'https://api.cloudflare.com/client/v4/accounts/' + ACCOUNT + '/d1/database/' + db + '/query';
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
let calls = 0, lastCall = 0, in429 = 0, avgPhoto = 1.5e6, photoBytes = 0, photoCount = 0;
const budget = makeBudget(d1, rows);
class Stop extends Error {}
// Wait for our turn: the listing feed first (heartbeat), then room in the shared budget, then the per second gap.
let lastBeat = 0;
async function pace(expectBytes){
  if (calls >= CALL_CAP) throw new Stop('call cap reached');
  for (;;){
    if (Date.now() - lastBeat > 10000) await heartbeat();
    if (ONLY.length){ const u = budget.used(); if (u.hourReqs < L.hourReqs && u.hourBytes + expectBytes < L.hourBytes && u.dayReqs < L.dayReqs && u.dayBytes + expectBytes < L.dayBytes) break; }
    const room = backfillRoom(L, budget.used());
    if (room.reqs >= 1 && room.bytes >= expectBytes) break;
    if (timeLeft() < 120000) throw new Stop('budget for this hour or day is used, the next run carries on');
    await budget.flush();
    const again = backfillRoom(L, budget.used());
    if (again.reqs >= 1 && again.bytes >= expectBytes) break;
    log('budget used for now, waiting a minute');
    await sleep(60000);
  }
  const wait = lastCall + GAP_MS - Date.now();
  if (wait > 0) await sleep(wait);
  lastCall = Date.now(); calls++;
}
const count = (bytes) => budget.add(bytes).catch((e) => log('budget not saved yet: ' + safe(e)));
// A 429 means slow down. Wait as long as MLS Grid asks, and stop the backfill after 3 in a row.
async function on429(r){
  in429++;
  if (in429 >= 3){
    await d1([{ sql: "INSERT OR REPLACE INTO sync_state (k, v) VALUES ('photo_halt', " + lit(new Date().toISOString()) + ')' }]).catch(() => {});
    await d1([{ sql: "INSERT INTO bridge_events (at, crew, kind, summary) VALUES (" + lit(new Date().toISOString()) + ", 'Scotty', 'alert', 'Photo backfill stopped after 3 MLS Grid 429 replies in a row. Clear photo_halt to restart.')" }], LISTINGS_DB).catch((e) => log('alert not written: ' + safe(e)));
    throw new Stop('3 MLS Grid 429 replies in a row, backfill halted');
  }
  const ra = Number(r.headers.get('retry-after'));
  const waitMs = (Number.isFinite(ra) && ra > 0 ? ra * 1000 : 60000) * in429;
  if (waitMs > timeLeft() - 120000) throw new Stop('MLS Grid asked to wait longer than this run has left');
  log('MLS Grid asked to slow down, waiting ' + Math.round(waitMs / 1000) + ' s');
  await sleep(waitMs);
}
async function mlsQuery(ids){
  for (let tries = 1; ; tries++){
    await pace(5e6);
    const filter = "OriginatingSystemName eq '" + OSN + "' and ListingId in (" + ids.map((x) => lit(x)).join(',') + ')';
    const u = MLS + '?$filter=' + encodeURIComponent(filter) + '&$expand=Media&$top=1000';
    const r = await fetch(u, { headers: { 'Authorization': 'Bearer ' + MLS_TOKEN, 'Accept-Encoding': 'gzip, deflate' } });
    const text = await r.text();
    await count(Buffer.byteLength(text));
    if (r.status === 429){ await on429(r); continue; }
    if (r.status >= 500 && tries < 3){ await sleep(30000 * tries); continue; }
    if (!r.ok) throw new Error('MLS Grid HTTP ' + r.status);
    in429 = 0;
    return JSON.parse(text).value || [];
  }
}
class Expired extends Error {}
// A photo link works once. On a 429 the same link is not asked for again; the photo waits for a later query.
async function download(url, queriedAt){
  if (Date.now() - queriedAt > LINK_MAX_MS) throw new Expired('link too old');
  await pace(Math.max(avgPhoto * 1.5, 1e6));
  if (Date.now() - queriedAt > LINK_MAX_MS) throw new Expired('link too old');
  const r = await fetch(url);
  const buf = Buffer.from(await r.arrayBuffer().catch(() => new ArrayBuffer(0)));
  await count(buf.length);
  if (r.status === 429){ await on429(r); throw new Error('photo 429'); }
  if (!r.ok) throw new Error('photo HTTP ' + r.status);
  in429 = 0; photoBytes += buf.length; photoCount++; avgPhoto = photoBytes / photoCount;
  return buf;
}

// ── Pausing for the site's sync ────────────────────────────────────────────
async function syncBusy(){
  const r = (await rows("SELECT v FROM sync_state WHERE k = 'sync_busy'"))[0];
  return !!(r && Date.now() - Date.parse(r.v) < 40 * 60000);
}
async function heartbeat(){
  if (!ONLY.length && await syncBusy()){
    await d1([{ sql: "DELETE FROM sync_state WHERE k = 'photo_busy'" }]);
    log('the listing sync is running, waiting');
    while (await syncBusy()){ if (timeLeft() < 120000) throw new Stop('time used while waiting for the sync'); await sleep(60000); }
  }
  await d1([{ sql: "INSERT OR REPLACE INTO sync_state (k, v) VALUES ('photo_busy', " + lit(new Date().toISOString()) + ')' }]);
  lastBeat = Date.now();
}

const hashOf = (mediaKey) => crypto.createHash('sha1').update(String(mediaKey)).digest('hex').slice(0, 12);
const n = { homes: 0, partial: 0, stored: 0, kept: 0, deleted: 0, failed: 0, gone: 0, swept: 0 };

// Shrinking and saving run beside the downloads (they are not MLS Grid calls), at most POOL at once.
const running = new Set();
async function shrinkAndSave(cand, h, raw){
  const img = await sharp(raw, { failOn: 'none' }).rotate().resize({ width: 1024, height: 1024, fit: 'inside', withoutEnlargement: true }).webp({ quality: 72 }).toBuffer();
  await r2Do('PUT', cand.listing_key + '/' + h + '.webp', img);
}
// One home: download the new photos, keep the ones already hosted, delete the ones that left.
// Returns true when every photo is in place.
async function doHome(cand, rec, prevKeys, queriedAt){
  const prev = new Set(prevKeys);
  const media = (rec.Media || []).filter((m) => m.MediaKey && m.MediaURL && (!m.MediaCategory || /photo/i.test(m.MediaCategory)))
    .sort((a, b) => (a.Order ?? 999) - (b.Order ?? 999)).slice(0, MAX_PHOTOS);
  const done = [], jobs = [];
  let complete = true, stop = null;
  try {
    for (const m of media){
      const h = hashOf(m.MediaKey);
      if (prev.has(h)){ done.push(h); n.kept++; continue; }
      if (timeLeft() < 60000 || calls >= CALL_CAP){ complete = false; break; }
      let raw;
      try { raw = await download(m.MediaURL, queriedAt); }
      catch (e){
        if (e instanceof Stop) throw e;
        complete = false;
        if (e instanceof Expired) break;
        n.failed++; continue;
      }
      while (running.size >= POOL) await Promise.race(running);
      const job = shrinkAndSave(cand, h, raw).then(() => { done.push(h); n.stored++; }, () => { n.failed++; complete = false; });
      const tracked = job.finally(() => running.delete(tracked));
      running.add(tracked); jobs.push(tracked);
    }
  } catch (e){ stop = e; complete = false; }
  finally {
    await Promise.all(jobs);
    // A home left part done keeps every hosted photo MLS Grid still lists, even ones not reached this time.
    if (!complete) for (const m of media){ const h = hashOf(m.MediaKey); if (prev.has(h) && !done.includes(h)) done.push(h); }
    const order = new Map(media.map((m, i) => [hashOf(m.MediaKey), i]));
    done.sort((a, b) => (order.get(a) ?? 999) - (order.get(b) ?? 999));
    await save(cand, done, prev, complete);
    if (complete) n.homes++; else n.partial++;
  }
  if (stop) throw stop;
  return complete;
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
  await budget.ensure();
  if (PHOTO_SOURCE !== 'copy'){ log('photo source is ' + PHOTO_SOURCE + ', which is not built yet, so nothing to copy'); return; }
  const halt = (await rows("SELECT v FROM sync_state WHERE k = 'photo_halt'"))[0];
  if (halt){ log('the backfill is halted after MLS Grid 429 replies; delete photo_halt in sync_state to restart'); return; }
  await budget.flush();
  const startUsed = budget.used();
  log('budget at start: last hour ' + startUsed.hourReqs + ' requests ' + (startUsed.hourBytes / 1e9).toFixed(2) + ' GB, last day ' + startUsed.dayReqs + ' requests ' + (startUsed.dayBytes / 1e9).toFixed(2) + ' GB');
  let stopped = '', mine = null;
  if (ONLY.length){
    // Pause the backfill like the listing feed does, and wait for it to step aside (3 minutes at most).
    mine = new Date().toISOString();
    await d1([{ sql: "INSERT OR REPLACE INTO sync_state (k, v) VALUES ('sync_busy', " + lit(mine) + ')' }]);
    for (let i = 0; i < 12; i++){
      const hb = (await rows("SELECT v FROM sync_state WHERE k = 'photo_busy'"))[0];
      if (!hb || Date.now() - Date.parse(hb.v) > 60000) break;
      await sleep(15000);
    }
    log('priority run for ' + ONLY.length + ' listing ids');
  }
  try {
    if (!ONLY.length){ await removeGone(); await sweep(); }
    const skip = new Set();
    while (timeLeft() > 90000 && calls < CALL_CAP && !(HOMES_LIMIT && n.homes + n.partial >= HOMES_LIMIT)){
      await heartbeat();
      // Order, Sean's picks Dec 18: Premier Sotheby's homes over $800K in the 4 home page cities first (home page cards), then homes listed in the last 3 days first, then $500K and up, then the rest, newest first in each.
      // A home is due when it has no photos yet or changed since its photos were copied.
      const not = (skip.size ? ' AND l.listing_key NOT IN (' + [...skip].map(lit).join(',') + ')' : '')
        + (ONLY.length ? ' AND l.listing_id IN (' + ONLY.map(lit).join(',') + ')' : '');
      const cands = await rows('SELECT l.listing_key, l.listing_id, l.mod_ts, p.keys FROM listings l LEFT JOIN photo_state p ON p.listing_key = l.listing_key'
        + " WHERE (p.listing_key IS NULL OR p.mod_ts IS NULL OR p.mod_ts != COALESCE(l.mod_ts, ''))" + not + " ORDER BY CASE WHEN l.status = 'Active' AND l.price > 800000 AND UPPER(l.city) IN ('WINTER GARDEN', 'ORLANDO', 'WINDERMERE', 'WINTER PARK') AND UPPER(l.office_name) LIKE '%PREMIER SOTHEBY%' THEN 0 WHEN l.list_date >= date('now', '-3 day') THEN 1 WHEN l.price >= 500000 THEN 2 ELSE 3 END, l.list_date DESC LIMIT 25");
      if (!cands.length) break;
      cands.forEach((c) => skip.add(c.listing_key));
      const queriedAt = Date.now();
      const recs = await mlsQuery(cands.map((c) => c.listing_id));
      const byKey = new Map(recs.map((r) => [r.ListingKey, r]));
      for (let i = 0; i < cands.length; i++){
        const c = cands[i];
        // Links from this query are close to expiring: put the homes not reached back in the queue.
        if (Date.now() - queriedAt > LINK_MAX_MS){ cands.slice(i).forEach((x) => skip.delete(x.listing_key)); break; }
        let prev = []; try { prev = JSON.parse(c.keys || '[]'); } catch (e){}
        const rec = byKey.get(c.listing_key);
        if (!rec || rec.MlgCanView === false){ continue; } // the listing sync removes it; nothing to copy
        const whole = await doHome(c, rec, prev, queriedAt);
        // A finished home is no longer due, and one cut short by old links gets fresh links next time,
        // so neither needs a skip entry (keeps the skip list short on a long run).
        if (whole || Date.now() - queriedAt > LINK_MAX_MS) skip.delete(c.listing_key);
        if (timeLeft() < 60000 || calls >= CALL_CAP) break;
        if (HOMES_LIMIT && n.homes + n.partial >= HOMES_LIMIT) break;
      }
    }
  } catch (e){
    if (e instanceof Stop) stopped = e.message; else throw e;
  } finally {
    await budget.flush().catch(() => {});
    if (mine) await d1([{ sql: "DELETE FROM sync_state WHERE k = 'sync_busy' AND v = " + lit(mine) }]).catch(() => {});
    await d1([{ sql: "DELETE FROM sync_state WHERE k = 'photo_busy'" }]).catch(() => {});
    // The search page's photo comes from a snapshot the listing sync writes; ask it to rewrite.
    if (n.homes || n.partial || n.gone) await d1([{ sql: "DELETE FROM sync_state WHERE k = 'snap_ok'" }]).catch(() => {});
  }
  const left = (await rows("SELECT COUNT(*) AS c FROM listings l LEFT JOIN photo_state p ON p.listing_key = l.listing_key WHERE p.listing_key IS NULL OR p.mod_ts IS NULL OR p.mod_ts != COALESCE(l.mod_ts, '')"))[0];
  log('homes finished ' + n.homes + ', homes part done ' + n.partial + ', photos stored ' + n.stored + ', photos kept ' + n.kept + ', photos deleted ' + n.deleted
    + ', photos failed ' + n.failed + ', homes gone ' + n.gone + ', folders swept ' + n.swept + ', MLS Grid calls ' + calls + ', homes still to do ' + (left ? left.c : '?')
    + (stopped ? ', stopped early: ' + stopped : ''));
  const mins = (Date.now() - T0) / 60000;
  log('this run: ' + budget.total.reqs + ' MLS Grid requests, ' + (budget.total.bytes / 1e9).toFixed(3) + ' GB downloaded, average photo ' + Math.round(avgPhoto / 1024) + ' KB over ' + photoCount + ' photos, ' + mins.toFixed(1) + ' minutes, ' + Math.round(n.stored / Math.max(mins, 0.1) * 60) + ' photos an hour');
  if (stopped.indexOf('halted') !== -1) process.exitCode = 2;
}

main().catch((e) => { console.error('photo job stopped: ' + safe(e)); process.exit(1); });
