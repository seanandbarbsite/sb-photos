// Shared MLS Grid budget for seanandbarb.com.
//
// The listing feed (site repo, .github/sb/idx/sync.mjs) and the photo backfill (sb-photos, photos.mjs)
// use the same MLS Grid token, so they share one budget. Both record every MLS Grid request and every
// byte they download in the D1 table mls_budget, in 10 minute slots. The last hour and the last day are
// read from those slots, so a restart or a second runner can't lose count.
//
// MLS Grid's own limits (Developer Starter collection, Nov 2026): 2 requests a second, 7,200 requests and
// 4 GB an hour, 40,000 requests and 60 GB a day. Going over suspends the token. The settings below stay
// under those, and each one can be changed without a code change (see limits()).
//
// The same file is kept in both repos. Change both together.

const SLOT_MS = 600000; // 10 minutes
const HOUR_SLOTS = 7;   // current slot plus the 6 before it: always covers a full 60 minutes
const DAY_SLOTS = 145;  // current slot plus the 144 before it: always covers a full 24 hours
const GB = 1e9;

// Settings. Each can be set as an environment variable (in GitHub: Settings, Secrets and variables,
// Actions, Variables). When MLS Grid grants a grace period with higher limits, raise these.
export function limits(env = process.env){
  const num = (k, d) => { const v = Number(env[k]); return Number.isFinite(v) && v > 0 ? v : d; };
  return {
    perSec: num('MLS_REQ_PER_SEC', 1.8),
    hourReqs: num('MLS_HOUR_REQS', 6800),
    hourBytes: num('MLS_HOUR_GB', 3.6) * GB,
    dayReqs: num('MLS_DAY_REQS', 36000),
    dayBytes: num('MLS_DAY_GB', 55) * GB,
    // Held back for the listing feed, which always comes first. The backfill only uses what's left.
    feedHourReqs: num('MLS_FEED_HOUR_REQS', 600),
    feedHourBytes: num('MLS_FEED_HOUR_GB', 0.3) * GB,
    feedDayReqs: num('MLS_FEED_DAY_REQS', 2000),
    feedDayBytes: num('MLS_FEED_DAY_GB', 2) * GB
  };
}

export const slotNow = () => Math.floor(Date.now() / SLOT_MS);

export function makeBudget(d1, rows){
  let pendReqs = 0, pendBytes = 0, lastFlush = Date.now();
  let seen = { hourReqs: 0, hourBytes: 0, dayReqs: 0, dayBytes: 0 };
  const total = { reqs: 0, bytes: 0 };

  async function ensure(){
    await d1([{ sql: 'CREATE TABLE IF NOT EXISTS mls_budget (slot INTEGER PRIMARY KEY, reqs INTEGER NOT NULL DEFAULT 0, bytes INTEGER NOT NULL DEFAULT 0)' }]);
  }
  // Write what was used since the last flush, then read the last hour and day back.
  async function flush(){
    const s = slotNow();
    const stmts = [];
    if (pendReqs || pendBytes) stmts.push({ sql: 'INSERT INTO mls_budget (slot, reqs, bytes) VALUES (' + s + ',' + pendReqs + ',' + Math.round(pendBytes) + ') ON CONFLICT(slot) DO UPDATE SET reqs = reqs + excluded.reqs, bytes = bytes + excluded.bytes' });
    stmts.push({ sql: 'DELETE FROM mls_budget WHERE slot < ' + (s - DAY_SLOTS - 6) });
    await d1(stmts);
    pendReqs = 0; pendBytes = 0; lastFlush = Date.now();
    const r = (await rows('SELECT COALESCE(SUM(CASE WHEN slot >= ' + (s - HOUR_SLOTS + 1) + ' THEN reqs END), 0) AS hr, COALESCE(SUM(CASE WHEN slot >= ' + (s - HOUR_SLOTS + 1) + ' THEN bytes END), 0) AS hb, COALESCE(SUM(reqs), 0) AS dr, COALESCE(SUM(bytes), 0) AS db FROM mls_budget WHERE slot >= ' + (s - DAY_SLOTS + 1)))[0] || {};
    seen = { hourReqs: +r.hr || 0, hourBytes: +r.hb || 0, dayReqs: +r.dr || 0, dayBytes: +r.db || 0 };
    return seen;
  }
  // Count one request and its bytes. Flushes to D1 every 20 requests or 15 seconds.
  async function add(bytes){
    pendReqs++; pendBytes += bytes || 0; total.reqs++; total.bytes += bytes || 0;
    if (pendReqs >= 20 || Date.now() - lastFlush > 15000) await flush();
  }
  // Used so far, including what isn't flushed yet.
  function used(){ return { hourReqs: seen.hourReqs + pendReqs, hourBytes: seen.hourBytes + pendBytes, dayReqs: seen.dayReqs + pendReqs, dayBytes: seen.dayBytes + pendBytes }; }
  return { ensure, flush, add, used, total };
}

// How much the backfill may still use right now. The feed's share is held back first.
// The backfill aims at an even pace across the day, so the feed never finds the budget spent;
// after a quiet spell it may catch up, but never past the hourly limits.
export function backfillRoom(L, u){
  const hourReqCap = L.hourReqs - L.feedHourReqs, hourByteCap = L.hourBytes - L.feedHourBytes;
  const dayReqCap = L.dayReqs - L.feedDayReqs, dayByteCap = L.dayBytes - L.feedDayBytes;
  const dayReqLeft = dayReqCap - u.dayReqs, dayByteLeft = dayByteCap - u.dayBytes;
  const hourReqTarget = Math.min(hourReqCap, Math.max(dayReqCap / 24, dayReqLeft / 12));
  const hourByteTarget = Math.min(hourByteCap, Math.max(dayByteCap / 24, dayByteLeft / 12));
  return {
    reqs: Math.min(hourReqTarget - u.hourReqs, dayReqLeft),
    bytes: Math.min(hourByteTarget - u.hourBytes, dayByteLeft)
  };
}
