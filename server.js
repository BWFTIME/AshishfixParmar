import express from 'express';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');
const DATA_DIR = path.join(__dirname, 'data');
const LOCAL_BATCHES_FILE = path.join(DATA_DIR, 'batches.json');
const LOCAL_LIBRARY_FILE = path.join(DATA_DIR, 'library.json');

const PARMAR_BATCHES_URL =
  process.env.PARMAR_BATCHES_URL ||
  process.env.VD_BATCHES_URL ||
  'https://lbhub8978.github.io/batches/parmar.json';
const LB_BACKENDS = (
  process.env.LB_BACKEND_URLS ||
  'https://lb-backend-ef81fa5a5e0c.herokuapp.com,https://lbhubackend.vercel.app'
)
  .split(',')
  .map((s) => s.trim().replace(/\/+$/, ''))
  .filter(Boolean);

const AES_KEY = Buffer.from('aXTdD4OfVKyepVZ4L7a1IzQ52YlCRBOz', 'utf8');
const AES_IV = Buffer.from('UQqz9fnyJ58Or8Qt', 'utf8');

function decryptPayload(payload) {
  if (!payload || payload.encrypted !== true || typeof payload.data !== 'string') {
    return payload;
  }
  const clean = payload.data.replace(/\s+/g, '');
  const decipher = crypto.createDecipheriv('aes-256-cbc', AES_KEY, AES_IV);
  const decrypted = Buffer.concat([
    decipher.update(Buffer.from(clean, 'base64')),
    decipher.final(),
  ]).toString('utf8');
  return JSON.parse(decrypted);
}

/* ---------- Permanent Local JSON Store ---------- */
function ensureDataDir() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

function writeJsonAtomicSync(filePath, data) {
  ensureDataDir();
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  fs.writeFileSync(tmpPath, JSON.stringify(data, null, 2), 'utf8');
  fs.renameSync(tmpPath, filePath);
}

let libraryState = { mtimeMs: -1, data: null };
function readLibrary() {
  const empty = {
    courses: {},
    folders: {},
    classes: {},
    pdfs: {},
    meta: {},
    keys: { activeDeviceId: '', verifiedKeys: {}, verifiedDevices: {} },
  };
  try {
    const stat = fs.statSync(LOCAL_LIBRARY_FILE);
    if (libraryState.data && stat.mtimeMs === libraryState.mtimeMs) {
      return libraryState.data;
    }
    const parsed = JSON.parse(fs.readFileSync(LOCAL_LIBRARY_FILE, 'utf8'));
    const rawKeys = parsed?.keys && typeof parsed.keys === 'object' ? parsed.keys : {};
    const normalized = {
      courses: parsed?.courses && typeof parsed.courses === 'object' ? parsed.courses : {},
      folders: parsed?.folders && typeof parsed.folders === 'object' ? parsed.folders : {},
      classes: parsed?.classes && typeof parsed.classes === 'object' ? parsed.classes : {},
      pdfs: parsed?.pdfs && typeof parsed.pdfs === 'object' ? parsed.pdfs : {},
      meta: parsed?.meta && typeof parsed.meta === 'object' ? parsed.meta : {},
      keys: {
        activeDeviceId: typeof rawKeys.activeDeviceId === 'string' ? rawKeys.activeDeviceId : '',
        verifiedKeys:
          rawKeys.verifiedKeys && typeof rawKeys.verifiedKeys === 'object' ? rawKeys.verifiedKeys : {},
        verifiedDevices:
          rawKeys.verifiedDevices && typeof rawKeys.verifiedDevices === 'object'
            ? rawKeys.verifiedDevices
            : {},
      },
    };
    libraryState = { mtimeMs: stat.mtimeMs, data: normalized };
    return normalized;
  } catch {
    if (!libraryState.data) {
      libraryState = { mtimeMs: -1, data: empty };
    }
    return libraryState.data;
  }
}

let saveQueue = Promise.resolve();
function mutateLibrary(mutator) {
  saveQueue = saveQueue
    .then(() => {
      const lib = readLibrary();
      mutator(lib);
      writeJsonAtomicSync(LOCAL_LIBRARY_FILE, lib);
      const stat = fs.statSync(LOCAL_LIBRARY_FILE);
      libraryState = { mtimeMs: stat.mtimeMs, data: lib };
    })
    .catch((err) => {
      console.error('Library JSON save error:', err);
    });
  return saveQueue;
}

let batchesFileState = { mtimeMs: -1, data: null };
function readBatchesFile() {
  try {
    const stat = fs.statSync(LOCAL_BATCHES_FILE);
    if (batchesFileState.data && stat.mtimeMs === batchesFileState.mtimeMs) {
      return batchesFileState.data;
    }
    const parsed = JSON.parse(fs.readFileSync(LOCAL_BATCHES_FILE, 'utf8'));
    if (Array.isArray(parsed)) {
      batchesFileState = { mtimeMs: stat.mtimeMs, data: parsed };
      return parsed;
    }
    return null;
  } catch {
    return null;
  }
}

function saveBatchesFile(rawArr) {
  if (!Array.isArray(rawArr) || !rawArr.length) return;
  try {
    writeJsonAtomicSync(LOCAL_BATCHES_FILE, rawArr);
    const stat = fs.statSync(LOCAL_BATCHES_FILE);
    batchesFileState = { mtimeMs: stat.mtimeMs, data: rawArr };
  } catch (err) {
    console.error('Batches JSON save error:', err);
  }
}

function normalizeBatchRows(rawRows) {
  const seen = new Set();
  const items = [];
  for (const row of rawRows) {
    if (!row || typeof row !== 'object') continue;
    const rawId = row.batch_id ?? row.course_id ?? row.courseid ?? row.id;
    if (rawId == null) continue;
    const id = String(rawId).trim();
    if (!id || seen.has(id)) continue;
    seen.add(id);
    const title =
      [row.batch_name, row.course_name, row.title, row.name].find(
        (v) => typeof v === 'string' && v.trim() && v.trim().toLowerCase() !== 'null'
      ) || 'Untitled Batch';
    const banner =
      [row.thumbnail, row.banner, row.course_thumbnail, row.preview_image, row.banner_image].find(
        (v) => typeof v === 'string' && /^https?:\/\//i.test(v.trim())
      ) || '';
    items.push({ id, title: title.trim(), banner: banner.trim() });
  }
  return items;
}

function extractClassMediaItem(raw) {
  const payload = raw && raw.data !== undefined ? raw.data : raw;
  const item = Array.isArray(payload) ? payload[0] : payload;
  if (!item || typeof item !== 'object') return null;
  return item;
}

function isHttpUrl(v) {
  return typeof v === 'string' && /^https?:\/\//i.test(v.trim());
}

function hasPlayableMedia(item) {
  if (!item || typeof item !== 'object') return false;
  const urlFields = [
    item.download_link,
    item.url,
    item.video_url,
    item.videoUrl,
    item.hls_url,
    item.hlsUrl,
    item.stream_url,
    item.streamUrl,
    item.playbackUrl,
    item.class_link,
    item.link,
    item.pdf_link,
    item.pdf_link2,
    item.pdfUrl,
    item.pdf_url,
    item.file_link,
    item.fileLink,
    item.file_url,
    item.fileUrl,
  ];
  if (urlFields.some(isHttpUrl)) return true;
  if (
    [item.video_id, item.youtube_id, item.yt_id].some(
      (v) => typeof v === 'string' && /^[A-Za-z0-9_-]{6,}$/.test(v.trim())
    )
  ) {
    return true;
  }
  if (Array.isArray(item.qualities) && item.qualities.some((q) => q && isHttpUrl(q.url))) return true;
  if (
    Array.isArray(item.mp4Recordings) &&
    item.mp4Recordings.some((r) => isHttpUrl(typeof r === 'string' ? r : r?.url || r?.link || r?.video_url || r?.recording_url))
  ) {
    return true;
  }
  if (
    item.download_links &&
    typeof item.download_links === 'object' &&
    !Array.isArray(item.download_links) &&
    Object.values(item.download_links).some(isHttpUrl)
  ) {
    return true;
  }
  if (Array.isArray(item.class_pdfs) && item.class_pdfs.some((p) => p && isHttpUrl(p.url))) return true;
  return false;
}

function extractPdfUrl(item) {
  if (!item || typeof item !== 'object') return '';
  const cands = [
    item.pdf_link,
    item.pdfUrl,
    item.pdf_url,
    item.file_url,
    item.fileUrl,
    item.signedUrl,
    item.downloadUrl,
    item.download_url,
    item.download_link,
    item.file_link,
    item.fileLink,
    item.url,
  ];
  for (const c of cands) {
    if (isHttpUrl(c)) return c.trim();
  }
  return '';
}

const STRIP_DEVICE_KEYS = new Set([
  'device_id',
  'deviceid',
  'x_device_id',
  'xdeviceid',
  'user_id',
  'userid',
  'session_id',
  'sessionid',
  'api_key',
  'apikey',
  'ip',
  'client_ip',
  'clientip',
  'verified_by',
  'verifiedat',
  'verified_until',
]);

function sanitizeSharedRecord(val) {
  if (Array.isArray(val)) return val.map(sanitizeSharedRecord);
  if (!val || typeof val !== 'object') return val;
  const out = {};
  for (const [k, v] of Object.entries(val)) {
    if (STRIP_DEVICE_KEYS.has(k.toLowerCase())) continue;
    out[k] = sanitizeSharedRecord(v);
  }
  return out;
}

function saveVerifiedSession(lib, { apiKey = '', deviceId = '' }) {
  if (!lib.keys || typeof lib.keys !== 'object') {
    lib.keys = { activeDeviceId: '', verifiedKeys: {}, verifiedDevices: {} };
  }
  const now = new Date().toISOString();
  if (deviceId) {
    const prev = lib.keys.verifiedDevices[deviceId] || {};
    lib.keys.verifiedDevices[deviceId] = {
      deviceId,
      apiKey: apiKey || prev.apiKey || '',
      verified: true,
      verifiedAt: prev.verifiedAt || now,
      lastUsedAt: now,
    };
    lib.keys.activeDeviceId = deviceId;
  }
  if (apiKey) {
    const prevKey = lib.keys.verifiedKeys[apiKey] || {};
    lib.keys.verifiedKeys[apiKey] = {
      apiKey,
      deviceId: deviceId || prevKey.deviceId || lib.keys.activeDeviceId || '',
      verified: true,
      verifiedAt: prevKey.verifiedAt || now,
      lastUsedAt: now,
    };
  }
}

function invalidateVerifiedDevice(lib, badDeviceId) {
  if (!lib.keys || !badDeviceId) return;
  if (lib.keys.verifiedDevices) delete lib.keys.verifiedDevices[badDeviceId];
  if (lib.keys.verifiedKeys) {
    for (const [k, entry] of Object.entries(lib.keys.verifiedKeys)) {
      if (entry && entry.deviceId === badDeviceId) delete lib.keys.verifiedKeys[k];
    }
  }
  if (lib.keys.activeDeviceId === badDeviceId) {
    const remaining = Object.keys(lib.keys.verifiedDevices || {});
    lib.keys.activeDeviceId = remaining.length ? remaining[remaining.length - 1] : '';
  }
}

async function fetchBackendWithVerifiedSession(apiPath, clientDeviceId, library) {
  const candidates = [];
  if (clientDeviceId) candidates.push(clientDeviceId);
  const savedActive = library?.keys?.activeDeviceId || '';
  if (savedActive && savedActive !== clientDeviceId) candidates.push(savedActive);
  if (!candidates.length) candidates.push('device-parmar-0000000000000000');

  let lastResp = null;
  for (const candId of candidates) {
    const resp = await fetchBackend(apiPath, {
      headers: {
        Accept: 'application/json',
        ...(candId ? { 'x-device-id': candId } : {}),
      },
    });
    lastResp = resp;
    if (resp.status === 511) {
      if (candId && library?.keys?.verifiedDevices?.[candId]) {
        await mutateLibrary((lib) => invalidateVerifiedDevice(lib, candId));
      }
      continue;
    }
    if (resp.ok && candId && !library?.keys?.verifiedDevices?.[candId]) {
      await mutateLibrary((lib) => saveVerifiedSession(lib, { deviceId: candId }));
    }
    return resp;
  }
  return lastResp;
}

async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 15000) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetch(url, { ...options, signal: ac.signal });
    const text = await res.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch {
      json = null;
    }
    return { status: res.status, ok: res.ok, json, text };
  } finally {
    clearTimeout(timer);
  }
}

async function fetchBackend(apiPath, options = {}) {
  let lastErr = null;
  let lastResp = null;
  for (const base of LB_BACKENDS) {
    try {
      const resp = await fetchJsonWithTimeout(`${base}${apiPath}`, options, 15000);
      if (resp.status !== 511 && resp.status >= 500 && resp.status < 600) {
        lastResp = resp;
        continue;
      }
      return resp;
    } catch (err) {
      lastErr = err;
    }
  }
  if (lastResp) return lastResp;
  throw lastErr || new Error('Upstream backend unreachable');
}

const app = express();
app.use(express.json({ limit: '1mb' }));

const sendIndex = (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  res.sendFile(INDEX_FILE);
};

app.get('/', sendIndex);
app.get('/index.html', sendIndex);
app.get('/health', (_req, res) => res.status(200).json({ ok: true }));
app.get('/favicon.ico', (_req, res) =>
  res.redirect(302, 'https://i.ibb.co/GfN6H9cB/IMG-20261128-091909-354.jpg')
);

// Browser Access Key Verification (per-browser lock for batches)
const RAW_ACCESS_KEYS = [
  'L2R-STUDY-Testbook 2319', 'L2R-STUDY-Testbook 2598', 'L2R-STUDY-Testbook 1581', 'L2R-STUDY-Testbook 7315', 'L2R-STUDY-Testbook 5208',
  'L2R-STUDY-Testbook 7709', 'L2R-STUDY-Testbook 1255', 'L2R-STUDY-Testbook 6922', 'L2R-STUDY-Testbook 4544', 'L2R-STUDY-Testbook 3975',
  'L2R-STUDY-Testbook 7073', 'L2R-STUDY-Testbook 3018', 'L2R-STUDY-Testbook 5109', 'L2R-STUDY-Testbook 8042', 'L2R-STUDY-Testbook 3005',
  'L2R-STUDY-Testbook 8081', 'L2R-STUDY-Testbook 1510', 'L2R-STUDY-Testbook 7751', 'L2R-STUDY-Testbook 4202', 'L2R-STUDY-Testbook 7268',
  'L2R-STUDY-Testbook 6448', 'L2R-STUDY-Testbook 3359', 'L2R-STUDY-Testbook 9405', 'L2R-STUDY-Testbook 1161', 'L2R-STUDY-Testbook 9906',
  'L2R-STUDY-Testbook 5460', 'L2R-STUDY-Testbook 8815', 'L2R-STUDY-Testbook 8423', 'L2R-STUDY-Testbook 1287', 'L2R-STUDY-Testbook 4319',
  'L2R-STUDY-Testbook 6646', 'L2R-STUDY-Testbook 5892', 'L2R-STUDY-Testbook 1195', 'L2R-STUDY-Testbook 1487', 'L2R-STUDY-Testbook 4390',
  'L2R-STUDY-Testbook 5355', 'L2R-STUDY-Testbook 6057', 'L2R-STUDY-Testbook 8402', 'L2R-STUDY-Testbook 8677', 'L2R-STUDY-Testbook 1439',
  'L2R-STUDY-Testbook 1946', 'L2R-STUDY-Testbook 3139', 'L2R-STUDY-Testbook 9409', 'L2R-STUDY-Testbook 7245', 'L2R-STUDY-Testbook 9642',
  'L2R-STUDY-Testbook 1374', 'L2R-STUDY-Testbook 4363', 'L2R-STUDY-Testbook 6650', 'L2R-STUDY-Testbook 2234', 'L2R-STUDY-Testbook 9618',
  'L2R-STUDY-Testbook 9736', 'L2R-STUDY-Testbook 5265', 'L2R-STUDY-Testbook 8003', 'L2R-STUDY-Testbook 5482', 'L2R-STUDY-Testbook 2063',
  'L2R-STUDY-Testbook 4658', 'L2R-STUDY-Testbook 5954', 'L2R-STUDY-Testbook 8490', 'L2R-STUDY-Testbook 2764', 'L2R-STUDY-Testbook 3185',
  'L2R-STUDY-Testbook 3608', 'L2R-STUDY-Testbook 7205', 'L2R-STUDY-Testbook 9600', 'L2R-STUDY-Testbook 6865', 'L2R-STUDY-Testbook 9014',
  'L2R-STUDY-Testbook 6435', 'L2R-STUDY-Testbook 6923', 'L2R-STUDY-Testbook 9659', 'L2R-STUDY-Testbook 7998', 'L2R-STUDY-Testbook 4556',
  'L2R-STUDY-Testbook 5132', 'L2R-STUDY-Testbook 1718', 'L2R-STUDY-Testbook 3468', 'L2R-STUDY-Testbook 4649', 'L2R-STUDY-Testbook 2365',
  'L2R-STUDY-Testbook 2118', 'L2R-STUDY-Testbook 3127', 'L2R-STUDY-Testbook 1167', 'L2R-STUDY-Testbook 3550', 'L2R-STUDY-Testbook 5375',
  'L2R-STUDY-Testbook 4263', 'L2R-STUDY-Testbook 9897', 'L2R-STUDY-Testbook 9351', 'L2R-STUDY-Testbook 9379', 'L2R-STUDY-Testbook 6643',
  'L2R-STUDY-Testbook 8180', 'L2R-STUDY-Testbook 1000', 'L2R-STUDY-Testbook 2999', 'L2R-STUDY-Testbook 3949', 'L2R-STUDY-Testbook 8543',
  'L2R-STUDY-Testbook 5737', 'L2R-STUDY-Testbook 7882', 'L2R-STUDY-Testbook 3732', 'L2R-STUDY-Testbook 4733', 'L2R-STUDY-Testbook 2189',
  'L2R-STUDY-Testbook 3094', 'L2R-STUDY-Testbook 6409', 'L2R-STUDY-Testbook 2824', 'L2R-STUDY-Testbook 6820', 'L2R-STUDY-Testbook 7808',
  'L2R-STUDY-Testbook 3299', 'L2R-STUDY-Testbook 9266', 'L2R-STUDY-Testbook 5039', 'L2R-STUDY-Testbook 7505', 'L2R-STUDY-Testbook 2638',
  'L2R-STUDY-Testbook 8094', 'L2R-STUDY-Testbook 3753', 'L2R-STUDY-Testbook 1920', 'L2R-STUDY-Testbook 8809', 'L2R-STUDY-Testbook 6804',
  'L2R-STUDY-Testbook 7155', 'L2R-STUDY-Testbook 4019', 'L2R-STUDY-Testbook 5466', 'L2R-STUDY-Testbook 3495', 'L2R-STUDY-Testbook 6336',
  'L2R-STUDY-Testbook 9986', 'L2R-STUDY-Testbook 4911', 'L2R-STUDY-Testbook 8157', 'L2R-STUDY-Testbook 2301', 'L2R-STUDY-Testbook 6026',
  'L2R-STUDY-Testbook 2925', 'L2R-STUDY-Testbook 6949', 'L2R-STUDY-Testbook 4308', 'L2R-STUDY-Testbook 5922', 'L2R-STUDY-Testbook 2171',
  'L2R-STUDY-Testbook 4545', 'L2R-STUDY-Testbook 4410', 'L2R-STUDY-Testbook 2707', 'L2R-STUDY-Testbook 5315', 'L2R-STUDY-Testbook 9198',
  'L2R-STUDY-Testbook 6928', 'L2R-STUDY-Testbook 1084', 'L2R-STUDY-Testbook 5131', 'L2R-STUDY-Testbook 2469', 'L2R-STUDY-Testbook 2414',
  'L2R-STUDY-Testbook 4936', 'L2R-STUDY-Testbook 8644', 'L2R-STUDY-Testbook 5963', 'L2R-STUDY-Testbook 3880', 'L2R-STUDY-Testbook 7467',
  'L2R-STUDY-Testbook 9645', 'L2R-STUDY-Testbook 1864', 'L2R-STUDY-Testbook 7441', 'L2R-STUDY-Testbook 2592', 'L2R-STUDY-Testbook 1302',
  'L2R-STUDY-Testbook 3335', 'L2R-STUDY-Testbook 1469', 'L2R-STUDY-Testbook 8764', 'L2R-STUDY-Testbook 8366', 'L2R-STUDY-Testbook 4297',
  'L2R-STUDY-Testbook 1527', 'L2R-STUDY-Testbook 9000', 'L2R-STUDY-Testbook 2908', 'L2R-STUDY-Testbook 2057', 'L2R-STUDY-Testbook 5353',
  'L2R-STUDY-Testbook 5888', 'L2R-STUDY-Testbook 4355', 'L2R-STUDY-Testbook 7433', 'L2R-STUDY-Testbook 5124', 'L2R-STUDY-Testbook 2721',
  'L2R-STUDY-Testbook 6427', 'L2R-STUDY-Testbook 4340', 'L2R-STUDY-Testbook 6686', 'L2R-STUDY-Testbook 3696', 'L2R-STUDY-Testbook 2755',
  'L2R-STUDY-Testbook 3563', 'L2R-STUDY-Testbook 8388', 'L2R-STUDY-Testbook 9610', 'L2R-STUDY-Testbook 4671', 'L2R-STUDY-Testbook 1525',
  'L2R-STUDY-Testbook 4007', 'L2R-STUDY-Testbook 7424', 'L2R-STUDY-Testbook 1472', 'L2R-STUDY-Testbook 5045',
];

function normalizeAccessKey(raw) {
  return String(raw || '')
    .trim()
    .replace(/^["']+|["']+$/g, '')
    .replace(/\s+/g, ' ')
    .replace(/^L2R\s*-\s*STUDY\s*-\s*TESTBOOK\s*/i, 'L2R-STUDY-TESTBOOK ')
    .toUpperCase();
}

const VALID_ACCESS_KEYS = new Set(RAW_ACCESS_KEYS.map(normalizeAccessKey));

function signAccessToken(nonce) {
  const sig = crypto.createHmac('sha256', AES_KEY).update(nonce).digest('hex');
  return `${nonce}.${sig}`;
}

function verifyAccessToken(token) {
  if (typeof token !== 'string') return false;
  const parts = token.split('.');
  if (parts.length !== 2) return false;
  const [nonce, sig] = parts;
  if (!nonce || !sig) return false;
  const expected = crypto.createHmac('sha256', AES_KEY).update(nonce).digest('hex');
  if (sig.length !== expected.length) return false;
  return crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected));
}

app.post('/api/access-key/verify', (req, res) => {
  res.setHeader('cache-control', 'no-store');
  const key = normalizeAccessKey(req.body?.key);
  if (!key || !VALID_ACCESS_KEYS.has(key)) {
    return res.status(403).json({ verified: false, error: 'Galat key hai! Sahi key daalein.' });
  }
  const nonce = crypto.randomBytes(12).toString('hex');
  return res.json({ verified: true, token: signAccessToken(nonce) });
});

app.get('/api/access-key/check', (req, res) => {
  res.setHeader('cache-control', 'no-store');
  const token = String(req.query.token || req.headers['x-access-token'] || '').trim();
  return res.json({ verified: verifyAccessToken(token) });
});

function extractAccessToken(req) {
  const fromHeader = String(req.headers['x-access-token'] || '').trim();
  if (fromHeader) return fromHeader;
  const fromQuery = String(req.query.access_token || '').trim();
  if (fromQuery) return fromQuery;
  const rawCookie = String(req.headers.cookie || '');
  const m = rawCookie.match(/(?:^|;\s*)l2r_access_token_v1=([^;]+)/);
  if (m) {
    try {
      return decodeURIComponent(m[1]).trim();
    } catch {
      return '';
    }
  }
  return '';
}

function requireAccessToken(req, res, next) {
  const token = extractAccessToken(req);
  if (!verifyAccessToken(token)) {
    res.setHeader('cache-control', 'no-store');
    return res.status(403).json({
      error: 'Batch access key verification required',
      needsAccessKey: true,
    });
  }
  return next();
}

/* ---------- Ephemeral ECDH + AES-256-GCM Transport Encryption ---------- */
const secSessions = new Map();
const SEC_TTL_MS = 2 * 60 * 60 * 1000;

function pruneSecSessions() {
  const now = Date.now();
  for (const [k, v] of secSessions.entries()) {
    if (!v || now - v.createdAt > SEC_TTL_MS) secSessions.delete(k);
  }
  if (secSessions.size > 5000) {
    const excess = secSessions.size - 4000;
    let i = 0;
    for (const k of secSessions.keys()) {
      secSessions.delete(k);
      if (++i >= excess) break;
    }
  }
}

app.post('/api/sec/handshake', (req, res) => {
  res.setHeader('cache-control', 'no-store');
  try {
    const clientPubB64 = String(req.body?.clientPub || '').trim();
    const clientPubBuf = Buffer.from(clientPubB64, 'base64');
    if (clientPubBuf.length !== 65 || clientPubBuf[0] !== 0x04) {
      return res.status(400).json({ error: 'Invalid public key' });
    }
    const ecdh = crypto.createECDH('prime256v1');
    ecdh.generateKeys();
    const shared = ecdh.computeSecret(clientPubBuf);
    const sid = crypto.randomBytes(16).toString('hex');
    const aesKey = crypto.createHash('sha256').update(shared).update(sid, 'utf8').digest();
    pruneSecSessions();
    secSessions.set(sid, { aesKey, createdAt: Date.now() });
    return res.json({ sid, serverPub: ecdh.getPublicKey('base64') });
  } catch {
    return res.status(400).json({ error: 'Handshake failed' });
  }
});

function getSecSession(req) {
  const sid = String(req.headers['x-sec-sid'] || '').trim();
  if (!sid) return null;
  const sess = secSessions.get(sid);
  if (!sess || Date.now() - sess.createdAt > SEC_TTL_MS) {
    if (sess) secSessions.delete(sid);
    return null;
  }
  return sess;
}

function requireSecSession(req, res, next) {
  if (!getSecSession(req)) {
    res.setHeader('cache-control', 'no-store');
    return res.status(403).json({
      error: 'Secure session required',
      needsHandshake: true,
    });
  }
  return next();
}

function sendSecJson(req, res, statusCode, payload) {
  const sess = getSecSession(req);
  if (!sess) {
    return res.status(statusCode).json(payload);
  }
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv('aes-256-gcm', sess.aesKey, iv);
  const pt = Buffer.from(JSON.stringify(payload), 'utf8');
  const enc = Buffer.concat([cipher.update(pt), cipher.final()]);
  const tag = cipher.getAuthTag();
  return res.status(statusCode).json({
    _enc: 1,
    iv: iv.toString('base64'),
    tag: tag.toString('base64'),
    data: enc.toString('base64'),
  });
}

// 1. Parmar Batches List (local data/batches.json first, saves upstream permanently)
app.get(['/api/batches', '/api/vd/batches', '/api/parmar/batches'], async (req, res) => {
  try {
    const force = req.query.refresh === '1';
    const library = readLibrary();
    const customRows = Object.entries(library.courses || {}).map(([id, c]) => ({
      id,
      ...(c || {}),
    }));

    let rawBatches = !force ? readBatchesFile() : null;
    if (!rawBatches) {
      const resp = await fetchJsonWithTimeout(PARMAR_BATCHES_URL, {
        headers: { Accept: 'application/json' },
      });
      if (resp.ok && Array.isArray(resp.json)) {
        rawBatches = resp.json;
        saveBatchesFile(rawBatches);
      } else {
        rawBatches = readBatchesFile() || [];
      }
    }

    const items = normalizeBatchRows([...customRows, ...rawBatches]);
    if (!items.length) {
      return res.status(502).json({ success: false, error: 'Failed to load Parmar batches' });
    }
    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, { success: true, data: items });
  } catch (err) {
    console.error('Batches error:', err);
    return res.status(502).json({ success: false, error: 'Batches upstream failed' });
  }
});

function parseSeg(seg) {
  const s = String(seg || '').trim();
  const idx = s.indexOf('::');
  if (idx > 0) {
    return { id: s.slice(0, idx).trim(), name: s.slice(idx + 2).trim() };
  }
  return { id: s, name: s };
}

// 2. Parmar Subjects / Topics / Lectures (checks saved data/library.json first, saves on load)
app.get(['/api/vd', '/api/parmar/folder'], requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const courseId = String(req.query.course_id || '').trim();
    if (!courseId) {
      return res.status(400).json({ state: 400, msg: 'Missing course_id' });
    }
    const force = req.query.refresh === '1';
    let pathArr = [];
    if (req.query.path) {
      try {
        const parsed = JSON.parse(String(req.query.path));
        if (Array.isArray(parsed)) pathArr = parsed.map(String);
      } catch {
        pathArr = [String(req.query.path)];
      }
    }
    const pathKey = JSON.stringify(pathArr);
    const folderKey = `${courseId}::${pathKey}`;
    const library = readLibrary();
    const deviceId =
      String(req.headers['x-device-id'] || req.query.device_id || '').trim() ||
      library?.keys?.activeDeviceId ||
      'device-parmar-0000000000000000';

    // Custom local course definition
    const customCourse = library.courses && library.courses[courseId];
    if (customCourse && customCourse.foldersByPath) {
      const node = customCourse.foldersByPath[pathKey] || { folders: [], classes: [], pdfs: [] };
      res.setHeader('cache-control', 'no-store');
      return sendSecJson(req, res, 200, { state: 200, data: node, _cached: true });
    }

    let payload = !force && library.folders[folderKey] ? library.folders[folderKey] : null;
    const metaUpdates = [];

    if (!payload) {
      let apiPath = '';
      if (pathArr.length === 0) {
        apiPath = `/api/parmar/allsubjectfrmlivecourseclass?courseid=${encodeURIComponent(courseId)}&start=-1`;
      } else if (pathArr.length === 1) {
        const subjectId = parseSeg(pathArr[0]).id;
        apiPath = `/api/parmar/alltopicfrmlivecourseclass?courseid=${encodeURIComponent(courseId)}&subjectid=${encodeURIComponent(subjectId)}&start=-1`;
      } else {
        const subjectId = parseSeg(pathArr[0]).id;
        const topicId = parseSeg(pathArr[1]).id;
        apiPath = `/api/parmar/livecourseclassbycoursesubtopconceptapiv3?courseid=${encodeURIComponent(courseId)}&subjectid=${encodeURIComponent(subjectId)}&topicid=${encodeURIComponent(topicId)}&conceptid=0&start=-1`;
      }

      let resp = await fetchBackend(apiPath, {
        headers: {
          Accept: 'application/json',
          'x-device-id': deviceId,
        },
      });

      if (resp.status === 511) {
        res.setHeader('cache-control', 'no-store');
        return res.status(511).json({ error: 'unauthorized access', needsKey: true });
      }

      let decoded = resp.json ? decryptPayload(resp.json) : null;
      if (
        pathArr.length >= 2 &&
        resp.ok &&
        decoded &&
        Array.isArray(decoded.data) &&
        decoded.data.length === 0
      ) {
        const fallbackPath = apiPath.replace(/start=-1$/, 'start=0');
        const fallbackResp = await fetchBackend(fallbackPath, {
          headers: {
            Accept: 'application/json',
            'x-device-id': deviceId,
          },
        });
        if (fallbackResp.ok && fallbackResp.json) {
          resp = fallbackResp;
          decoded = decryptPayload(fallbackResp.json);
        }
      }

      const apiStatus = Number(decoded?.status ?? decoded?.state ?? resp.status);
      if (!resp.ok || !decoded || (apiStatus >= 400 && apiStatus < 600)) {
        if (library.folders[folderKey]) {
          payload = library.folders[folderKey];
        } else {
          res.setHeader('cache-control', 'no-store');
          return res.status(resp.status >= 400 ? resp.status : 502).json(
            decoded || { error: 'Failed to load Parmar folder content' }
          );
        }
      } else {
        const rows = Array.isArray(decoded.data) ? decoded.data : [];
        let node;
        if (pathArr.length === 0) {
          const folders = rows
            .filter((s) => s && (s.subjectid || s.id))
            .map((s, idx) => ({
              id: String(s.subjectid || s.id).trim(),
              name: String(s.subject_name || s.course_name || s.title || s.name || 'Untitled Subject').trim(),
              image: isHttpUrl(s.subject_logo || s.subjectLogo || s.thumbnail || s.image || s.logo)
                ? String(s.subject_logo || s.subjectLogo || s.thumbnail || s.image || s.logo).trim()
                : '',
              videos: Number(s.videos_count || s.videos || 0) || 0,
              pdfs: Number(s.pdfs_count || s.pdfs || 0) || 0,
              position: Number.isFinite(Number(s.sortingparam)) ? Number(s.sortingparam) : idx,
            }));
          node = { path: pathArr, folders, classes: [], pdfs: [] };
        } else if (pathArr.length === 1) {
          const folders = rows
            .filter((t) => t && (t.topicid || t.id))
            .map((t, idx) => ({
              id: String(t.topicid || t.id).trim(),
              name: String(t.topic_name || t.course_name || t.title || t.name || 'Untitled Topic').trim(),
              image: isHttpUrl(t.topic_logo || t.topicLogo || t.thumbnail || t.image || t.logo)
                ? String(t.topic_logo || t.topicLogo || t.thumbnail || t.image || t.logo).trim()
                : '',
              videos: Number(t.videos_count || t.videos || 0) || 0,
              pdfs: Number(t.pdfs_count || t.pdfs || 0) || 0,
              position: Number.isFinite(Number(t.sortingparam)) ? Number(t.sortingparam) : idx,
            }));
          node = { path: pathArr, folders, classes: [], pdfs: [] };
        } else {
          const classes = [];
          const pdfs = [];
          rows.forEach((item, idx) => {
            if (!item || typeof item !== 'object') return;
            const cid = String(item.id || item.lectureid || item.classId || item._id || '').trim();
            if (!cid) return;
            const realCourseId = String(item.course_id || courseId).trim() || courseId;
            const ytFlag = Number(item.ytFlag ?? item.ytflag ?? 0) || 0;
            const folderWise = Number(item.folder_wise_course ?? 0) || 0;
            metaUpdates.push({ cid, realCourseId, ytFlag, folderWise });

            const thumb = isHttpUrl(item.thumbnail) ? String(item.thumbnail).trim() : '';
            const isPdf =
              String(item.material_type || item.type || '').toUpperCase() === 'PDF' ||
              thumb.includes('pdfthumbnail');
            const title = String(
              item.Title || item.title || item.lecture_name || item.topic_name || item.name || (isPdf ? 'Untitled PDF' : 'Untitled Lecture')
            ).trim();
            const dateStr = String(
              item.date_and_time || item.start_date || item.StartDate || item.date || item.teacherName || ''
            ).trim();

            if (isPdf) {
              const directPdfUrl = extractPdfUrl(item);
              pdfs.push({
                id: cid,
                _id: cid,
                title,
                course_id: realCourseId,
                ytFlag,
                folder_wise_course: folderWise,
                teacherName: dateStr,
                url: directPdfUrl,
                position: idx,
              });
            } else {
              classes.push({
                classId: cid,
                _id: cid,
                courseClassId: cid,
                course_id: realCourseId,
                ytFlag,
                folder_wise_course: folderWise,
                title,
                teacherName: dateStr,
                duration: Number(item.duration) || 0,
                isLive: String(item.live_status || '') === '1' || item.isLive === true,
                image: thumb,
                classPdf: [],
                position: idx,
              });
            }
          });
          node = { path: pathArr, folders: [], classes, pdfs };
        }

        payload = { state: 200, msg: 'Parmar content loaded', data: node };
        const toStore = structuredClone(payload);
        mutateLibrary((lib) => {
          lib.folders[folderKey] = toStore;
          if (!lib.meta || typeof lib.meta !== 'object') lib.meta = {};
          for (const m of metaUpdates) {
            const entry = { realCourseId: m.realCourseId, ytFlag: m.ytFlag, folderWise: m.folderWise };
            lib.meta[`${courseId}::${m.cid}`] = entry;
            lib.meta[m.cid] = entry;
          }
        });
      }
    }

    // Clone & enrich classes/pdfs with any permanently saved media links from library.json
    const enriched = structuredClone(payload);
    const d = enriched && enriched.data ? enriched.data : enriched;
    if (d && Array.isArray(d.classes)) {
      d.classes = d.classes.map((c) => {
        if (!c || typeof c !== 'object') return c;
        const cid = String(c.classId || c._id || c.courseClassId || '').trim();
        const savedClass = library.classes[`${courseId}::${cid}`] || library.classes[cid];
        const enrichedPdfs = Array.isArray(c.classPdf)
          ? c.classPdf.map((p) => {
              const pid = p && String(p.id || p._id || '').trim();
              const savedPdf = library.pdfs[`${courseId}::${pid}`] || library.pdfs[pid];
              const pdfUrl = savedPdf ? extractPdfUrl(savedPdf) : '';
              return isHttpUrl(pdfUrl) ? { ...p, url: pdfUrl } : p;
            })
          : c.classPdf;
        if (savedClass && hasPlayableMedia(savedClass)) {
          return {
            ...c,
            localMedia: savedClass,
            classPdf: enrichedPdfs,
          };
        }
        return { ...c, classPdf: enrichedPdfs };
      });
    }
    if (d && Array.isArray(d.pdfs)) {
      d.pdfs = d.pdfs.map((p) => {
        const pid = p && String(p.id || p._id || '').trim();
        const savedPdf = library.pdfs[`${courseId}::${pid}`] || library.pdfs[pid];
        const pdfUrl = savedPdf ? extractPdfUrl(savedPdf) : '';
        return isHttpUrl(pdfUrl) ? { ...p, url: pdfUrl } : p;
      });
    }

    res.setHeader('cache-control', 'no-store');
    return sendSecJson(req, res, 200, enriched);
  } catch (err) {
    console.error('Folder API error:', err);
    return res.status(502).json({ error: 'Failed to load folder content' });
  }
});

// 3. Key Status / Generate / Verify (persists verified key & session in data/library.json)
app.get('/api/vd/key/status', async (req, res) => {
  try {
    const deviceId = String(req.query.device_id || req.headers['x-device-id'] || '').trim();
    const library = readLibrary();
    res.setHeader('cache-control', 'no-store');

    if (deviceId && library.keys.verifiedDevices[deviceId]?.verified) {
      return res.json({ verified: true, device_id: deviceId, _cached: true });
    }
    const activeId = library.keys.activeDeviceId;
    if (activeId && library.keys.verifiedDevices[activeId]?.verified) {
      return res.json({ verified: true, device_id: activeId, _cached: true });
    }
    if (!deviceId) {
      return res.json({ verified: false });
    }

    const resp = await fetchBackend(`/api/key/status?device_id=${encodeURIComponent(deviceId)}`, {
      headers: { Accept: 'application/json' },
    });
    const data = resp.json ? decryptPayload(resp.json) : { verified: false };
    if (resp.ok && data && data.verified === true) {
      await mutateLibrary((lib) => saveVerifiedSession(lib, { deviceId }));
      return res.json({ ...data, device_id: deviceId });
    }
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('Key status error:', err);
    return res.status(502).json({ verified: false, error: 'Key status check failed' });
  }
});

app.get('/api/vd/key/generate', async (req, res) => {
  try {
    const deviceId = String(req.query.device_id || req.headers['x-device-id'] || '').trim();
    if (!deviceId) return res.status(400).json({ error: 'Missing device_id' });
    const resp = await fetchBackend('/api/genkeyaes', {
      headers: { Accept: 'application/json', 'x-device-id': deviceId },
    });
    if (!resp.ok || !resp.json) {
      return res.status(resp.status || 502).json(resp.json || { error: 'Failed to generate key' });
    }
    const data = decryptPayload(resp.json);
    res.setHeader('cache-control', 'no-store');
    return res.json(data);
  } catch (err) {
    console.error('Key generate error:', err);
    return res.status(502).json({ error: 'Could not generate verification link' });
  }
});

app.post('/api/vd/key/verify', async (req, res) => {
  try {
    const deviceId = String(req.body?.device_id || req.headers['x-device-id'] || '').trim();
    const apiKey = String(req.body?.api_key || '').trim();
    if (!deviceId || !apiKey) {
      return res.status(400).json({ error: 'device_id and api_key are required' });
    }

    const library = readLibrary();
    res.setHeader('cache-control', 'no-store');
    const cachedKey = library.keys.verifiedKeys[apiKey];
    if (cachedKey && cachedKey.verified) {
      const targetDevice = cachedKey.deviceId || library.keys.activeDeviceId || deviceId;
      await mutateLibrary((lib) =>
        saveVerifiedSession(lib, { apiKey, deviceId: targetDevice })
      );
      return res.json({
        verified: true,
        success: true,
        device_id: targetDevice,
        _cached: true,
      });
    }

    const resp = await fetchBackend('/api/key/verify', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ device_id: deviceId, api_key: apiKey }),
    });
    const data = resp.json ? decryptPayload(resp.json) : { error: 'Invalid response' };
    if (resp.ok && data && !data.error) {
      await mutateLibrary((lib) => saveVerifiedSession(lib, { apiKey, deviceId }));
      return res.json({ ...data, verified: true, device_id: deviceId });
    }
    return res.status(resp.status).json(data);
  } catch (err) {
    console.error('Key verify error:', err);
    return res.status(502).json({ error: 'Verification request failed' });
  }
});

// 4. Parmar Video & PDF Details (checks saved JSON first; uses verified session & saves permanently)
app.get('/api/vd/:courseId/classes/:classId', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const { courseId, classId } = req.params;
    const force = req.query.refresh === '1';
    const cacheKey = `${courseId}::${classId}`;
    const library = readLibrary();

    if (!force) {
      const saved = library.classes[cacheKey] || library.classes[classId];
      if (saved && hasPlayableMedia(saved)) {
        res.setHeader('cache-control', 'no-store');
        return sendSecJson(req, res, 200, { data: saved, _cached: true });
      }
    }

    const meta = library.meta?.[cacheKey] || library.meta?.[classId] || {};
    const realCourseId = String(req.query.real_course_id || meta.realCourseId || courseId).trim() || courseId;
    const ytflag = String(req.query.ytflag ?? meta.ytFlag ?? '0').trim();
    const folderWise = String(req.query.folder_wise_course ?? meta.folderWise ?? '0').trim();
    const qs = new URLSearchParams({
      course_id: realCourseId,
      video_id: classId,
      ytflag,
      folder_wise_course: folderWise,
    });

    const deviceId = String(req.headers['x-device-id'] || req.query.device_id || '').trim();
    const resp = await fetchBackendWithVerifiedSession(
      `/api/parmar/video-details?${qs.toString()}`,
      deviceId,
      library
    );
    res.setHeader('cache-control', 'no-store');
    if (!resp || resp.status === 511) {
      return res.status(511).json({ error: 'unauthorized access', needsKey: true });
    }
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid class response' });
    }
    const data = decryptPayload(resp.json);
    const item = extractClassMediaItem(data);
    if (resp.ok && item && hasPlayableMedia(item)) {
      const record = { ...sanitizeSharedRecord(item), savedAt: new Date().toISOString() };
      await mutateLibrary((lib) => {
        lib.classes[cacheKey] = record;
        lib.classes[classId] = record;
        const attached = [
          ...(Array.isArray(record.classPdf) ? record.classPdf : []),
          ...(Array.isArray(record.class_pdfs) ? record.class_pdfs : []),
        ];
        for (const p of attached) {
          const pid = p && String(p.id || p._id || '').trim();
          const pUrl = p ? extractPdfUrl(p) : '';
          if (pid && isHttpUrl(pUrl)) {
            const pdfRecord = { ...p, savedAt: record.savedAt };
            lib.pdfs[`${courseId}::${pid}`] = pdfRecord;
            lib.pdfs[pid] = pdfRecord;
          }
        }
      });
    }
    return sendSecJson(req, res, resp.status, data);
  } catch (err) {
    console.error('Class details error:', err);
    return res.status(502).json({ error: 'Failed to load class details' });
  }
});

app.get('/api/vd/:courseId/pdfs/:pdfId', requireAccessToken, requireSecSession, async (req, res) => {
  try {
    const { courseId, pdfId } = req.params;
    const force = req.query.refresh === '1';
    const cacheKey = `${courseId}::${pdfId}`;
    const library = readLibrary();

    if (!force) {
      const saved = library.pdfs[cacheKey] || library.pdfs[pdfId];
      const savedUrl = saved ? extractPdfUrl(saved) : '';
      if (isHttpUrl(savedUrl)) {
        res.setHeader('cache-control', 'no-store');
        return sendSecJson(req, res, 200, { data: saved, _cached: true });
      }
    }

    const meta = library.meta?.[cacheKey] || library.meta?.[pdfId] || {};
    const realCourseId = String(req.query.real_course_id || meta.realCourseId || courseId).trim() || courseId;
    const ytflag = String(req.query.ytflag ?? meta.ytFlag ?? '0').trim();
    const folderWise = String(req.query.folder_wise_course ?? meta.folderWise ?? '0').trim();
    const qs = new URLSearchParams({
      course_id: realCourseId,
      video_id: pdfId,
      ytflag,
      folder_wise_course: folderWise,
    });

    const deviceId = String(req.headers['x-device-id'] || req.query.device_id || '').trim();
    const resp = await fetchBackendWithVerifiedSession(
      `/api/parmar/video-details?${qs.toString()}`,
      deviceId,
      library
    );
    res.setHeader('cache-control', 'no-store');
    if (!resp || resp.status === 511) {
      return res.status(511).json({ error: 'unauthorized access', needsKey: true });
    }
    if (!resp.json) {
      return res.status(resp.status || 502).json({ error: 'Invalid PDF response' });
    }
    const data = decryptPayload(resp.json);
    const item = extractClassMediaItem(data);
    const pdfUrl = item ? extractPdfUrl(item) : '';
    if (resp.ok && item && isHttpUrl(pdfUrl)) {
      const record = { ...sanitizeSharedRecord(item), savedAt: new Date().toISOString() };
      await mutateLibrary((lib) => {
        lib.pdfs[cacheKey] = record;
        lib.pdfs[pdfId] = record;
      });
    }
    return sendSecJson(req, res, resp.status, data);
  } catch (err) {
    console.error('PDF details error:', err);
    return res.status(502).json({ error: 'Failed to load PDF details' });
  }
});

function unwrapWorkerUrl(rawUrl) {
  if (typeof rawUrl !== 'string' || !rawUrl) return '';
  const trimmed = rawUrl.trim();
  try {
    const u = new URL(trimmed);
    if (u.hostname.endsWith('workers.dev')) {
      const inner = u.searchParams.get('url');
      if (inner && /^https?:\/\//i.test(inner)) return inner;
    }
  } catch {}
  return trimmed;
}

function isLikelyM3u8Url(u) {
  return /\.m3u8(\?|#|$)/i.test(u);
}

function isBinarySegmentUrl(u) {
  return /\.(ts|m4s|mp4|m4v|webm|mov|mkv|aac|mp3|pdf|png|jpg|jpeg|webp|gif|key)(\?|#|$)/i.test(u);
}

// 5. Media & PDF Proxy (handles Referer/no-Referer CDNs, redirects, & m3u8 rewriting)
app.get('/api/vd/proxy', async (req, res) => {
  const rawTarget = String(req.query.url || '').trim();
  const target = unwrapWorkerUrl(rawTarget);
  if (!/^https?:\/\//i.test(target)) {
    return res.status(400).json({ error: 'Invalid url' });
  }

  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });

  try {
    const explicitRef = String(req.query.ref || '').trim();
    const baseHeaders = {
      'User-Agent':
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
      Accept: '*/*',
    };
    if (!isLikelyM3u8Url(target)) {
      if (req.headers.range) baseHeaders.Range = req.headers.range;
      if (req.headers['if-range']) baseHeaders['If-Range'] = req.headers['if-range'];
    }

    const doFetch = async (refVal) => {
      const h = { ...baseHeaders };
      if (refVal) {
        h.Referer = refVal;
        try {
          h.Origin = new URL(refVal).origin;
        } catch {}
      }
      return fetch(target, { headers: h, redirect: 'follow', signal: ac.signal });
    };

    let usedRef = explicitRef;
    let upstreamRes = await doFetch(usedRef);

    if (upstreamRes.status === 401 || upstreamRes.status === 403) {
      const fallbacks = explicitRef
        ? [
            '',
            'https://appx-play.akamai.net.in/',
            'https://lbhubrwa.vercel.app/',
            'https://hranker.com/',
            'https://vidyagram.com/',
          ]
        : [
            'https://appx-play.akamai.net.in/',
            'https://lbhubrwa.vercel.app/',
            'https://hranker.com/',
            'https://vidyagram.com/',
          ];

      for (const candRef of fallbacks) {
        if (candRef === usedRef) continue;
        try {
          upstreamRes.body?.cancel?.().catch(() => {});
        } catch {}
        const attempt = await doFetch(candRef);
        upstreamRes = attempt;
        usedRef = candRef;
        if (attempt.ok) break;
      }
    }

    const finalUrl = upstreamRes.url || target;
    const ct = upstreamRes.headers.get('content-type') || '';
    const m3u8ByHeaderOrUrl =
      /mpegurl/i.test(ct) || isLikelyM3u8Url(finalUrl) || isLikelyM3u8Url(target);
    const maybeTextPlaylist =
      !m3u8ByHeaderOrUrl &&
      !isBinarySegmentUrl(finalUrl) &&
      /text\/plain/i.test(ct);

    if (upstreamRes.ok && (m3u8ByHeaderOrUrl || maybeTextPlaylist)) {
      const playlist = await upstreamRes.text();
      const trimmedBody = playlist.trimStart();
      if (m3u8ByHeaderOrUrl || trimmedBody.startsWith('#EXTM3U')) {
        const baseUrl = new URL(finalUrl);
        const signedKeys = [
          'token',
          'token_path',
          'expires',
          'Policy',
          'Signature',
          'Key-Pair-Id',
          'hdnts',
          'st',
          'e',
          'md5',
          'wmsAuthSign',
        ];
        const inheritedParams = new URLSearchParams();
        for (const [k, v] of baseUrl.searchParams.entries()) {
          if (baseUrl.searchParams.has('token') || signedKeys.includes(k)) {
            inheritedParams.set(k, v);
          }
        }

        const makeProxyUrl = (raw) => {
          const resolved = new URL(raw, baseUrl);
          if (resolved.hostname === baseUrl.hostname) {
            inheritedParams.forEach((v, k) => {
              if (!resolved.searchParams.has(k)) resolved.searchParams.set(k, v);
            });
          }
          const q = new URLSearchParams({ url: resolved.toString() });
          if (usedRef) q.set('ref', usedRef);
          return `/api/vd/proxy?${q.toString()}`;
        };

        const rewritten = playlist
          .split(/\r?\n/)
          .map((line) => {
            const trimmed = line.trim();
            if (!trimmed) return line;
            if (trimmed.startsWith('#')) {
              return line.replace(/URI=(?:"([^"]+)"|'([^']+)')/gi, (_m, u1, u2) => {
                const uri = u1 ?? u2;
                try {
                  return `URI="${makeProxyUrl(uri)}"`;
                } catch {
                  return `URI="${uri}"`;
                }
              });
            }
            try {
              return makeProxyUrl(trimmed);
            } catch {
              return line;
            }
          })
          .join('\n');

        res.status(upstreamRes.status);
        res.setHeader('access-control-allow-origin', '*');
        res.setHeader('content-type', 'application/vnd.apple.mpegurl; charset=utf-8');
        res.setHeader('cache-control', 'no-store');
        return res.send(rewritten);
      }

      res.status(upstreamRes.status);
      res.setHeader('access-control-allow-origin', '*');
      if (ct) res.setHeader('content-type', ct);
      res.setHeader('cache-control', 'no-store');
      return res.send(playlist);
    }

    res.status(upstreamRes.status);
    res.setHeader('access-control-allow-origin', '*');
    for (const k of [
      'content-type',
      'content-length',
      'content-range',
      'accept-ranges',
      'etag',
      'last-modified',
    ]) {
      const v = upstreamRes.headers.get(k);
      if (v) res.setHeader(k, v);
    }
    if (req.query.dl === '1') {
      const fname = String(req.query.name || 'file').replace(/[^a-zA-Z0-9._-]/g, '_');
      res.setHeader('content-disposition', `attachment; filename="${fname}"`);
    } else {
      const cd = upstreamRes.headers.get('content-disposition');
      if (cd) res.setHeader('content-disposition', cd);
    }
    res.setHeader('cache-control', 'no-store');

    if (!upstreamRes.body) return res.end();
    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    console.error('Proxy error:', err);
    return res.status(502).json({ error: 'Stream proxy failed' });
  }
});

// Fallback for SPA hash routes
app.use((_req, res) => {
  res.status(404).json({ error: 'Not found' });
});

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`Server listening on http://0.0.0.0:${PORT}`);
});

const shutdown = () => {
  server.close(() => process.exit(0));
  if (typeof server.closeAllConnections === 'function') {
    server.closeAllConnections();
  }
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
