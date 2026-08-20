const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');

// ============================================================
// Configuration
// ============================================================
const PORT = process.env.PORT || 9825;
const UPLOAD_DIR = path.join(__dirname, 'public', 'uploads');
const MAX_BODY_SIZE = '50mb';
const IDLE_STALE_MS = 30 * 60 * 1000; // unaccepted session stale after 30 min
const CLEANUP_DONE_MS = 10 * 60 * 1000; // completed sessions kept for 10 min

// Default timeout auto-reply (seconds). Overridable per request via body.timeout_sec
let DEFAULT_TIMEOUT_SEC = 180;
let AUTO_REPLY_TEXT = '操作员暂时不在，这轮我先自动应答一下，有需要再找我。';
if (process.env.TIMEOUT_SEC) DEFAULT_TIMEOUT_SEC = parseInt(process.env.TIMEOUT_SEC, 10) || 180;

// Ensure upload directory exists
fs.mkdirSync(UPLOAD_DIR, { recursive: true });

// ============================================================
// State
// ============================================================
const sessions = new Map();      // sessionId -> Session
const requests = new Map();      // requestId -> RequestEntry (for direct lookup)
const wsClients = new Set();     // Set<WebSocket>

let seqCounter = 0;

/**
 * @typedef {Object} Session
 * @property {string} id
 * @property {string} model
 * @property {'unaccepted'|'accepted'|'done'} status
 * @property {number} createdAt
 * @property {number} [acceptedAt]
 * @property {number} timeoutSec    // per-session timeout, falls back to global on change
 * @property {number} [timeoutOverride]  // explicit per-session override (0/absent = global)
 * @property {Array} items          // ordered messages/events
 * @property {string[]} requestIds  // member request ids (parallel requests in a round)
 * @property {boolean} autoReplied  // already auto-replied once
 */

/**
 * @typedef {Object} RequestEntry
 * @property {string} id
 * @property {string} sessionId
 * @property {string} model
 * @property {Array} messages
 * @property {Array} [tools]
 * @property {string} [tool_choice]
 * @property {boolean} stream
 * @property {Object} [extra]
 * @property {'pending'|'done'} status
 * @property {number} createdAt
 * @property {number} position      // order within session
 * @property {http.ServerResponse|null} res
 * @property {Function|null} resolve
 * @property {Function|null} reject
 * @property {boolean} streamingActive
 * @property {AbortController|null} streamAbort
 * @property {boolean} replied
 * @property {boolean} clientGone
 */

// ============================================================
// Express App
// ============================================================
const app = express();
app.use(express.json({ limit: MAX_BODY_SIZE }));
app.use(express.urlencoded({ limit: MAX_BODY_SIZE, extended: true }));

// Landing page: / is the showcase page, panel lives at /manualai
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'showcase.html'));
});
app.get('/manualai', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.use(express.static(path.join(__dirname, 'public')));

// ============================================================
// Session helpers
// ============================================================
function newSessionId() { return 'sess_' + crypto.randomUUID().slice(0, 8); }
function newRequestId() { return 'chatcmpl_' + crypto.randomUUID(); }
function nextSeq() { return ++seqCounter; }

/**
 * Find an existing session that this request should join.
 * Strategy (in order):
 *  1. Explicit session id: body.session_id or header x-session-id
 *  2. Fingerprint prefix-match: if this request's message sequence is a
 *     strict superset of an open (unaccepted/accepted) session's message
 *     prefix, it's a child request (tools/subagent) of that round.
 */
function findSessionForRequest(body, headers) {
  const explicit = body.session_id || headers['x-session-id'] || headers['x-traffic-id'];
  if (explicit) {
    const s = sessions.get(explicit);
    if (s) return s;
  }

  // Prefix match: compare normalized message tuples
  const msgs = body.messages || [];
  if (!msgs.length) return null;

  const keyOf = (m) => {
    const role = m.role || '';
    let content = '';
    if (typeof m.content === 'string') content = m.content;
    else if (Array.isArray(m.content)) {
      content = m.content.map(c => c.type === 'text' ? c.text : `[${c.type}]`).join('|');
    }
    // trail with tool_calls signature for assistant replies
    if (m.tool_calls) content += '::tc:' + m.tool_calls.map(t => t.function?.name || '').join(',');
    return role + ':' + content;
  };

  const newKeys = msgs.map(keyOf);

  // candidate sessions: same model, open status, message count strictly smaller
  for (const s of sessions.values()) {
    if (s.status === 'done') continue;
    if (s.model !== (body.model || 'manual-ai')) continue;
    // Operator/human replies are injected by the panel and are NOT part of the
    // upstream conversation prefix — drop them so tool/subagent children still
    // match their parent round.
    const sItems = s.items.filter(i => i.type === 'msg' && i.role !== 'human');
    if (sItems.length >= newKeys.length) continue; // need strict superset
    // check prefix: opening sItems should match first sItems.length of newKeys
    let ok = true;
    for (let i = 0; i < sItems.length; i++) {
      if (sItems[i].key !== newKeys[i]) { ok = false; break; }
    }
    if (ok) return s;
  }
  return null;
}

function extractPreview(messages) {
  const lastUser = [...messages].reverse().find(m => m.role === 'user');
  if (!lastUser) return '(系统消息)';
  if (typeof lastUser.content === 'string') return lastUser.content;
  const text = (lastUser.content || []).find(c => c.type === 'text');
  return text ? text.text : '[媒体消息]';
}

function countMedia(messages) {
  let n = 0;
  (messages || []).forEach(m => {
    if (Array.isArray(m.content)) {
      m.content.forEach(c => { if (c.type === 'image_url' || c.type === 'video_url') n++; });
    }
  });
  return n;
}

function flattenMessageForPanel(m, key) {
  return {
    key,
    role: m.role,
    content: m.content,
    tool_calls: m.tool_calls || null,
  };
}

function createSession(req, body, headers, firstRequest) {
  const id = body.session_id || headers['x-session-id'] || headers['x-traffic-id'] || newSessionId();
  // Reuse existing by id (avoid dup when traffic id stabilizes across rounds)
  const existing = sessions.get(id);
  if (existing && existing.model === (body.model || 'manual-ai')) return existing;

  const now = Date.now();
  const s = {
    id,
    model: body.model || 'manual-ai',
    status: 'unaccepted',
    createdAt: now,
    acceptedAt: null,
    timeoutSec: DEFAULT_TIMEOUT_SEC,
    timeoutOverride: typeof body.timeout_sec === 'number' ? body.timeout_sec : null,
    items: [],
    requestIds: [],
    tools: req.body.tools || [],
    tool_choice: req.body.tool_choice || 'auto',
    autoReplied: false,
  };
  sessions.set(id, s);
  return s;
}

function sessionTimeoutSec(s) { return s.timeoutSec; }

// ============================================================
// OpenAI-compatible endpoint
// ============================================================
app.post('/v1/chat/completions', async (req, res) => {
  const { model, messages, tools, tool_choice, stream, temperature, max_tokens, timeout_sec, session_id, ...extra } = req.body;
  if (!messages || !Array.isArray(messages) || messages.length === 0) {
    return res.status(400).json({ error: { message: 'messages is required', type: 'invalid_request_error' } });
  }

  let session = findSessionForRequest(req.body, req.headers);
  if (session) {
    // join existing round / conversation
    if (typeof timeout_sec === 'number') session.timeoutSec = timeout_sec;
    if (tools && tools.length) session.tools = tools;
  } else {
    // new session
    session = createSession(req, req.body, req.headers, true);
    session.timeoutSec = typeof timeout_sec === 'number' ? timeout_sec : DEFAULT_TIMEOUT_SEC;
  }

  const requestId = newRequestId();
  const createdAt = Date.now();
  const position = session.items.length;
  const key = (m) => {
    let role = m.role || '';
    let content = typeof m.content === 'string' ? m.content : (m.content ? '[' + m.content.map(c => c.type === 'text' ? c.text : '[' + c.type + ']').join('|') + ']' : '');
    if (m.tool_calls) content += '::tc:';
    return role + ':' + content;
  };

  const entry = {
    id: requestId,
    sessionId: session.id,
    model: model || session.model,
    messages,
    tools,
    tool_choice: tool_choice || 'auto',
    stream: !!stream,
    extra: { temperature, max_tokens, ...extra },
    status: 'pending',
    createdAt,
    position,
    res: null,
    resolve: null,
    reject: null,
    streamingActive: false,
    streamAbort: null,
    replied: false,
    clientGone: false,
  };
  requests.set(requestId, entry);
  session.requestIds.push(requestId);

  // Append messages to session items (incoming messages only)
  const pushKeys = messages.map(key);
  const newItems = [];
  messages.forEach((m, i) => {
    if (m.role === 'user' || m.role === 'system' || m.role === 'assistant' || m.role === 'tool') {
      newItems.push({
        type: 'msg',
        key: pushKeys[i],
        role: m.role,
        content: m.content,
        tool_calls: m.tool_calls || null,
        seq: nextSeq(),
        srcRequest: requestId,
        addedAt: Date.now(),
      });
    }
  });

  // Dedup: only append items whose key is not already present (child requests re-send prefix)
  const existingKeys = new Set(session.items.filter(i => i.type === 'msg').map(i => i.key));
  for (const it of newItems) {
    if (!existingKeys.has(it.key)) {
      session.items.push(it);
      existingKeys.add(it.key);
      // A new message arrives in an accepted session → restart its auto-reply timer
      if (session.status === 'accepted') {
        session.acceptedAt = Date.now();
        session.autoReplied = false;
      }
    }
  }

  // Preview = last appended user message
  let previewText = '(系统消息)';
  const userMsgs = messages.filter(m => m.role === 'user');
  if (userMsgs.length) {
    const u = userMsgs[userMsgs.length - 1];
    previewText = typeof u.content === 'string' ? u.content : '[媒体消息]';
  }

  broadcast({ type: 'session_updated', session: serializeSession(session) });
  broadcast({ type: 'request_new', request: serializeRequest(entry, previewText) });

  if (stream) {
    // === Streaming mode ===
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    sendSSEChunk(res, requestId, model, { role: 'assistant', content: '' }, null);
    entry.res = res;
    entry.streamingActive = true;
    entry.streamAbort = new AbortController();

    res.on('close', () => {
      entry.streamingActive = false;
      if (entry.streamAbort) entry.streamAbort.abort();
      clearTimeout(entry._streamTimer);
      entry.clientGone = true;
      entry.status = 'done';
      requests.delete(requestId);
    });
  } else {
    // === Non-streaming mode ===
    await new Promise((resolve, reject) => {
      entry.resolve = resolve;
      entry.reject = reject;
      // Fallback hard timeout for unaccepted session (30 min) to avoid leak
      const hardTimeout = setTimeout(() => {
        if (entry.status === 'pending' && !entry.replied) {
          entry.status = 'done';
          entry.replied = true;
          resolve({ role: 'assistant', content: '请求无人处理，已超时释放', tool_calls: null, _timedOut: true });
        }
      }, 30 * 60 * 1000);
      entry._hardTimeout = hardTimeout;
      res.on('close', () => {
        clearTimeout(hardTimeout);
        entry.clientGone = true;
        entry.streamingActive = false;
        // Keep the request in the pending pool so the panel can still reply
        // (the response will simply be dropped). Hard-timeout/cleanup will free it.
        entry.res = null;
        entry.resolve = () => {};
        entry.reject = () => {};
      });
    }).then((reply) => {
      clearTimeout(entry._hardTimeout);
      if (entry.clientGone) return;
      if (entry.res && (entry.res.writableEnded || entry.res.destroyed)) return;
      try {
        const payload = buildNonStreamingResponse(requestId, model || session.model, reply);
        res.json(payload);
        if (reply._timedOut) broadcast({ type: 'request_updated', id: requestId, status: 'done' });
      } catch (e) { /* client gone mid-write */ }
    }).catch(() => {
      try { res.status(500).json({ error: { message: 'internal error', type: 'server_error' } }); } catch (e) {}
    });
  }
});

// ============================================================
// File Upload Endpoint
// ============================================================
app.post('/upload', (req, res) => {
  const { file, filename: rawFilename } = req.body;
  if (!file) return res.status(400).json({ error: 'file is required (base64 string)' });

  let buffer, ext, mime;
  if (typeof file === 'string' && file.startsWith('data:')) {
    const matches = file.match(/^data:([^;]+);base64,(.+)$/);
    if (!matches) return res.status(400).json({ error: 'invalid data URI' });
    mime = matches[1];
    buffer = Buffer.from(matches[2], 'base64');
  } else {
    buffer = Buffer.from(file, 'base64');
    mime = 'application/octet-stream';
  }

  if (mime.startsWith('image/')) ext = mime.split('/')[1].replace('jpeg', 'jpg');
  else if (mime.startsWith('video/')) ext = mime.split('/')[1];
  else ext = 'bin';

  const filename = `${crypto.randomUUID()}.${ext}`;
  const filepath = path.join(UPLOAD_DIR, filename);
  fs.writeFile(filepath, buffer, (err) => {
    if (err) return res.status(500).json({ error: 'write failed' });
    res.json({ url: `/uploads/${filename}`, mime, filename });
  });
});

// ============================================================
// Health check
// ============================================================
app.get('/health', (req, res) => {
  res.json({ status: 'ok', sessions: sessions.size, requests: requests.size, timeout_sec: DEFAULT_TIMEOUT_SEC, uptime: process.uptime() });
});

// Config endpoint for the panel (server-side timeout settings)
app.get('/api/config', (req, res) => {
  res.json({ timeout_sec: DEFAULT_TIMEOUT_SEC, timeout_text: AUTO_REPLY_TEXT });
});

app.post('/api/config', (req, res) => {
  const { timeout_sec, timeout_text } = req.body;
  if (typeof timeout_sec === 'number' && timeout_sec > 0) DEFAULT_TIMEOUT_SEC = timeout_sec;
  if (typeof timeout_text === 'string' && timeout_text.trim()) AUTO_REPLY_TEXT = timeout_text.trim();
  // apply new default to sessions without explicit override
  for (const s of sessions.values()) {
    if (!s.timeoutOverride) s.timeoutSec = DEFAULT_TIMEOUT_SEC;
  }
  res.json({ timeout_sec: DEFAULT_TIMEOUT_SEC, timeout_text: AUTO_REPLY_TEXT });
});

// ============================================================
// HTTP Server
// ============================================================
const server = http.createServer(app);

// ============================================================
// WebSocket Server
// ============================================================
const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  wsClients.add(ws);
  console.log(`[WS] Panel connected (total: ${wsClients.size})`);

  // Send snapshot
  const snapshot = Array.from(sessions.values()).map(serializeSession);
  ws.send(JSON.stringify({ type: 'session_snapshot', sessions: snapshot }));

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      handleWSMessage(ws, msg);
    } catch (e) {
      ws.send(JSON.stringify({ type: 'error', message: 'invalid JSON' }));
    }
  });

  ws.on('close', () => {
    wsClients.delete(ws);
    console.log(`[WS] Panel disconnected (total: ${wsClients.size})`);
  });
  ws.on('error', () => wsClients.delete(ws));
});

// ============================================================
// WebSocket Message Handler
// ============================================================
function handleWSMessage(ws, msg) {
  switch (msg.type) {
    case 'accept_session': {
      const s = sessions.get(msg.id);
      if (!s) return sendErr(ws, 'session not found');
      if (s.status === 'done') return sendErr(ws, 'session already done');
      s.status = 'accepted';
      s.acceptedAt = Date.now();
      if (typeof msg.timeout_sec === 'number') s.timeoutSec = msg.timeout_sec;
      s.autoReplied = false;
      broadcast({ type: 'session_updated', session: serializeSession(s) });
      rejectPending(ws, { type: 'accept_ok', id: s.id });
      break;
    }

    case 'complete_session': {
      const s = sessions.get(msg.id);
      if (!s) return sendErr(ws, 'session not found');
      s.status = 'done';
      broadcast({ type: 'session_updated', session: serializeSession(s) });
      rejectPending(ws, { type: 'complete_ok', id: s.id });
      break;
    }

    case 'reply_text': {
      const s = sessions.get(msg.id);
      if (!s) return sendErr(ws, 'session not found');
      if (msg.mode === 'auto') {
        // auto-reply: mark session auto-replied and answer all pending
        s.autoReplied = true;
        doAutoReply(s);
        return rejectPending(ws, { type: 'reply_ok', id: s.id });
      }
      const entry = pickReplyTarget(s, msg.target);
      if (!entry) return sendErr(ws, 'no pending request in session');
      const content = msg.content || '';
      answerEntry(entry, { role: 'assistant', content, tool_calls: null }, msg.streamSpeed, ws);
      if (s.status === 'accepted') {
        // accepted session keeps accepting new messages; only one reply per request
      }
      break;
    }

    case 'reply_tool': {
      const s = sessions.get(msg.id);
      if (!s) return sendErr(ws, 'session not found');
      const entry = pickReplyTarget(s, msg.target);
      if (!entry) return sendErr(ws, 'no pending request');
      answerEntry(entry, { role: 'assistant', content: null, tool_calls: msg.tool_calls || [] }, 0, ws);
      break;
    }

    case 'reply_multimodal': {
      const s = sessions.get(msg.id);
      if (!s) return sendErr(ws, 'session not found');
      const entry = pickReplyTarget(s, msg.target);
      if (!entry) return sendErr(ws, 'no pending request');
      answerEntry(entry, { role: 'assistant', content: msg.content || [] }, 0, ws);
      break;
    }

    case 'stream_control': {
      const s = sessions.get(msg.id);
      if (!s) return;
      if (msg.action === 'stop') {
        const entry = currentEntry(s);
        if (entry && entry.streamingActive && entry.res && !entry.res.writableEnded && !entry.res.destroyed) {
          try { entry.res.end(); } catch (e) {}
          entry.streamingActive = false;
          entry.status = 'done';
        }
      }
      break;
    }

    case 'ping':
      ws.send(JSON.stringify({ type: 'pong' }));
      break;

    default:
      sendErr(ws, `unknown type: ${msg.type}`);
  }
}

function sendErr(ws, message) {
  try { ws.send(JSON.stringify({ type: 'error', message })); } catch (e) {}
}
function rejectPending(ws, data) {
  try { ws.send(JSON.stringify(data)); } catch (e) {}
}

// pick the request inside a session to reply to
function currentEntry(s) {
  // latest pending non-replied
  for (let i = s.requestIds.length - 1; i >= 0; i--) {
    const e = requests.get(s.requestIds[i]);
    if (e && e.status === 'pending' && !e.replied) return e;
  }
  return null;
}
function pickReplyTarget(s, target) {
  const pendings = s.requestIds.map(id => requests.get(id)).filter(Boolean).filter(e => e.status === 'pending' && !e.replied);
  if (!pendings.length) return null;
  if (target === 'latest') return pendings[pendings.length - 1];
  return pendings[0];
}

/**
 * Answer a single request entry with the given assistant reply.
 */
function answerEntry(entry, reply, streamSpeed, ws, opts) {
  if (!entry || entry.replied) return;
  opts = opts || {};
  entry.replied = true;
  entry.status = 'done';
  if (entry._hardTimeout) clearTimeout(entry._hardTimeout);

  const s = sessions.get(entry.sessionId);
  if (s) {
    // record the reply as a session item (human reply)
    s.items.push({
      type: 'msg',
      key: 'human:' + (Date.now() + Math.random()),
      role: 'human',
      content: reply.content,
      tool_calls: reply.tool_calls || null,
      seq: nextSeq(),
      addedAt: Date.now(),
      autoReply: s.autoReplied || !!opts.keepAutoReplied,
    });
    // Auto-reply keeps the timer consumed; real human reply reopens the window.
    if (opts.keepAutoReplied) {
      s.autoReplied = true;
    } else {
      s.autoReplied = false;
      s.acceptedAt = Date.now();
    }
    broadcast({ type: 'session_updated', session: serializeSession(s) });
  }

  if (entry.stream && entry.streamingActive) {
    if (reply.content && !reply.tool_calls) {
      sendStreamingText(entry, typeof reply.content === 'string' ? reply.content : '', streamSpeed || 5);
    } else if (reply.tool_calls && reply.tool_calls.length) {
      sendStreamingToolCalls(entry, reply.tool_calls);
    } else if (Array.isArray(reply.content)) {
      // multimodal: single chunk then end
      if (entry.res && !entry.res.writableEnded && !entry.res.destroyed) {
        sendSSEChunk(entry.res, entry.id, entry.model, { content: reply.content }, 'stop');
        try { entry.res.end(); } catch (e) {}
      }
      entry.streamingActive = false;
    } else {
      try { if (entry.res && !entry.res.writableEnded) { entry.res.write('data: [DONE]\n\n'); entry.res.end(); } } catch (e) {}
      entry.streamingActive = false;
    }
  } else if (entry.resolve) {
    entry.resolve(reply);
  }

  if (ws) rejectPending(ws, { type: 'reply_ok', id: entry.id, sessionId: entry.sessionId });
  broadcast({ type: 'request_updated', id: entry.id, sessionId: entry.sessionId, status: 'done' });
}

/**
 * Auto-reply every pending request in the session with the timeout text.
 */
function doAutoReply(s) {
  const pendings = s.requestIds.map(id => requests.get(id)).filter(Boolean).filter(e => e.status === 'pending' && !e.replied);
  if (!pendings.length) { s.autoReplied = true; return; }
  s.autoReplied = true;
  pendings.forEach(entry => {
    answerEntry(entry, { role: 'assistant', content: AUTO_REPLY_TEXT, tool_calls: null }, 5, null, { keepAutoReplied: true });
  });
}

// ============================================================
// SSE Helpers
// ============================================================
function sendSSEChunk(res, id, model, delta, finishReason) {
  if (res.writableEnded || res.destroyed) return false;
  try {
    const chunk = {
      id,
      object: 'chat.completion.chunk',
      created: Math.floor(Date.now() / 1000),
      model: model || 'manual-ai',
      choices: [{ index: 0, delta, finish_reason: finishReason || null }],
    };
    res.write(`data: ${JSON.stringify(chunk)}\n\n`);
    return true;
  } catch (e) { return false; }
}

function sendStreamingText(entry, text, speed) {
  const res = entry.res;
  if (!res || res.writableEnded || res.destroyed) return;
  const baseDelay = Math.max(15, 350 - speed * 35);
  let idx = 0;
  function sendNext() {
    if (!entry.streamingActive || entry.clientGone || res.writableEnded || res.destroyed || idx >= text.length) {
      try {
        if (!res.writableEnded && !res.destroyed) {
          res.write('data: [DONE]\n\n');
          res.end();
        }
      } catch (e) {}
      entry.streamingActive = false;
      return;
    }
    const chunkSize = baseDelay > 100 ? 1 : (Math.random() < 0.3 ? 2 : 1);
    const chars = text.slice(idx, idx + chunkSize);
    idx += chunkSize;
    if (!sendSSEChunk(res, entry.id, entry.model, { content: chars }, null)) {
      entry.streamingActive = false;
      return;
    }
    const jitter = (Math.random() - 0.5) * 0.3;
    const delay = Math.max(10, baseDelay * (1 + jitter));
    entry._streamTimer = setTimeout(sendNext, delay);
  }
  sendNext();
}

function sendStreamingToolCalls(entry, toolCalls) {
  const res = entry.res;
  if (!res || res.writableEnded || res.destroyed) return;
  toolCalls.forEach((tc, i) => {
    const args = typeof tc.function?.arguments === 'object'
      ? JSON.stringify(tc.function.arguments)
      : (tc.function?.arguments || '{}');
    try {
      sendSSEChunk(res, entry.id, entry.model, {
        tool_calls: [{
          index: i,
          id: tc.id || `call_${crypto.randomUUID().slice(0, 8)}`,
          type: 'function',
          function: { name: tc.function?.name || '', arguments: '' },
        }],
      }, null);
      sendSSEChunk(res, entry.id, entry.model, {
        tool_calls: [{ index: i, function: { arguments: args } }],
      }, null);
    } catch (e) {}
  });
  try {
    sendSSEChunk(res, entry.id, entry.model, {}, 'tool_calls');
    res.write('data: [DONE]\n\n');
    res.end();
  } catch (e) {}
  entry.streamingActive = false;
}

// ============================================================
// Response Builder
// ============================================================
function buildNonStreamingResponse(id, model, reply) {
  return {
    id,
    object: 'chat.completion',
    created: Math.floor(Date.now() / 1000),
    model: model || 'manual-ai',
    choices: [{
      index: 0,
      message: {
        role: 'assistant',
        content: reply.content || null,
        tool_calls: reply.tool_calls || null,
      },
      finish_reason: reply.tool_calls ? 'tool_calls' : 'stop',
    }],
    usage: { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 },
  };
}

// ============================================================
// Broadcast & Serialize
// ============================================================
function broadcast(data) {
  const msg = JSON.stringify(data);
  for (const ws of wsClients) {
    try { ws.send(msg); } catch (e) { wsClients.delete(ws); }
  }
}

function serializeSession(s) {
  return {
    id: s.id,
    model: s.model,
    status: s.status,
    createdAt: s.createdAt,
    acceptedAt: s.acceptedAt,
    timeoutSec: s.timeoutSec,
    autoReplied: s.autoReplied,
    tools: (s.tools || []).map(t => {
      const fn = t.function || t;
      return { name: fn.name, description: fn.description || '', parameters: fn.parameters || null };
    }),
    items: s.items.map(i => ({
      type: i.type,
      seq: i.seq,
      role: i.role,
      content: i.content,
      tool_calls: i.tool_calls || null,
      autoReply: i.autoReply || false,
      addedAt: i.addedAt,
    })),
    requestIds: s.requestIds,
  };
}

function serializeRequest(entry, previewText) {
  return {
    id: entry.id,
    sessionId: entry.sessionId,
    model: entry.model,
    status: entry.status,
    stream: entry.stream,
    msgCount: (entry.messages || []).length,
    toolCount: (entry.tools || []).length,
    mediaCount: countMedia(entry.messages),
    previewText,
    createdAt: entry.createdAt,
  };
}

function countPending() {
  let n = 0;
  for (const e of requests.values()) if (e.status === 'pending') n++;
  return n;
}

// ============================================================
// Timeout engine — auto-reply accepted sessions that went quiet
// ============================================================
setInterval(() => {
  if (!wsClients.size) return; // only meaningful while a panel is watching
  const now = Date.now();
  for (const s of sessions.values()) {
    if (s.status !== 'accepted') continue;
    if (s.autoReplied) continue;
    if (!s.acceptedAt) continue;
    const timeSec = sessionTimeoutSec(s);
    const deadline = s.acceptedAt + timeSec * 1000;
    if (now >= deadline) {
      s.autoReplied = true;
      doAutoReply(s);
      broadcast({ type: 'session_updated', session: serializeSession(s) });
      console.log(`[AUTO] session ${s.id} auto-replied after ${timeSec}s`);
    }
  }
}, 1000);

// ============================================================
// Periodic cleanup
// ============================================================
setInterval(() => {
  const now = Date.now();
  for (const [id, s] of sessions.entries()) {
    if (s.status === 'done' && (now - s.createdAt) > CLEANUP_DONE_MS) {
      broadcast({ type: 'session_removed', id });
      sessions.delete(id);
    } else if (s.status === 'unaccepted' && (now - s.createdAt) > IDLE_STALE_MS) {
      broadcast({ type: 'session_removed', id });
      sessions.delete(id);
    }
  }
  for (const [id, entry] of requests.entries()) {
    if (entry.status === 'done' && (now - entry.createdAt) > 60 * 60 * 1000) {
      requests.delete(id);
    }
  }
}, 60000);

// ============================================================
// Start
// ============================================================
server.listen(PORT, () => {
  console.log(`
  ==============================================
    Manual AI Proxy 已启动
    API:   http://localhost:${PORT}/v1/chat/completions
    Panel: http://localhost:${PORT}
    WS:    ws://localhost:${PORT}/ws
    超时自动回复: ${DEFAULT_TIMEOUT_SEC}s
  ==============================================
  `);
});