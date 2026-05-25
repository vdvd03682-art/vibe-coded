const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const fs = require('fs');
const mc = require('minecraft-protocol');
require('dotenv').config();

// State and Configuration
const configPath = path.join(__dirname, 'config.json');
let config = {
  username: '2b2t_queue_user',
  targetHost: 'connect.2b2t.org',
  targetPort: 25565,
  localPort: 25565,
  discordWebhook: '',
  notificationThreshold: 10,
  alertOnJoin: true,
  discordUpdateInterval: 15
};

const state = {
  status: 'offline', // offline, authenticating, queuing, playing
  proxyServerStatus: 'offline',
  queuePosition: null,
  eta: null,
  speed: 0,
  clientConnected: false,
  readyForHandover: false,
  msaCode: null,
  history: [] // [{ time: number, position: number }]
};

let queueBot = null;
let proxyServer = null;
let activeRemoteClient = null;
let activeLocalClient = null;
let reconnectTimeout = null;
let shouldQueue = false;
let manualStopInProgress = false;
let queueSessionId = 0;
let reconnectAttemptCount = 0;
let alertSent = false;
let lastDiscordUpdateTime = 0;
let lastMovementDiscordUpdateTime = 0;
let lastMovementPosition = null;
let webSockets = new Set();
let queueDebugSamples = 0;
let lastEtaLabel = null;
let connectAttemptIndex = 0;
const mcProtocolVersion = process.env.MC_VERSION || false;
let queueMode = null;
let lastPriorityEtaAt = 0;

function toSafePort(value, fallback) {
  const parsed = Number.parseInt(value, 10);
  if (Number.isInteger(parsed) && parsed >= 1 && parsed <= 65535) {
    return parsed;
  }
  return fallback;
}

// Load Config
function loadConfig() {
  if (fs.existsSync(configPath)) {
    try {
      const raw = fs.readFileSync(configPath, 'utf8').replace(/^\uFEFF/, '');
      const data = JSON.parse(raw);
      config = { ...config, ...data };
      console.log('Loaded configuration settings from config.json');
    } catch (e) {
      console.error('Failed to parse config.json:', e);
    }
  }
}
 // Global uncaughtException handler to swallow cookie_request decoder errors
process.on('uncaughtException', (err) => {
  if (/cookie_request/i.test(String(err))) {
    log('warning', 'Ignored cookie_request decode error (global handler).');
    return;
  }
  console.error('Uncaught Exception:', err);
});

// Save Config
function saveConfig() {
  try {
    fs.writeFileSync(configPath, JSON.stringify(config, null, 2), 'utf8');
    console.log('Saved configuration settings to config.json');
  } catch (e) {
    console.error('Failed to save config.json:', e);
  }
}

// Logging Utility
function log(level, text) {
  const timestamp = new Date().toLocaleTimeString();
  console.log(`[${timestamp}] [${level.toUpperCase()}] ${text}`);
  
  const payload = { level, text };
  broadcast('log', payload);
}

// WS Broadcast Helper
function broadcast(type, payload) {
  const msg = JSON.stringify({ type, payload });
  for (const ws of webSockets) {
    if (ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(msg);
      } catch (err) {
        console.error(`WebSocket send failed: ${err.message}`);
        webSockets.delete(ws);
        try {
          ws.close();
        } catch (_) {
          // no-op
        }
      }
    }
  }
}

// Send Current State to Client
function sendState(ws) {
  const currentState = {
    status: state.status,
    proxyServerStatus: state.proxyServerStatus,
    queuePosition: state.queuePosition,
    eta: state.eta,
    speed: state.speed,
    username: config.username,
    targetHost: config.targetHost,
    targetPort: config.targetPort,
    localPort: config.localPort,
    discordWebhook: config.discordWebhook,
    notificationThreshold: config.notificationThreshold,
    alertOnJoin: config.alertOnJoin,
    discordUpdateInterval: config.discordUpdateInterval,
    clientConnected: state.clientConnected,
    readyForHandover: state.readyForHandover,
    msaCode: state.msaCode
  };
  if (ws.readyState !== WebSocket.OPEN) {
    return;
  }
  try {
    ws.send(JSON.stringify({ type: 'stateUpdate', payload: currentState }));
  } catch (err) {
    console.error(`Failed to send state to client: ${err.message}`);
  }
}

// Discord Webhook integration
async function sendDiscordNotification(content) {
  const webhook = (config.discordWebhook || '').trim();
  if (!webhook) {
    log('warning', 'Discord webhook is empty. Set it in Settings to enable notifications.');
    return;
  }
  
  try {
    const res = await fetch(webhook, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content }),
      redirect: 'follow'
    });
    const body = await res.text();
    if (!res.ok) {
      log('error', `Discord webhook failed (${res.status}): ${body || 'No response body'}`);
      return;
    }
    log('success', `Discord notification sent (HTTP ${res.status}).`);
  } catch (e) {
    log('error', `Failed to send Discord notification: ${e.message}`);
  }
}

// Calculate Queue Speed & ETA
function updateQueueStats(position) {
  const previousPosition = state.queuePosition;
  state.queuePosition = position;
  const now = Date.now();
  
  state.history.push({ time: now, position });
  
  // Keep last 15 entries
  if (state.history.length > 15) {
    state.history.shift();
  }
  
  if (state.history.length >= 2) {
    const oldest = state.history[0];
    const newest = state.history[state.history.length - 1];
    
    const timeDiffMinutes = (newest.time - oldest.time) / 60000; // ms to minutes
    const posDiff = oldest.position - newest.position;
    
    if (timeDiffMinutes > 0.05) { // Ensure at least 3 seconds between updates
      if (posDiff > 0) {
        state.speed = posDiff / timeDiffMinutes;
        const etaMinutes = newest.position / state.speed;
        
        if (etaMinutes < 60) {
          state.eta = `${Math.round(etaMinutes)}m`;
        } else {
          const hours = Math.floor(etaMinutes / 60);
          const mins = Math.round(etaMinutes % 60);
          state.eta = `${hours}h ${mins}m`;
        }
      } else {
        state.speed = 0;
        state.eta = 'Waiting for movement...';
      }
    }
  } else {
    state.speed = 0;
    state.eta = 'Calculating...';
  }
  
  broadcast('queueUpdate', {
    position: state.queuePosition,
    eta: state.eta,
    speed: state.speed
  });

  // Check Webhook Threshold
  if (position <= config.notificationThreshold && !alertSent) {
    alertSent = true;
    log('info', `Queue position (${position}) is below threshold! Sending Discord notification...`);
    sendDiscordNotification(`⚠️ **2B2T Queue Alert**: You are at position **${position}**! Connect your Minecraft client to \`localhost:25565\` now.`);
  } else if (position > config.notificationThreshold) {
    alertSent = false; // Reset if queue rises
  }

  // Periodic Status Update
  const nowTime = Date.now();
  if (config.discordUpdateInterval > 0 && (nowTime - lastDiscordUpdateTime >= config.discordUpdateInterval * 60000)) {
    lastDiscordUpdateTime = nowTime;
    log('info', `Sending scheduled Discord status update (Interval: ${config.discordUpdateInterval}m)...`);
    sendDiscordNotification(`📊 **2B2T Queue Status**: Position **${position}** | Speed: **${state.speed.toFixed(1)} pos/min** | ETA: **${state.eta}**`);
  }

  const moved = previousPosition !== null && position !== previousPosition;
  if (moved && position !== lastMovementPosition && (nowTime - lastMovementDiscordUpdateTime >= 15000)) {
    const direction = position < previousPosition ? 'down' : 'up';
    const delta = Math.abs(previousPosition - position);
    lastMovementDiscordUpdateTime = nowTime;
    lastMovementPosition = position;
    sendDiscordNotification(
      `🚦 **Queue Moved**: **${previousPosition} → ${position}** (${direction} ${delta}) | Speed: **${state.speed.toFixed(1)} pos/min** | ETA: **${state.eta || 'Calculating...'}**`
    );
  }
}

function extractQueuePositionFromText(text) {
  if (!text) return null;
  const clean = String(text).replace(/§[0-9A-FK-OR]/gi, '').trim();
  const match =
    clean.match(/\bposition in queue\b\s*[:#-]?\s*(\d{1,6})\b/i) ||
    clean.match(/\bqueue position\b\s*[:#-]?\s*(\d{1,6})\b/i) ||
    clean.match(/\bpos(?:ition)?\b\s*[:#-]?\s*(\d{1,6})\b/i);
  if (!match) return null;
  const parsed = Number.parseInt(match[1], 10);
  if (!Number.isInteger(parsed)) return null;
  if (parsed < 1 || parsed > 250000) return null;
  return parsed;
}

function extractTabHeaderPosition(data) {
  try {
    const raw = JSON.stringify(data);
    const match =
      raw.match(/Position in queue[^0-9]{0,20}(\d{1,6})/i) ||
      raw.match(/Queue Position[^0-9]{0,20}(\d{1,6})/i) ||
      raw.match(/position[^0-9]{0,20}(\d{1,6})/i);
    if (!match) return null;
    const parsed = Number.parseInt(match[1], 10);
    if (!Number.isInteger(parsed)) return null;
    if (parsed < 1 || parsed > 250000) return null;
    return parsed;
  } catch (_) {
    return null;
  }
}

function extractEstimatedWaitFromText(text) {
  if (!text) return null;
  const clean = String(text).replace(/§[0-9A-FK-OR]/gi, '').trim();
  const match = clean.match(/\b(?:non-priority|priority)?\s*queue\s*estimated\s*wait\s*:\s*([0-9]+[smhd](?:\s*[0-9]+[smhd])*)\b/i);
  return match ? match[1].replace(/\s+/g, ' ') : null;
}

function flattenChatLike(value, out = []) {
  if (value == null) return out;
  if (typeof value === 'string') {
    out.push(value);
    return out;
  }
  if (Array.isArray(value)) {
    for (const v of value) flattenChatLike(v, out);
    return out;
  }
  if (typeof value !== 'object') return out;

  if (typeof value.text === 'string') out.push(value.text);
  if (typeof value.translate === 'string') out.push(value.translate);
  if (typeof value.value === 'string') out.push(value.value);
  if (value.extra) flattenChatLike(value.extra, out);
  if (value.with) flattenChatLike(value.with, out);
  if (value.content) flattenChatLike(value.content, out);
  if (value.value && typeof value.value === 'object') flattenChatLike(value.value, out);
  if (value.type && value.value) flattenChatLike(value.value, out);
  return out;
}

function tryHandleQueueText(text) {
  const wait = extractEstimatedWaitFromText(text);
  if (wait) {
    const cleanText = String(text).replace(/§[0-9A-FK-OR]/gi, '').trim();
    const isPriorityEta = /priority queue estimated wait/i.test(cleanText);
    const isNonPriorityEta = /non-priority queue estimated wait/i.test(cleanText);
    if (isPriorityEta) {
      queueMode = 'priority';
      lastPriorityEtaAt = Date.now();
    } else if (isNonPriorityEta) {
      if (queueMode === 'priority' && Date.now() - lastPriorityEtaAt < 60000) {
        return false;
      }
      queueMode = 'non-priority';
    }

    if (state.eta !== wait) {
      state.eta = wait;
    }
    broadcast('queueUpdate', {
      position: state.queuePosition,
      eta: state.eta,
      speed: state.speed
    });

    const etaLabel = `${state.queuePosition || '--'}|${wait}`;
    if (etaLabel !== lastEtaLabel) {
      lastEtaLabel = etaLabel;
      log('info', `[Queue ETA] ${wait}`);
    }
  }

  const position = extractQueuePositionFromText(text);
  if (position !== null) {
    updateQueueStats(position);
    log('info', `[Queue Parsed] Position ${position} | Source: ${String(text).slice(0, 140)}`);
    return true;
  }
  return false;
}

// Background Queue Bot
function startQueueBot() {
  if (queueBot) return;
  if (reconnectTimeout) {
    clearTimeout(reconnectTimeout);
    reconnectTimeout = null;
  }
  
  shouldQueue = true;
  manualStopInProgress = false;
  queueSessionId += 1;
  const currentSessionId = queueSessionId;
  state.status = 'authenticating';
  state.readyForHandover = false;
  state.msaCode = null;
  
  broadcast('stateUpdate', { status: state.status, msaCode: null });
  log('info', `Launching background queue bot for ${config.username}...`);
  
  try {
    const selectedHost = config.targetHost;
    // Do not rotate hosts; always use the configured target host.

    log('info', `Queue connect attempt #${reconnectAttemptCount + 1} using host: ${selectedHost}`);
    queueBot = mc.createClient({
      host: selectedHost,
      port: config.targetPort,
      username: config.username,
      auth: 'microsoft',
      version: mcProtocolVersion,
      connectTimeout: 60000,
      onMsaCode: (codeData) => {
        state.msaCode = codeData;
        broadcast('msaCode', codeData);
        log('warning', `Microsoft Device Login code generated: ${codeData.user_code}`);
        log('warning', `Please open ${codeData.verification_uri} and authenticate.`);
      }
    });

    queueBot.on('connect', () => {
      if (currentSessionId !== queueSessionId) return;
      reconnectAttemptCount = 0;
      log('info', 'Successfully established socket connection to 2B2T network.');
    });

    queueBot.on('login', () => {
      if (currentSessionId !== queueSessionId) return;
      state.status = 'queuing';
      state.readyForHandover = false;
      state.msaCode = null;
      state.history = [];
      broadcast('stateUpdate', { status: state.status, msaCode: null });
      log('success', `Queue bot successfully authenticated as ${queueBot.username}. Entered queue.`);
      if (config.alertOnJoin) {
        sendDiscordNotification(`Queue bot connected as ${config.username}. Queue tracking is now active.`);
      }
    });

    // Handle parsed chat messages
    queueBot.on('message', (jsonMsg) => {
      if (currentSessionId !== queueSessionId) return;
      const text = jsonMsg.toString().trim();
      if (/Connected to the server\./i.test(text)) {
        state.readyForHandover = true;
        log('success', 'Queue finished. Local proxy handover is now allowed.');
        broadcast('stateUpdate', { readyForHandover: true });
      }
      tryHandleQueueText(text);
      
      // Log chat to terminal if it looks like server info or status
      if (text.toLowerCase().includes('queue') || text.toLowerCase().includes('position') || text.toLowerCase().includes('connecting')) {
        log('info', `[Server Chat] ${text}`);
      }
    });

    // Fallback parser: some servers send queue info via system/action bar packets.
    queueBot.on('packet', (data, meta) => {
      if (currentSessionId !== queueSessionId) return;
      if (meta.state !== 'play') return;
      if (meta.name === 'playerlist_header') {
        const tabPos = extractTabHeaderPosition(data);
        if (tabPos !== null) {
          updateQueueStats(tabPos);
          log('info', `[Queue Parsed] Position ${tabPos} | Source: playerlist_header`);
        }
        return;
      }
      if (!['system_chat', 'player_chat', 'disguised_chat', 'action_bar', 'chat'].includes(meta.name)) return;
      try {
        let parsed = false;
        const candidates = [
          data?.formattedMessage,
          data?.plainMessage,
          data?.message,
          data?.content,
          data?.text,
          data
        ];

        for (const candidate of candidates) {
          if (!candidate) continue;
          if (typeof candidate === 'string') {
            parsed = tryHandleQueueText(candidate) || parsed;
          } else if (typeof candidate === 'object') {
            parsed = tryHandleQueueText(JSON.stringify(candidate)) || parsed;
            const flattened = flattenChatLike(candidate);
            for (const piece of flattened) {
              parsed = tryHandleQueueText(piece) || parsed;
            }
            if (typeof candidate.text === 'string') parsed = tryHandleQueueText(candidate.text) || parsed;
            if (Array.isArray(candidate.extra)) {
              for (const part of candidate.extra) {
                if (typeof part?.text === 'string') parsed = tryHandleQueueText(part.text) || parsed;
              }
            }
          }
        }

        if (!parsed && queueDebugSamples < 30) {
          queueDebugSamples += 1;
          log('info', `[Queue Debug ${queueDebugSamples}] packet=${meta.name} data=${JSON.stringify(data).slice(0, 500)}`);
        }
      } catch (err) {
        log('error', `Queue packet parse error: ${err.message}`);
      }
    });

    queueBot.on('end', (reason) => {
      if (currentSessionId !== queueSessionId) return;
      queueBot = null;
      state.queuePosition = null;
      state.eta = null;
      state.speed = 0;
      
      if (state.status === 'playing') {
        log('info', 'Queue bot closed connection for player handover.');
      } else {
        log('warning', `Queue bot disconnected: ${reason}`);
        state.status = 'offline';
        broadcast('stateUpdate', { status: state.status });
        
        // Auto-reconnect if we should be queuing
        if (shouldQueue && !manualStopInProgress) {
          reconnectAttemptCount += 1;
          const delayMs = Math.min(60000, 5000 * Math.max(1, reconnectAttemptCount));
          log('info', `Attempting to reconnect queue bot in ${Math.round(delayMs / 1000)} seconds...`);
          reconnectTimeout = setTimeout(startQueueBot, delayMs);
        }
      }
    });

    queueBot.on('error', (err) => {
      if (currentSessionId !== queueSessionId) return;
      const details = err?.message || err?.code || err?.name || 'Unknown error';
      if (/cookie_request/i.test(String(details))) return;
      log('error', `Queue bot encountered an error: ${details}`);
      if (/does the account own minecraft/i.test(String(details))) {
        shouldQueue = false;
        if (reconnectTimeout) {
          clearTimeout(reconnectTimeout);
          reconnectTimeout = null;
        }
        state.status = 'offline';
        broadcast('stateUpdate', { status: state.status });
        log('error', 'Auth/profile failed. Set Settings > Username to your Microsoft account email, then start queue again.');
      }
      if (String(details).toUpperCase().includes('ETIMEDOUT')) {
        log('warning', 'Connection timed out. Will retry with alternate 2b2t host on next reconnect attempt.');
      }
    });
    
  } catch (e) {
    log('error', `Failed to initialize Minecraft client connection: ${e.message}`);
    state.status = 'offline';
    broadcast('stateUpdate', { status: state.status });
  }
}

function stopQueueBot() {
  shouldQueue = false;
  manualStopInProgress = true;
  queueSessionId += 1;
  if (reconnectTimeout) {
    clearTimeout(reconnectTimeout);
    reconnectTimeout = null;
  }
  
  if (queueBot) {
    log('info', 'Stopping queue bot...');
    queueBot.end('Stopped by user');
    queueBot = null;
  }
  
  state.status = 'offline';
  state.queuePosition = null;
  state.eta = null;
  state.speed = 0;
  state.readyForHandover = false;
  state.msaCode = null;
  queueMode = null;
  lastPriorityEtaAt = 0;
  lastMovementPosition = null;
  lastMovementDiscordUpdateTime = 0;
  lastEtaLabel = null;
  
  broadcast('stateUpdate', { status: state.status, msaCode: null });
  broadcast('queueUpdate', { position: null, eta: null, speed: 0 });
}

// Local Proxy Server
function startProxyServer() {
  if (proxyServer) return;
  
  log('info', `Starting local proxy server on port ${config.localPort}...`);
  
  try {
    proxyServer = mc.createServer({
      host: '127.0.0.1',
      port: config.localPort,
      version: mcProtocolVersion,
      'online-mode': false // Offline-mode local server, we bridge auth manually
    });

    proxyServer.on('login', (localClient) => {
      log('success', `Local player client '${localClient.username}' connected to proxy server.`);
// Wait until the queue finishes; the dashboard will show readyForHandover = true
if (!state.readyForHandover) {
  localClient.end('Still in queue. Wait for queue completion before joining localhost:25565.');
        log('warning', 'Rejected local client: queue handover not ready yet.');
        return;
      }
      
      // Only allow one local connection at a time
      if (activeLocalClient) {
        log('warning', 'Another client attempted to connect. Rejecting connection...');
        localClient.end('Proxy is already in use by another client.');
        return;
      }
      
      activeLocalClient = localClient;
      state.clientConnected = true;
      state.status = 'playing';
      broadcast('stateUpdate', { clientConnected: true, status: 'playing' });
      
      // Stop background queue bot to release lock and session
      const botWasQueuing = queueBot !== null;
      if (queueBot) {
        log('info', 'Queue bot running. Closing connection to trigger grace period handover...');
        queueBot.end('Handover to local client');
        queueBot = null;
      }
      
      log('info', `Initiating real-time connection to ${config.targetHost}:${config.targetPort}...`);
      
      // Create outbound client to 2B2T using same credentials
      const remoteClient = mc.createClient({
        host: config.targetHost,
        port: config.targetPort,
        username: config.username,
        auth: 'microsoft',
        version: mcProtocolVersion
      });
      
      activeRemoteClient = remoteClient;
      // Suppress cookie_request decoder errors from remote client
      remoteClient.on('error', (err) => {
        const details = err?.message || err?.code || err?.name || '';
        if (/cookie_request/i.test(String(details))) {
          log('warning', 'Ignored cookie_request error from remote client.');
          return;
        }
        log('error', `Remote client error: ${details}`);
      });
      
      // Bridge communication
      localClient.on('packet', (data, meta) => {
        if (remoteClient.state === 'play' && meta.state === 'play') {
          if (meta.name === 'cookie_response') return;
          remoteClient.write(meta.name, data);
        }
      });
      
      remoteClient.on('packet', (data, meta) => {
        if (localClient.state === 'play' && meta.state === 'play') {
          if (meta.name === 'cookie_request') {
            // Ignore cookie_request packets introduced in newer Minecraft versions
            return;
          }
          if (meta.name === 'disconnect') {
            log('warning', `Disconnected from 2b2t by server: ${data.reason}`);
            localClient.end(data.reason);
            return;
          }
          localClient.write(meta.name, data);
        }
      });
      
      // Clean up connections on disconnect
      localClient.on('end', () => {
        log('info', 'Local client disconnected.');
        cleanupHandover();
        
        // Spin back up the background queue bot to maintain position
        if (botWasQueuing && shouldQueue) {
          log('info', 'Automatically restarting background queue bot to maintain queue position...');
          startQueueBot();
        }
      });
      
      remoteClient.on('end', (reason) => {
        log('warning', `Remote server closed connection: ${reason}`);
        localClient.end(reason);
        cleanupHandover();
      });
      
      localClient.on('error', (err) => {
        log('error', `Local client connection error: ${err.message}`);
      });
      
      remoteClient.on('error', (err) => {
        log('error', `Remote client connection error: ${err.message}`);
        localClient.end(`Remote connection error: ${err.message}`);
        cleanupHandover();
      });
    });

    proxyServer.on('error', (err) => {
      log('error', `Proxy server error: ${err.message}`);
      state.proxyServerStatus = 'offline';
      broadcast('stateUpdate', { proxyServerStatus: 'offline' });
    });

    state.proxyServerStatus = 'online';
    broadcast('stateUpdate', { proxyServerStatus: 'online' });
    log('success', `Proxy server running successfully. Connect to 'localhost:${config.localPort}' in Minecraft.`);
    
  } catch (e) {
    log('error', `Failed to start local proxy server: ${e.message}`);
    state.proxyServerStatus = 'offline';
    broadcast('stateUpdate', { proxyServerStatus: 'offline' });
  }
}

function cleanupHandover() {
  activeLocalClient = null;
  activeRemoteClient = null;
  state.clientConnected = false;
  state.status = 'offline';
  broadcast('stateUpdate', { clientConnected: false, status: 'offline' });
}

// HTTP and WebSockets Server setup
const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });
app.use(express.json());

// Serve public directory
app.use(express.static(path.join(__dirname, 'public')));

function getStateSnapshot() {
  return {
    status: state.status,
    proxyServerStatus: state.proxyServerStatus,
    queuePosition: state.queuePosition,
    eta: state.eta,
    speed: state.speed,
    username: config.username,
    targetHost: config.targetHost,
    targetPort: config.targetPort,
    localPort: config.localPort,
    clientConnected: state.clientConnected,
    discordUpdateInterval: config.discordUpdateInterval,
    notificationThreshold: config.notificationThreshold
  };
}

// REST-like API for external control
app.get('/api/state', (_req, res) => {
  res.json(getStateSnapshot());
});

app.post('/api/start', (_req, res) => {
  startQueueBot();
  res.json({ ok: true, action: 'startQueue' });
});

app.post('/api/stop', (_req, res) => {
  stopQueueBot();
  res.json({ ok: true, action: 'stopQueue' });
});

app.post('/api/ping-discord', (_req, res) => {
  const statusText = state.status === 'queuing'
    ? `Position ${state.queuePosition !== null ? state.queuePosition : 'Connecting...'} | Speed ${state.speed.toFixed(1)} pos/min | ETA ${state.eta || 'Calculating...'}`
    : `Status ${state.status.toUpperCase()}`;
  sendDiscordNotification(`2B2T Queue Status Update: ${statusText}`);
  res.json({ ok: true, action: 'pingDiscord' });
});

app.post('/api/settings', (req, res) => {
  const incoming = req.body || {};
  const incomingWebhook = (incoming.discordWebhook || '').trim();
  const sanitizedSettings = {
    ...incoming,
    targetPort: toSafePort(incoming.targetPort, config.targetPort),
    localPort: toSafePort(incoming.localPort, config.localPort),
    notificationThreshold: Math.max(1, Number.parseInt(incoming.notificationThreshold, 10) || config.notificationThreshold),
    discordUpdateInterval: Math.max(0, Number.parseInt(incoming.discordUpdateInterval, 10) || 0),
    discordWebhook: incomingWebhook || config.discordWebhook
  };
  const portChanged = sanitizedSettings.localPort !== config.localPort;
  config = { ...config, ...sanitizedSettings };
  saveConfig();
  broadcast('stateUpdate', getStateSnapshot());
  if (portChanged) {
    if (proxyServer) {
      proxyServer.close();
      proxyServer = null;
    }
    startProxyServer();
  }
  res.json({ ok: true, settings: getStateSnapshot() });
});

// WS Message router
wss.on('connection', (ws) => {
  webSockets.add(ws);
  
  // Send state on join
  sendState(ws);
  
  ws.on('message', (message) => {
    try {
      const msg = JSON.parse(message);
      
      switch (msg.type) {
        case 'getState':
          sendState(ws);
          break;
          
        case 'startQueue':
          startQueueBot();
          break;
          
        case 'stopQueue':
          stopQueueBot();
          break;
          
        case 'saveSettings':
          const newSettings = msg.payload;
          const incomingWebhook = (newSettings.discordWebhook || '').trim();
          
          // Check if port changed
          const sanitizedSettings = {
            ...newSettings,
            targetPort: toSafePort(newSettings.targetPort, config.targetPort),
            localPort: toSafePort(newSettings.localPort, config.localPort),
            notificationThreshold: Math.max(1, Number.parseInt(newSettings.notificationThreshold, 10) || config.notificationThreshold),
            discordUpdateInterval: Math.max(0, Number.parseInt(newSettings.discordUpdateInterval, 10) || 0),
            // Prevent accidental clearing from blank UI submits.
            discordWebhook: incomingWebhook || config.discordWebhook
          };
          const portChanged = sanitizedSettings.localPort !== config.localPort;
          
          config = { ...config, ...sanitizedSettings };
          saveConfig();
          
          broadcast('stateUpdate', {
            username: config.username,
            targetHost: config.targetHost,
            targetPort: config.targetPort,
            localPort: config.localPort,
            discordWebhook: config.discordWebhook,
            notificationThreshold: config.notificationThreshold,
            alertOnJoin: config.alertOnJoin,
            discordUpdateInterval: config.discordUpdateInterval
          });
          
          if (portChanged) {
            log('info', 'Proxy port changed. Restarting local proxy server...');
            if (proxyServer) {
              proxyServer.close();
              proxyServer = null;
            }
            startProxyServer();
          }
          
          ws.send(JSON.stringify({ type: 'settingsSaved', payload: {} }));
          break;

        case 'pingDiscord':
          log('info', 'Manual Discord status ping requested by user.');
          const statusText = state.status === 'queuing' 
            ? `Position **${state.queuePosition !== null ? state.queuePosition : 'Connecting...'}** | Speed: **${state.speed.toFixed(1)} pos/min** | ETA: **${state.eta || 'Calculating...'}**`
            : `Status: **${state.status.toUpperCase()}**`;
          sendDiscordNotification(`📊 **2B2T Queue Status Update**: ${statusText}`);
          break;
      }
    } catch (e) {
      console.error('Error handling WebSocket message:', e);
    }
  });
  
  ws.on('close', () => {
    webSockets.delete(ws);
  });

  ws.on('error', (err) => {
    console.error(`WebSocket client error: ${err.message}`);
    webSockets.delete(ws);
  });
});

// App Startup
loadConfig();
const webPort = toSafePort(process.env.WEB_PORT, 3001);
server.on('error', (err) => {
  if (err && err.code === 'EADDRINUSE') {
    console.error(`Port ${webPort} is already in use. Set WEB_PORT to another port and restart.`);
    process.exit(1);
  }
  console.error(`Web server failed to start: ${err.message}`);
  process.exit(1);
});

server.listen(webPort, '0.0.0.0', () => {
  console.log(`====================================================`);
  console.log(`2B2T QUEUE PROXY DASHBOARD RUNNING ON http://localhost:${webPort}`);
  console.log(`====================================================`);
  
  // Start the proxy server immediately on startup
  startProxyServer();
});

process.on('uncaughtException', (err) => {
  console.error(`Uncaught exception: ${err.stack || err.message}`);
});

process.on('unhandledRejection', (reason) => {
  console.error(`Unhandled rejection: ${reason}`);
});
