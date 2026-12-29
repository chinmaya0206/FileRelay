import { P2PSenderManager, P2PReceiverSession } from './p2p.js';
import {
  isDirectSaveSupported,
  sweepOldOpfsPartials,
  canNativeShareFile,
  shareFileNatively,
  registerDownloadServiceWorker,
  getDownloadDescriptor,
} from './storage.js';
import qrcode from '/vendor/qrcode.mjs';

const $ = (id) => document.getElementById(id);

const ADJECTIVES = [
  'amber', 'brisk', 'cedar', 'crisp', 'dawn', 'echo', 'ember', 'flint',
  'frost', 'golden', 'harbor', 'ivory', 'jade', 'lively', 'lunar', 'maple',
  'misty', 'noble', 'opal', 'pine', 'quiet', 'rapid', 'river', 'saffron',
  'silver', 'solar', 'swift', 'velvet', 'warm', 'wild',
];

const NOUNS = [
  'badger', 'beacon', 'breeze', 'brook', 'canyon', 'comet', 'coral', 'crane',
  'falcon', 'finch', 'fjord', 'fox', 'glacier', 'hawk', 'heron', 'island',
  'kestrel', 'lantern', 'lynx', 'meadow', 'osprey', 'otter', 'pebble', 'phoenix',
  'puffin', 'quartz', 'ridge', 'robin', 'sparrow', 'summit',
];

const CODE_ALPHABET = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';

function generateRoomCode(len = 6) {
  const bytes = new Uint8Array(len);
  crypto.getRandomValues(bytes);
  let out = '';
  for (let i = 0; i < len; i++) out += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  return out;
}

function generateLocalAlias() {
  const a = ADJECTIVES[Math.floor(Math.random() * ADJECTIVES.length)];
  const n = NOUNS[Math.floor(Math.random() * NOUNS.length)];
  return `${a}-${n}`;
}

function formatBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
  const val = bytes / Math.pow(1024, i);
  return `${val >= 100 || i === 0 ? val.toFixed(0) : val.toFixed(2)} ${units[i]}`;
}

function formatSpeed(bps) {
  if (!Number.isFinite(bps) || bps <= 0) return '0 MB/s';
  const mbps = (bps * 8) / 1_000_000;
  return `${formatBytes(bps)}/s (${mbps.toFixed(1)} Mbps)`;
}

function formatEta(remainingBytes, bps) {
  if (!Number.isFinite(bps) || bps <= 1024 || remainingBytes <= 0) return '--:--';
  const secs = Math.ceil(remainingBytes / bps);
  if (secs < 60) return `${secs}s`;
  const mins = Math.floor(secs / 60);
  const remS = secs % 60;
  if (mins < 60) return `${mins}m ${String(remS).padStart(2, '0')}s`;
  const hrs = Math.floor(mins / 60);
  return `${hrs}h ${mins % 60}m`;
}

function detectDeviceSummary() {
  const ua = navigator.userAgent;
  let os = 'Device';
  if (/Windows/i.test(ua)) os = 'Windows';
  else if (/Mac OS X|Macintosh/i.test(ua)) os = 'macOS';
  else if (/Android/i.test(ua)) os = 'Android';
  else if (/iPhone|iPad|iPod/i.test(ua)) os = 'iOS';
  else if (/Linux/i.test(ua)) os = 'Linux';

  let browser = 'Browser';
  if (/Edg\//i.test(ua)) browser = 'Edge';
  else if (/Chrome\//i.test(ua)) browser = 'Chrome';
  else if (/Firefox\//i.test(ua)) browser = 'Firefox';
  else if (/Safari\//i.test(ua)) browser = 'Safari';

  return `${os} · ${browser}`;
}

function showToast(message) {
  const container = $('toast-container');
  const el = document.createElement('div');
  el.className = 'toast';
  el.textContent = message;
  container.appendChild(el);
  setTimeout(() => {
    el.remove();
  }, 3400);
}

// Recursive directory reader for folder drag-and-drop
async function extractDroppedItems(dataTransfer) {
  const collected = [];

  async function walkEntry(entry, prefix = '') {
    if (entry.isFile) {
      await new Promise((resolve) => {
        entry.file(
          (file) => {
            collected.push({ file, relativePath: prefix ? `${prefix}/${file.name}` : file.name });
            resolve();
          },
          () => resolve()
        );
      });
    } else if (entry.isDirectory) {
      const reader = entry.createReader();
      const readBatch = () =>
        new Promise((resolve) => {
          reader.readEntries((entries) => resolve(entries), () => resolve([]));
        });
      let batch = await readBatch();
      while (batch.length > 0) {
        for (const child of batch) {
          await walkEntry(child, prefix ? `${prefix}/${entry.name}` : entry.name);
        }
        batch = await readBatch();
      }
    }
  }

  const items = Array.from(dataTransfer.items || []);
  const entries = items
    .map((item) => (typeof item.webkitGetAsEntry === 'function' ? item.webkitGetAsEntry() : null))
    .filter(Boolean);

  if (entries.length > 0) {
    for (const entry of entries) {
      await walkEntry(entry);
    }
    return collected;
  }

  return Array.from(dataTransfer.files || []).map((file) => ({
    file,
    relativePath: file.webkitRelativePath || file.name,
  }));
}

function extractRoomCodeFromInput(raw) {
  const trimmed = (raw || '').trim();
  if (!trimmed) return '';
  try {
    if (/^https?:\/\//i.test(trimmed)) {
      const url = new URL(trimmed);
      const q = url.searchParams.get('room');
      if (q) return q.trim().toUpperCase();
      const m = url.pathname.match(/\/s\/([a-zA-Z0-9]+)/);
      if (m) return m[1].toUpperCase();
    }
  } catch {}
  return trimmed.toUpperCase();
}

// Application State
const state = {
  signalingMode: 'ws', // 'ws' (Node server) | 'cloud' (Netlify static / PeerJS)
  ws: null,
  cloudRoomPeer: null,
  cloudClientPeer: null,
  cloudPairPeer: null,
  cloudPairWaiters: [],
  cloudBc: null,
  cloudLocalPeers: new Map(),
  cloudStats: { totalTransfersCompleted: 0, totalBytesTransferred: 0 },
  peerId: null,
  alias: 'connecting...',
  device: detectDeviceSummary(),
  iceServers: [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun.cloudflare.com:3478' },
  ],
  activeTab: 'send',
  roomId: null,
  lastJoinedRoomCode: null,
  pairedPeerId: null,
  nearbyPeers: [],
  pendingOffer: null,
  pendingJoinRoom: null,
  senderManager: null,
  senderFiles: [],
  senderPeersState: new Map(),
  receiverSession: null,
  rxSpeedHistory: [],
};

// Theme management
function initTheme() {
  const saved = localStorage.getItem('beamdrop_theme');
  const prefersDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
  const theme = saved || (prefersDark ? 'dark' : 'light');
  document.documentElement.setAttribute('data-theme', theme);
}

function toggleTheme() {
  const cur = document.documentElement.getAttribute('data-theme') || 'light';
  const next = cur === 'dark' ? 'light' : 'dark';
  document.documentElement.setAttribute('data-theme', next);
  localStorage.setItem('beamdrop_theme', next);
  if (state.roomId) renderShareQr(state.roomId);
}

// Tab switching
function switchTab(tab) {
  state.activeTab = tab;
  document.querySelectorAll('.mode-tab').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.tab === tab);
  });
  $('view-send').classList.toggle('hidden', tab !== 'send');
  $('view-receive').classList.toggle('hidden', tab !== 'receive');
  $('view-nearby').classList.toggle('hidden', tab !== 'nearby');
}

// WebSocket connection (Node server mode)
function connectSignaling() {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  state.ws = ws;
  $('ws-status-dot').className = 'status-dot connecting';

  ws.onopen = () => {
    $('ws-status-dot').className = 'status-dot online';
    ws.send(JSON.stringify({
      type: 'register-device',
      device: state.device,
      nearbyVisible: true,
    }));
  };

  ws.onclose = () => {
    $('ws-status-dot').className = 'status-dot offline';
    setTimeout(connectSignaling, 2500);
  };

  ws.onmessage = (evt) => {
    let msg;
    try {
      msg = JSON.parse(evt.data);
    } catch {
      return;
    }
    handleSignalingMessage(msg);
  };
}

function sendWs(payload) {
  if (state.ws && state.ws.readyState === WebSocket.OPEN) {
    state.ws.send(JSON.stringify(payload));
  }
}

// Cloud PeerJS + BroadcastChannel mode (Netlify static hosting)
function initCloudMode() {
  state.signalingMode = 'cloud';
  state.peerId = crypto.randomUUID();
  state.alias = generateLocalAlias();
  $('my-alias-label').textContent = state.alias;
  $('nearby-my-alias').textContent = state.alias;
  $('nearby-my-os').textContent = state.device;
  $('ws-status-dot').className = 'status-dot online';
  updateCloudFooterStats();

  // Same-browser tab discovery via BroadcastChannel
  if (typeof BroadcastChannel === 'function') {
    const bc = new BroadcastChannel('filerelay_nearby_v1');
    state.cloudBc = bc;

    const broadcastPresence = () => {
      bc.postMessage({
        type: 'presence',
        peerId: state.peerId,
        alias: state.alias,
        device: state.device,
      });
    };

    bc.onmessage = (evt) => {
      const msg = evt.data;
      if (!msg || msg.peerId === state.peerId) return;

      if (msg.type === 'presence' || msg.type === 'hello') {
        state.cloudLocalPeers.set(msg.peerId, {
          peerId: msg.peerId,
          alias: msg.alias,
          device: msg.device,
          lastSeen: Date.now(),
        });
        syncCloudNearbyList();
        if (msg.type === 'hello') broadcastPresence();
      } else if (msg.type === 'bye') {
        state.cloudLocalPeers.delete(msg.peerId);
        syncCloudNearbyList();
      } else if (msg.type === 'nearby-offer' && msg.targetPeerId === state.peerId) {
        state.pendingOffer = msg;
        $('nearby-offer-title').textContent = `${msg.fromAlias} wants to share`;
        $('nearby-offer-desc').textContent = `${msg.fromDevice} is sending ${msg.fileCount} item(s) (${formatBytes(msg.totalSize)}): ${msg.summary}`;
        $('nearby-offer-modal').classList.remove('hidden');
      } else if (msg.type === 'nearby-declined' && msg.targetPeerId === state.peerId) {
        showToast(`${msg.fromAlias} declined the transfer.`);
      }
    };

    bc.postMessage({
      type: 'hello',
      peerId: state.peerId,
      alias: state.alias,
      device: state.device,
    });
    setInterval(() => {
      broadcastPresence();
      const cutoff = Date.now() - 8000;
      let changed = false;
      for (const [id, p] of state.cloudLocalPeers.entries()) {
        if (p.lastSeen < cutoff) {
          state.cloudLocalPeers.delete(id);
          changed = true;
        }
      }
      if (changed) syncCloudNearbyList();
    }, 3000);
    window.addEventListener('beforeunload', () => {
      bc.postMessage({ type: 'bye', peerId: state.peerId });
    });
  }

  requestCloudPairCode();
  // Pre-warm signaling connection so joining or pairing has zero startup delay
  ensureCloudClientPeer().catch(() => {});

  if (state.pendingJoinRoom) {
    const code = state.pendingJoinRoom;
    state.pendingJoinRoom = null;
    joinRoom(code);
  }
}

function syncCloudNearbyList() {
  state.nearbyPeers = Array.from(state.cloudLocalPeers.values());
  renderNearbyLists();
}

function updateCloudFooterStats() {
  const count = state.cloudStats.totalTransfersCompleted;
  const bytes = state.cloudStats.totalBytesTransferred;
  $('footer-stats').textContent = count > 0
    ? `Cloud P2P · ${count} transfer${count === 1 ? '' : 's'} (${formatBytes(bytes)})`
    : 'Cloud P2P · Direct WebRTC Ready';
}

function createPeerInstance(id = undefined) {
  if (typeof window.Peer !== 'function') {
    throw new Error('PeerJS library failed to load');
  }
  const peer = new window.Peer(id, {
    config: { iceServers: state.iceServers, iceCandidatePoolSize: 2 },
  });
  peer.on('disconnected', () => {
    if (!peer.destroyed) {
      setTimeout(() => {
        try {
          if (!peer.destroyed && peer.disconnected) peer.reconnect();
        } catch {}
      }, 1000);
    }
  });
  return peer;
}

function requestCloudPairCode() {
  if (state.cloudPairPeer) {
    try { state.cloudPairPeer.destroy(); } catch {}
    state.cloudPairPeer = null;
  }
  const code = String(Math.floor(1000 + Math.random() * 9000));
  const peer = createPeerInstance(`filerelay-pair-${code}`);
  state.cloudPairPeer = peer;

  peer.on('open', () => {
    $('my-pair-code-box').textContent = code;
  });

  peer.on('error', (err) => {
    if (err?.type === 'unavailable-id') {
      setTimeout(requestCloudPairCode, 100);
    } else if (!peer.destroyed && ['network', 'server-error', 'socket-error', 'socket-closed'].includes(err?.type)) {
      setTimeout(() => {
        if (state.cloudPairPeer === peer) requestCloudPairCode();
      }, 1500);
    }
  });

  peer.on('connection', (conn) => {
    const sendPairPayload = () => {
      try {
        if (state.roomId) {
          conn.send({ type: 'room-ready', roomId: state.roomId });
        } else {
          state.cloudPairWaiters.push(conn);
          conn.send({ type: 'paired-wait', alias: state.alias, device: state.device });
          const meta = conn.metadata || {};
          showToast(`Paired with ${meta.alias || 'device'} (${meta.device || 'Browser'}). Select files to send!`);
          switchTab('send');
        }
      } catch {}
    };

    if (conn.open) {
      sendPairPayload();
    } else {
      conn.on('open', sendPairPayload);
    }
  });
}

function createCloudRoom() {
  closeCloudRoom();
  const attemptCreate = () => {
    const code = generateRoomCode(6);
    const peer = createPeerInstance(`filerelay-room-${code}`);
    state.cloudRoomPeer = peer;

    peer.on('open', () => {
      state.roomId = code;
      renderActiveShareHeader(code);
      if (state.pairedPeerId && state.cloudBc) {
        const totalSize = state.senderFiles.reduce((a, f) => a + f.file.size, 0);
        state.cloudBc.postMessage({
          type: 'nearby-offer',
          targetPeerId: state.pairedPeerId,
          fromPeerId: state.peerId,
          fromAlias: state.alias,
          fromDevice: state.device,
          roomId: code,
          fileCount: state.senderFiles.length,
          totalSize,
          summary: state.senderFiles[0]?.file.name || 'Files',
        });
        state.pairedPeerId = null;
      }
      while (state.cloudPairWaiters.length > 0) {
        const waiter = state.cloudPairWaiters.shift();
        try {
          if (waiter.open) waiter.send({ type: 'room-ready', roomId: code });
        } catch {}
      }
    });

    peer.on('connection', (conn) => {
      if (state.senderManager) {
        const meta = conn.metadata || {};
        state.senderManager.attachPeerJsConnection(conn, {
          alias: meta.alias || 'Receiver',
          device: meta.device || 'Web Browser',
        });
      }
    });

    peer.on('error', (err) => {
      if (err?.type === 'unavailable-id') {
        try { peer.destroy(); } catch {}
        attemptCreate();
      } else {
        showToast(`Signaling error: ${err?.message || err?.type || 'unknown'}`);
      }
    });
  };
  attemptCreate();
}

function closeCloudRoom() {
  if (state.cloudRoomPeer) {
    try { state.cloudRoomPeer.destroy(); } catch {}
    state.cloudRoomPeer = null;
  }
}

function ensureCloudClientPeer() {
  return new Promise((resolve, reject) => {
    const existing = state.cloudClientPeer;
    if (existing && !existing.destroyed) {
      if (existing.open && !existing.disconnected) return resolve(existing);
      if (existing.disconnected) {
        try { existing.reconnect(); } catch {}
      }
      existing.once('open', () => resolve(existing));
      existing.once('error', (err) => reject(err));
      return;
    }
    const peer = createPeerInstance(undefined);
    state.cloudClientPeer = peer;
    peer.once('open', () => resolve(peer));
    peer.once('error', (err) => reject(err));
  });
}

function setPairStatus(message, isError = false) {
  const el = $('pair-status-msg');
  if (!el) return;
  if (!message) {
    el.classList.add('hidden');
    el.textContent = '';
    return;
  }
  el.textContent = message;
  el.classList.remove('hidden');
  el.style.color = isError ? 'var(--danger)' : 'var(--ink-muted)';
}

async function joinCloudRoom(code, attempt = 1) {
  const isPairCode = /^\d{4}$/.test(code);
  const errEl = $('join-error-msg');
  const joinBtn = $('btn-join-room');
  const pairBtn = $('btn-pair-confirm');

  errEl.classList.add('hidden');
  if (isPairCode) {
    setPairStatus(attempt > 1 ? `Retrying pairing (${attempt}/3)...` : 'Pairing with device...');
    if (pairBtn) {
      pairBtn.disabled = true;
      pairBtn.textContent = 'Pairing...';
    }
  } else if (joinBtn) {
    joinBtn.disabled = true;
    joinBtn.textContent = attempt > 1 ? `Connecting (${attempt}/3)...` : 'Connecting...';
  }

  try {
    const peer = await ensureCloudClientPeer();

    if (isPairCode) {
      const targetPairId = `filerelay-pair-${code}`;
      const pairConn = peer.connect(targetPairId, {
        reliable: true,
        serialization: 'json',
        metadata: { alias: state.alias, device: state.device },
      });

      let settled = false;
      const resetPairBtn = () => {
        if (pairBtn) {
          pairBtn.disabled = false;
          pairBtn.textContent = 'Pair';
        }
      };

      const pairTimer = setTimeout(() => {
        if (settled) return;
        settled = true;
        peer.off('error', onPairErr);
        try { pairConn.close(); } catch {}
        if (attempt < 3) {
          joinCloudRoom(code, attempt + 1);
        } else {
          resetPairBtn();
          setPairStatus('Pairing timed out. Check the 4-digit code and try again.', true);
        }
      }, 4500);

      const onPairErr = (err) => {
        if (err?.type === 'peer-unavailable' && !settled) {
          settled = true;
          clearTimeout(pairTimer);
          peer.off('error', onPairErr);
          try { pairConn.close(); } catch {}
          if (attempt < 3) {
            setTimeout(() => joinCloudRoom(code, attempt + 1), 650);
          } else {
            resetPairBtn();
            setPairStatus('Pairing code expired or device not found.', true);
          }
        }
      };

      peer.on('error', onPairErr);
      pairConn.on('error', () => {
        if (!settled) {
          settled = true;
          clearTimeout(pairTimer);
          peer.off('error', onPairErr);
          resetPairBtn();
          setPairStatus('Could not reach device with that code.', true);
        }
      });

      pairConn.on('data', (msg) => {
        clearTimeout(pairTimer);
        peer.off('error', onPairErr);
        if (msg?.type === 'paired-wait') {
          settled = true;
          resetPairBtn();
          setPairStatus(`Paired with ${msg.alias}. Waiting for them to select files...`);
          showToast(`Paired with ${msg.alias}. Waiting for files...`);
        } else if (msg?.type === 'room-ready' && msg.roomId) {
          settled = true;
          resetPairBtn();
          setPairStatus('');
          pairConn.close();
          joinCloudRoom(msg.roomId, 1);
        }
      });
      return;
    }

    const targetId = `filerelay-room-${code}`;
    const conn = peer.connect(targetId, {
      reliable: true,
      serialization: 'raw',
      metadata: { alias: state.alias, device: state.device },
    });

    let roomOpened = false;
    const stallTimer = setTimeout(() => {
      if (!roomOpened && attempt < 3 && state.receiverSession?.externalConn === conn) {
        peer.off('error', onRoomErr);
        state.receiverSession.onConnectionError = null;
        state.receiverSession.onStateChange = null;
        try { conn.close(); } catch {}
        joinCloudRoom(code, attempt + 1);
      }
    }, 4500);

    const onRoomErr = (err) => {
      if (err?.type === 'peer-unavailable') {
        clearTimeout(stallTimer);
        peer.off('error', onRoomErr);
        if (attempt < 3) {
          if (state.receiverSession && state.receiverSession.externalConn === conn) {
            state.receiverSession.onConnectionError = null;
            state.receiverSession.onStateChange = null;
          }
          setTimeout(() => joinCloudRoom(code, attempt + 1), 650);
        } else {
          leaveReceiverSession();
          errEl.textContent = 'Share link not found or sender is offline.';
          errEl.classList.remove('hidden');
          showToast('Share link not found or sender is offline.');
        }
      }
    };
    peer.on('error', onRoomErr);
    conn.on('open', () => {
      roomOpened = true;
      clearTimeout(stallTimer);
      peer.off('error', onRoomErr);
    });
    conn.on('close', () => clearTimeout(stallTimer));
    conn.on('error', () => clearTimeout(stallTimer));

    startReceiverSession({
      roomId: code,
      senderId: targetId,
      senderAlias: `Room ${code}`,
      senderDevice: 'WebRTC P2P',
      externalConn: conn,
    });
  } catch (err) {
    if (isPairCode) {
      setPairStatus(err?.message || 'Pairing failed. Please try again.', true);
      if (pairBtn) {
        pairBtn.disabled = false;
        pairBtn.textContent = 'Pair';
      }
    } else {
      errEl.textContent = err?.message || 'Could not connect to peer signaling.';
      errEl.classList.remove('hidden');
    }
  } finally {
    if (!isPairCode && joinBtn) {
      joinBtn.disabled = false;
      joinBtn.textContent = 'Connect to Peer';
    }
  }
}

async function handleSignalingMessage(msg) {
  switch (msg.type) {
    case 'welcome': {
      state.peerId = msg.peerId;
      state.alias = msg.alias;
      if (Array.isArray(msg.iceServers)) state.iceServers = msg.iceServers;
      $('my-alias-label').textContent = msg.alias;
      $('nearby-my-alias').textContent = msg.alias;
      $('nearby-my-os').textContent = state.device;

      if (msg.stats) {
        updateFooterStatsText(msg.stats);
      }

      // Issue a 4-digit local pairing code automatically for immediate Nearby pairing
      sendWs({ type: 'request-pair-code' });

      if (state.pendingJoinRoom) {
        const code = state.pendingJoinRoom;
        state.pendingJoinRoom = null;
        joinRoom(code);
      }
      break;
    }

    case 'stats-update': {
      updateFooterStatsText(msg);
      break;
    }

    case 'nearby-peers': {
      state.nearbyPeers = msg.peers || [];
      renderNearbyLists();
      break;
    }

    case 'pair-code-issued': {
      $('my-pair-code-box').textContent = msg.code;
      break;
    }

    case 'pair-connected': {
      state.pairedPeerId = msg.peerId;
      showToast(`Paired with ${msg.alias} (${msg.device}). Select files to send!`);
      switchTab('send');
      break;
    }

    case 'paired-waiting': {
      showToast(`Paired with ${msg.targetAlias}. Waiting for them to drop files...`);
      break;
    }

    case 'room-created': {
      state.roomId = msg.roomId;
      renderActiveShareHeader(msg.roomId);
      if (state.pairedPeerId) {
        const totalSize = state.senderFiles.reduce((a, f) => a + f.file.size, 0);
        sendWs({
          type: 'nearby-invite',
          targetPeerId: state.pairedPeerId,
          fileCount: state.senderFiles.length,
          totalSize,
          summary: state.senderFiles[0]?.file.name || 'Files',
        });
        state.pairedPeerId = null;
      }
      break;
    }

    case 'peer-joined': {
      if (state.senderManager && msg.roomId === state.roomId) {
        await state.senderManager.addPeer(msg.peerId, {
          alias: msg.alias,
          device: msg.device,
        });
      }
      break;
    }

    case 'peer-left': {
      if (state.senderManager) {
        state.senderManager.removePeer(msg.peerId);
      }
      break;
    }

    case 'room-joined': {
      startReceiverSession(msg);
      break;
    }

    case 'room-error': {
      const errEl = $('join-error-msg');
      errEl.textContent = msg.message || 'Could not join room.';
      errEl.classList.remove('hidden');
      if (state.activeTab === 'nearby') {
        setPairStatus(msg.message || 'Pairing failed.', true);
      }
      showToast(msg.message || 'Room error');
      break;
    }

    case 'room-closed': {
      if (state.receiverSession && state.receiverSession.status !== 'completed') {
        showToast(msg.reason || 'Sender ended the session.');
        $('rx-connection-badge').textContent = 'Sender Offline';
        $('rx-connection-badge').className = 'status-badge disconnected';
      }
      break;
    }

    case 'nearby-offer': {
      state.pendingOffer = msg;
      $('nearby-offer-title').textContent = `${msg.fromAlias} wants to share`;
      $('nearby-offer-desc').textContent = `${msg.fromDevice} is sending ${msg.fileCount} item(s) (${formatBytes(msg.totalSize)}): ${msg.summary}`;
      $('nearby-offer-modal').classList.remove('hidden');
      break;
    }

    case 'nearby-declined': {
      showToast(`${msg.fromAlias} declined the transfer.`);
      break;
    }

    case 'signal': {
      if (state.senderManager && state.senderManager.peers.has(msg.fromPeerId)) {
        await state.senderManager.handleSignal(msg.fromPeerId, msg.payload);
      } else if (state.receiverSession && state.receiverSession.senderId === msg.fromPeerId) {
        await state.receiverSession.handleSignal(msg.payload);
      }
      break;
    }
  }
}

// Sender flow
function ensureSenderManager() {
  if (state.senderManager) return state.senderManager;
  state.senderManager = new P2PSenderManager({
    iceServers: state.iceServers,
    sendSignal: (targetPeerId, payload) => {
      sendWs({ type: 'signal', targetPeerId, roomId: state.roomId, payload });
    },
    onPeerUpdate: (update) => {
      if (update.removed) {
        state.senderPeersState.delete(update.peerId);
      } else {
        state.senderPeersState.set(update.peerId, update);
      }
      renderSenderPeers();
    },
    onTransferMetric: (bytes) => {
      if (state.signalingMode === 'cloud') {
        state.cloudStats.totalTransfersCompleted += 1;
        state.cloudStats.totalBytesTransferred += Number(bytes || 0);
        updateCloudFooterStats();
      } else {
        sendWs({ type: 'transfer-metric', bytes });
        refreshFooterStats();
      }
    },
  });
  return state.senderManager;
}

function startSharingFiles(entries, isSnippetText = null) {
  if (!entries.length && isSnippetText === null) return;

  const manager = ensureSenderManager();
  if (isSnippetText !== null) {
    state.senderFiles = [];
    manager.setTextSnippet(isSnippetText);
    state.senderFiles = manager.files;
  } else {
    state.senderFiles = [...state.senderFiles, ...entries];
    manager.setFiles(state.senderFiles);
  }

  manager.setPassword($('sender-password-input').value);
  manager.setVerifyIntegrity($('toggle-sha256').checked);

  $('send-idle-layout').classList.add('hidden');
  $('send-active-layout').classList.remove('hidden');
  switchTab('send');
  renderSenderFiles();

  const totalSize = manager.files.reduce((a, f) => a + f.size, 0);
  if (state.signalingMode === 'cloud') {
    if (!state.roomId) {
      createCloudRoom();
    }
  } else if (!state.roomId) {
    sendWs({
      type: 'create-room',
      fileCount: manager.files.length,
      totalSize,
      protected: Boolean(manager.password),
    });
  } else {
    sendWs({
      type: 'update-room-meta',
      fileCount: manager.files.length,
      totalSize,
      protected: Boolean(manager.password),
    });
  }
}

function stopSharing() {
  if (state.senderManager) {
    state.senderManager.destroyAll();
    state.senderManager = null;
  }
  state.senderFiles = [];
  state.senderPeersState.clear();
  if (state.roomId) {
    if (state.signalingMode === 'cloud') {
      closeCloudRoom();
    } else {
      sendWs({ type: 'close-room' });
    }
    state.roomId = null;
  }
  $('sender-password-input').value = '';
  $('password-status-note').textContent = 'Verified directly between peers via challenge-response.';
  $('send-active-layout').classList.add('hidden');
  $('send-idle-layout').classList.remove('hidden');
  renderSenderPeers();
}

function getFileBadge(name = '', mime = '') {
  const extMatch = String(name).toLowerCase().match(/\.([a-z0-9]{1,5})$/);
  const ext = extMatch ? extMatch[1] : '';
  const label = (ext || (mime.split('/')[1] || 'FILE').slice(0, 4)).toUpperCase();

  if (['mp4', 'mov', 'mkv', 'webm', 'avi'].includes(ext) || mime.startsWith('video/')) {
    return { label, cls: 'type-vid' };
  }
  if (['png', 'jpg', 'jpeg', 'webp', 'gif', 'svg', 'heic'].includes(ext) || mime.startsWith('image/')) {
    return { label, cls: 'type-img' };
  }
  if (['zip', 'rar', '7z', 'tar', 'gz', 'dmg', 'iso'].includes(ext)) {
    return { label, cls: 'type-arc' };
  }
  if (['pdf', 'doc', 'docx', 'txt', 'md', 'json', 'csv'].includes(ext) || mime.startsWith('text/')) {
    return { label, cls: 'type-doc' };
  }
  return { label: label || 'BIN', cls: '' };
}

function renderSenderFiles() {
  const manager = state.senderManager;
  if (!manager) return;
  const totalSize = manager.files.reduce((a, f) => a + f.size, 0);
  $('sender-summary-title').textContent = `${manager.files.length} file${manager.files.length === 1 ? '' : 's'} · ${formatBytes(totalSize)}`;

  const list = $('sender-file-list');
  list.innerHTML = '';
  manager.files.forEach((f, idx) => {
    const row = document.createElement('div');
    row.className = 'file-row';

    const left = document.createElement('div');
    left.className = 'file-left';

    const badgeInfo = getFileBadge(f.name, f.mime);
    const badge = document.createElement('span');
    badge.className = `file-badge ${badgeInfo.cls}`.trim();
    badge.textContent = badgeInfo.label;

    const meta = document.createElement('div');
    meta.className = 'file-meta';

    const nameEl = document.createElement('span');
    nameEl.className = 'file-name';
    nameEl.textContent = f.relativePath || f.name;

    const subEl = document.createElement('span');
    subEl.className = 'file-sub mono';
    subEl.textContent = `${formatBytes(f.size)} · ${f.mime || 'binary'}`;

    meta.append(nameEl, subEl);
    left.append(badge, meta);

    const right = document.createElement('div');
    right.className = 'file-right';
    const removeBtn = document.createElement('button');
    removeBtn.type = 'button';
    removeBtn.className = 'btn-icon-remove';
    removeBtn.title = 'Remove file';
    removeBtn.setAttribute('aria-label', `Remove ${f.name}`);
    removeBtn.innerHTML = `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>`;
    removeBtn.onclick = () => {
      if (state.senderFiles.length <= 1) {
        stopSharing();
        return;
      }
      state.senderFiles.splice(idx, 1);
      manager.setFiles(state.senderFiles);
      renderSenderFiles();
    };
    right.appendChild(removeBtn);

    row.append(left, right);
    list.appendChild(row);
  });
}

function renderSenderPeers() {
  const list = $('sender-peers-list');
  const peers = Array.from(state.senderPeersState.values());
  $('active-peer-count').textContent = `${peers.length} connected`;

  if (peers.length === 0) {
    list.innerHTML = `
      <div class="empty-peers">
        Waiting for a recipient to open your link, scan the QR code, or enter the room code.
        Keep this tab open until the transfer finishes.
      </div>
    `;
    return;
  }

  list.innerHTML = '';
  peers.forEach((p) => {
    const pct = p.totalBytes > 0 ? Math.min(100, Math.round((p.bytesSent / p.totalBytes) * 100)) : 100;
    const isErrOrClosed = ['error', 'disconnected', 'cancelled'].includes(p.status);
    const statusText = p.status === 'transferring'
      ? formatSpeed(p.speedBps)
      : (p.error ? p.error : p.status);

    const card = document.createElement('div');
    card.className = 'peer-card';
    card.innerHTML = `
      <div class="peer-top">
        <div>
          <span class="peer-name"></span>
          <span class="peer-device"></span>
        </div>
        <div class="badge-row" style="margin:0; align-items:center;">
          <span class="path-badge mono"></span>
          <span class="status-badge"></span>
        </div>
      </div>
      <div class="progress-track">
        <div class="progress-fill ${p.status === 'completed' ? 'done' : ''}" style="width: ${pct}%"></div>
      </div>
      <div class="peer-stats-line mono">
        <span>${formatBytes(p.bytesSent)} / ${formatBytes(p.totalBytes)} (${pct}%)</span>
        <span class="peer-status-detail"></span>
      </div>
    `;
    card.querySelector('.peer-name').textContent = p.alias;
    card.querySelector('.peer-device').textContent = p.device;
    card.querySelector('.path-badge').textContent = p.rttMs !== null ? `${p.pathMode} · ${p.rttMs}ms` : p.pathMode;
    card.querySelector('.peer-status-detail').textContent = statusText;
    const sb = card.querySelector('.status-badge');
    sb.textContent = p.status;
    sb.classList.add(p.status);

    if (isErrOrClosed) {
      const dismissBtn = document.createElement('button');
      dismissBtn.type = 'button';
      dismissBtn.className = 'btn-icon-remove';
      dismissBtn.title = 'Dismiss';
      dismissBtn.innerHTML = `<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>`;
      dismissBtn.onclick = () => state.senderManager?.removePeer(p.peerId);
      card.querySelector('.badge-row').appendChild(dismissBtn);
    }

    list.appendChild(card);
  });
}

function renderShareQr(roomId) {
  const shareUrl = `${location.origin}/s/${roomId}`;
  $('share-room-code').textContent = roomId;
  $('share-link-input').value = shareUrl;
  try {
    const qr = qrcode(0, 'M');
    qr.addData(shareUrl);
    qr.make();
    $('share-qr-container').innerHTML = qr.createSvgTag({ scalable: true, margin: 2 });
  } catch {
    $('share-qr-container').innerHTML = '<span class="muted small-text">QR unavailable — use room code or link above</span>';
  }
}

function renderActiveShareHeader(roomId) {
  renderShareQr(roomId);
  renderNearbyLists();
}

// Nearby rendering
function renderNearbyLists() {
  const peers = state.nearbyPeers;
  const badge = $('nearby-count-badge');
  if (peers.length > 0) {
    badge.textContent = String(peers.length);
    badge.classList.remove('hidden');
  } else {
    badge.classList.add('hidden');
  }

  // Quick nearby in Share card
  $('quick-nearby-count').textContent = String(peers.length);
  const quickList = $('quick-nearby-list');
  if (peers.length === 0) {
    quickList.innerHTML = '<p class="muted small-text">No other devices detected on this network yet.</p>';
  } else {
    quickList.innerHTML = '';
    peers.forEach((peer) => {
      const row = document.createElement('div');
      row.className = 'quick-peer-row';
      const info = document.createElement('div');
      info.innerHTML = `<strong class="small-text"></strong><div class="muted" style="font-size:0.74rem"></div>`;
      info.querySelector('strong').textContent = peer.alias;
      info.querySelector('div').textContent = peer.device;

      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn btn-primary btn-sm';
      btn.textContent = 'Send';
      btn.onclick = () => inviteNearbyPeer(peer);
      row.append(info, btn);
      quickList.appendChild(row);
    });
  }

  // Full Nearby Tab list
  const fullList = $('nearby-devices-list');
  if (peers.length === 0) {
    fullList.innerHTML = `
      <div class="empty-peers">
        Open FileRelay on another browser or device on the same network to see it appear here automatically.
      </div>
    `;
  } else {
    fullList.innerHTML = '';
    peers.forEach((peer) => {
      const card = document.createElement('div');
      card.className = 'nearby-device-card';
      const left = document.createElement('div');
      left.innerHTML = `<strong class="mono"></strong><div class="muted small-text"></div>`;
      left.querySelector('strong').textContent = peer.alias;
      left.querySelector('div').textContent = peer.device;

      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn btn-primary btn-sm';
      btn.textContent = state.roomId ? 'Send Active Files' : 'Select & Send';
      btn.onclick = () => {
        if (state.roomId && state.senderFiles.length > 0) {
          inviteNearbyPeer(peer);
        } else {
          state.pairedPeerId = peer.peerId;
          $('file-input').click();
        }
      };
      card.append(left, btn);
      fullList.appendChild(card);
    });
  }
}

function inviteNearbyPeer(peer) {
  if (!state.roomId || !state.senderManager) return;
  const totalSize = state.senderManager.files.reduce((a, f) => a + f.size, 0);
  if (state.signalingMode === 'cloud' && state.cloudBc) {
    state.cloudBc.postMessage({
      type: 'nearby-offer',
      targetPeerId: peer.peerId,
      fromPeerId: state.peerId,
      fromAlias: state.alias,
      fromDevice: state.device,
      roomId: state.roomId,
      fileCount: state.senderManager.files.length,
      totalSize,
      summary: state.senderManager.files[0]?.name || 'Files',
    });
  } else {
    sendWs({
      type: 'nearby-invite',
      targetPeerId: peer.peerId,
      fileCount: state.senderManager.files.length,
      totalSize,
      summary: state.senderManager.files[0]?.name || 'Files',
    });
  }
  showToast(`Invite sent to ${peer.alias}`);
}

// Receiver flow
function joinRoom(rawCode) {
  const code = extractRoomCodeFromInput(rawCode);
  if (!code) return;
  state.lastJoinedRoomCode = code;
  $('join-error-msg').classList.add('hidden');
  if (state.signalingMode === 'cloud') {
    joinCloudRoom(code);
  } else {
    sendWs({ type: 'join-room', roomId: code });
  }
}

function leaveReceiverSession() {
  if (state.receiverSession) {
    state.receiverSession.destroy();
    state.receiverSession = null;
  }
  state.rxSpeedHistory = [];
  $('receive-session-card').classList.add('hidden');
  $('receive-join-card').classList.remove('hidden');
  $('rx-error-banner').classList.add('hidden');
  $('rx-password-gate').classList.add('hidden');
  $('rx-transfer-body').classList.add('hidden');
  $('rx-progress-panel').classList.add('hidden');
  $('rx-snippet-preview').classList.add('hidden');
}

function startReceiverSession(roomInfo) {
  if (state.receiverSession) {
    state.receiverSession.destroy();
  }
  state.rxSpeedHistory = [];

  switchTab('receive');
  $('receive-join-card').classList.add('hidden');
  $('receive-session-card').classList.remove('hidden');
  $('rx-error-banner').classList.add('hidden');
  $('rx-password-gate').classList.add('hidden');
  $('rx-transfer-body').classList.add('hidden');
  $('rx-progress-panel').classList.add('hidden');
  $('rx-snippet-preview').classList.add('hidden');

  $('rx-sender-heading').textContent = `Connected to ${roomInfo.senderAlias} (${roomInfo.senderDevice})`;
  $('rx-connection-badge').textContent = 'Connecting';
  $('rx-connection-badge').className = 'status-badge';
  $('rx-path-badge').textContent = 'Negotiating ICE';

  const session = new P2PReceiverSession({
    senderId: roomInfo.senderId,
    iceServers: state.iceServers,
    externalConn: roomInfo.externalConn || null,
    sendSignal: (targetPeerId, payload) => {
      sendWs({ type: 'signal', targetPeerId, roomId: roomInfo.roomId, payload });
    },
    onStateChange: (status) => {
      const badge = $('rx-connection-badge');
      badge.textContent = status.replace(/-/g, ' ');
      badge.className = `status-badge ${status}`;
      if (status === 'connected' || status === 'ready') {
        $('rx-error-banner').classList.add('hidden');
      }
      updateReceiverButtons(status);
    },
    onConnectionError: (message) => {
      $('rx-error-details').textContent = message;
      $('rx-error-banner').classList.remove('hidden');
      showToast(message);
    },
    onAuthRequired: () => {
      $('rx-password-gate').classList.remove('hidden');
      $('rx-password-error').classList.add('hidden');
      $('rx-password-input').value = '';
      $('rx-password-input').focus();
    },
    onAuthError: () => {
      $('rx-password-error').classList.remove('hidden');
    },
    onManifest: (manifest, resumeOffsets) => {
      $('rx-password-gate').classList.add('hidden');
      $('rx-transfer-body').classList.remove('hidden');
      renderReceiverManifest(manifest, resumeOffsets);
    },
    onProgress: (p) => {
      renderReceiverProgress(p);
    },
    onFileComplete: (idx, meta, result) => {
      updateReceiverFileRow(idx, meta, result);
      if (result.verified === false) {
        showToast(`Checksum mismatch on ${meta.name}! File flagged.`);
      } else if (
        session.manifest?.files?.length === 1 &&
        !result.alreadySavedToDisk &&
        !manifestIsSnippet(session.manifest)
      ) {
        session.saveCompletedFile(idx);
      }
    },
    onAllComplete: (manifest, results) => {
      const anyFailed = Array.from(results.values()).some((r) => r.verified === false);
      const count = manifest?.files?.length || 0;
      const saveAllBtn = $('btn-rx-save-all');
      if (saveAllBtn) {
        saveAllBtn.textContent = count > 1 ? `Save All (${count} Files)` : 'Save Downloaded File';
      }
      if (anyFailed) {
        showToast('Transfer finished with integrity warning.');
      } else {
        showToast('Transfer complete and verified!');
        if (count > 1 && !manifestIsSnippet(manifest)) {
          session.saveAllCompletedFiles();
        }
      }
      refreshFooterStats();
    },
  });

  state.receiverSession = session;
}

function manifestIsSnippet(manifest) {
  return Boolean(manifest && manifest.isTextSnippet);
}

function renderReceiverManifest(manifest, resumeOffsets) {
  if (manifest.isTextSnippet && typeof manifest.textPreview === 'string') {
    $('rx-snippet-preview').classList.remove('hidden');
    $('rx-snippet-content').textContent = manifest.textPreview;
  } else {
    $('rx-snippet-preview').classList.add('hidden');
  }

  const totalResume = resumeOffsets.reduce((a, b) => a + b, 0);
  const totalSize = manifest.files.reduce((a, f) => a + f.size, 0);
  if (totalResume > 0 && totalResume < totalSize) {
    $('rx-resume-banner').classList.remove('hidden');
    $('rx-resume-details').textContent = `${formatBytes(totalResume)} of ${formatBytes(totalSize)} already saved locally. Ready to resume.`;
    $('btn-rx-download').textContent = `Resume (${formatBytes(totalSize - totalResume)} left)`;
  } else {
    $('rx-resume-banner').classList.add('hidden');
    $('btn-rx-download').textContent = manifest.files.length === 1 ? 'Download File' : `Download ${manifest.files.length} Files`;
  }

  $('btn-rx-direct-save').classList.toggle(
    'hidden',
    !(isDirectSaveSupported() && manifest.files.length === 1 && !manifest.isTextSnippet)
  );

  const list = $('rx-file-list');
  list.innerHTML = '';
  manifest.files.forEach((f, idx) => {
    const row = document.createElement('div');
    row.className = 'file-row';
    row.id = `rx-file-row-${idx}`;
    const resBytes = resumeOffsets[idx] || 0;
    const subText = resBytes > 0 && resBytes < f.size
      ? `${formatBytes(f.size)} · ${formatBytes(resBytes)} resumed`
      : formatBytes(f.size);
    const badgeInfo = getFileBadge(f.name, f.mime);

    row.innerHTML = `
      <div class="file-left">
        <span class="file-badge ${badgeInfo.cls}"></span>
        <div class="file-meta">
          <span class="file-name"></span>
          <span class="file-sub mono"></span>
        </div>
      </div>
      <div class="file-right"></div>
    `;
    row.querySelector('.file-badge').textContent = badgeInfo.label;
    row.querySelector('.file-name').textContent = f.relativePath || f.name;
    row.querySelector('.file-sub').textContent = subText;
    list.appendChild(row);
  });

  updateReceiverButtons('ready');
}

function updateReceiverFileRow(idx, meta, result) {
  const row = $(`rx-file-row-${idx}`);
  if (!row) return;
  const right = row.querySelector('.file-right');
  right.innerHTML = '';

  if (result.verified === true) {
    const pill = document.createElement('span');
    pill.className = 'verify-pill ok';
    pill.textContent = 'SHA-256 ✓';
    pill.title = result.actualSha256 || '';
    right.appendChild(pill);
  } else if (result.verified === false) {
    const pill = document.createElement('span');
    pill.className = 'verify-pill fail';
    pill.textContent = 'Hash Mismatch ✗';
    right.appendChild(pill);
  }

  if (!result.alreadySavedToDisk && result.verified !== false) {
    if (result.file && canNativeShareFile(result.file, meta.name, meta.mime)) {
      const shareBtn = document.createElement('button');
      shareBtn.type = 'button';
      shareBtn.className = 'btn btn-ghost btn-sm';
      shareBtn.textContent = 'Share';
      shareBtn.onclick = () => shareFileNatively(result.file, meta.name, meta.mime).catch(() => {});
      right.appendChild(shareBtn);
    }

    if (result.file) {
      const { url, safeName, mime } = getDownloadDescriptor(result.file, meta.name, meta.mime);
      const saveLink = document.createElement('a');
      saveLink.className = 'btn btn-secondary btn-sm';
      saveLink.href = url;
      saveLink.download = safeName;
      saveLink.type = mime;
      saveLink.textContent = 'Save';
      right.appendChild(saveLink);
    } else {
      const saveBtn = document.createElement('button');
      saveBtn.type = 'button';
      saveBtn.className = 'btn btn-secondary btn-sm';
      saveBtn.textContent = 'Save';
      saveBtn.onclick = () => state.receiverSession?.saveCompletedFile(idx);
      right.appendChild(saveBtn);
    }
  } else if (result.alreadySavedToDisk) {
    const savedTag = document.createElement('span');
    savedTag.className = 'muted small-text';
    savedTag.textContent = 'Saved to disk';
    right.appendChild(savedTag);
  }
}

function renderReceiverProgress(p) {
  $('rx-path-badge').textContent = p.rttMs !== null ? `${p.pathMode} · ${p.rttMs}ms` : p.pathMode;

  if (['receiving', 'paused', 'verifying', 'completed'].includes(p.status)) {
    $('rx-progress-panel').classList.remove('hidden');
  }

  const pct = p.totalBytes > 0 ? Math.min(100, Math.round((p.receivedBytes / p.totalBytes) * 100)) : 100;
  $('rx-speed').textContent = formatSpeed(p.speedBps);
  $('rx-percent').textContent = `${pct}%`;
  $('rx-bytes').textContent = `${formatBytes(p.receivedBytes)} / ${formatBytes(p.totalBytes)}`;
  $('rx-eta').textContent = p.status === 'completed'
    ? 'Done'
    : formatEta(p.totalBytes - p.receivedBytes, p.speedBps);

  const fill = $('rx-progress-bar');
  fill.style.width = `${pct}%`;
  fill.classList.toggle('done', p.status === 'completed');

  if (p.status === 'receiving' && p.speedBps > 0) {
    state.rxSpeedHistory.push(p.speedBps);
    if (state.rxSpeedHistory.length > 48) state.rxSpeedHistory.shift();
    drawSparkline();
  }
}

function drawSparkline() {
  const canvas = $('rx-sparkline');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const w = canvas.width;
  const h = canvas.height;
  ctx.clearRect(0, 0, w, h);

  const pts = state.rxSpeedHistory;
  if (pts.length < 2) return;
  const maxVal = Math.max(...pts, 1024);

  const accent = getComputedStyle(document.documentElement).getPropertyValue('--accent').trim() || '#d9480f';
  const coords = pts.map((val, idx) => ({
    x: (idx / (pts.length - 1)) * w,
    y: h - 6 - (val / maxVal) * (h - 14),
  }));

  ctx.beginPath();
  ctx.moveTo(coords[0].x, coords[0].y);
  for (let i = 1; i < coords.length; i++) {
    const prev = coords[i - 1];
    const cur = coords[i];
    const cx = (prev.x + cur.x) / 2;
    ctx.quadraticCurveTo(prev.x, prev.y, cx, (prev.y + cur.y) / 2);
  }
  const last = coords[coords.length - 1];
  ctx.lineTo(last.x, last.y);

  // Soft gradient area fill
  ctx.save();
  ctx.lineTo(w, h);
  ctx.lineTo(0, h);
  ctx.closePath();
  const grad = ctx.createLinearGradient(0, 0, 0, h);
  grad.addColorStop(0, `${accent}33`);
  grad.addColorStop(1, `${accent}00`);
  ctx.fillStyle = grad;
  ctx.fill();
  ctx.restore();

  ctx.strokeStyle = accent;
  ctx.lineWidth = 2.4;
  ctx.lineJoin = 'round';
  ctx.lineCap = 'round';
  ctx.stroke();
}

function updateReceiverButtons(status) {
  const isReady = status === 'ready';
  const isReceiving = status === 'receiving';
  const isPaused = status === 'paused';
  const isDone = status === 'completed';

  $('btn-rx-download').classList.toggle('hidden', !isReady);
  if (!isReady) $('btn-rx-direct-save').classList.add('hidden');
  $('btn-rx-pause').classList.toggle('hidden', !isReceiving);
  $('btn-rx-resume').classList.toggle('hidden', !isPaused);
  $('btn-rx-cancel').classList.toggle('hidden', !(isReceiving || isPaused));
  $('btn-rx-save-all').classList.toggle('hidden', !isDone);
}

function updateFooterStatsText(data) {
  if (!data) return;
  const peers = Number(data.connectedPeers ?? 0);
  const count = Number(data.totalTransfersCompleted ?? 0);
  const bytes = Number(data.totalBytesTransferred ?? 0);
  $('footer-stats').textContent = `${peers} peers online · ${count} transfers (${formatBytes(bytes)})`;
}

async function refreshFooterStats() {
  if (state.signalingMode === 'cloud') {
    updateCloudFooterStats();
    return;
  }
  try {
    const res = await fetch('/api/health');
    if (!res.ok) return;
    const data = await res.json();
    updateFooterStatsText(data);
  } catch {}
}

// Event bindings
function bindEvents() {
  $('theme-toggle').addEventListener('click', toggleTheme);

  $('brand-home-link').addEventListener('click', (e) => {
    e.preventDefault();
    history.pushState(null, '', '/');
    switchTab('send');
  });

  document.querySelectorAll('.mode-tab').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });

  $('btn-go-nearby-from-drop').addEventListener('click', () => switchTab('nearby'));

  // File pickers
  $('btn-select-files').addEventListener('click', () => $('file-input').click());
  $('btn-select-folder').addEventListener('click', () => $('folder-input').click());
  $('btn-add-more-files').addEventListener('click', () => $('file-input').click());

  $('file-input').addEventListener('change', (e) => {
    const files = Array.from(e.target.files || []).map((f) => ({ file: f, relativePath: f.name }));
    e.target.value = '';
    if (files.length) startSharingFiles(files);
  });

  $('folder-input').addEventListener('change', (e) => {
    const files = Array.from(e.target.files || []).map((f) => ({
      file: f,
      relativePath: f.webkitRelativePath || f.name,
    }));
    e.target.value = '';
    if (files.length) startSharingFiles(files);
  });

  // Whole-page & dropzone drag-and-drop
  let dragDepth = 0;
  window.addEventListener('dragenter', (e) => {
    if (e.dataTransfer?.types?.includes('Files')) {
      dragDepth++;
      $('page-drop-overlay').classList.remove('hidden');
      $('dropzone-card').classList.add('drag-over');
    }
  });
  window.addEventListener('dragover', (e) => {
    if (e.dataTransfer?.types?.includes('Files')) {
      e.preventDefault();
    }
  });
  window.addEventListener('dragleave', () => {
    dragDepth = Math.max(0, dragDepth - 1);
    if (dragDepth === 0) {
      $('page-drop-overlay').classList.add('hidden');
      $('dropzone-card').classList.remove('drag-over');
    }
  });
  window.addEventListener('drop', async (e) => {
    e.preventDefault();
    dragDepth = 0;
    $('page-drop-overlay').classList.add('hidden');
    $('dropzone-card').classList.remove('drag-over');
    const items = await extractDroppedItems(e.dataTransfer);
    if (items.length) startSharingFiles(items);
  });

  // Paste Text snippet flow
  $('btn-paste-text').addEventListener('click', () => {
    $('dropzone-default').classList.add('hidden');
    $('text-composer').classList.remove('hidden');
    $('snippet-textarea').focus();
  });
  $('btn-cancel-text').addEventListener('click', () => {
    $('text-composer').classList.add('hidden');
    $('dropzone-default').classList.remove('hidden');
  });
  $('snippet-textarea').addEventListener('input', (e) => {
    const bytes = new TextEncoder().encode(e.target.value).byteLength;
    $('snippet-byte-count').textContent = `${formatBytes(bytes)}`;
  });
  $('btn-share-text').addEventListener('click', () => {
    const text = $('snippet-textarea').value;
    if (!text.trim()) {
      showToast('Enter some text first');
      return;
    }
    startSharingFiles([], text);
  });

  // Sender controls
  $('btn-stop-sharing').addEventListener('click', stopSharing);
  $('btn-apply-password').addEventListener('click', () => {
    if (!state.senderManager) return;
    const pw = $('sender-password-input').value.trim();
    state.senderManager.setPassword(pw);
    if (state.signalingMode === 'ws') {
      sendWs({ type: 'update-room-meta', protected: Boolean(pw) });
    }
    $('password-status-note').textContent = pw
      ? 'Password active — recipients must unlock before seeing files.'
      : 'Password cleared — room is open to anyone with the link.';
    showToast(pw ? 'Password protection enabled' : 'Password removed');
  });
  $('toggle-sha256').addEventListener('change', (e) => {
    if (state.senderManager) {
      state.senderManager.setVerifyIntegrity(e.target.checked);
    }
  });

  $('btn-copy-code').addEventListener('click', async () => {
    if (!state.roomId) return;
    await navigator.clipboard.writeText(state.roomId);
    const btn = $('btn-copy-code');
    btn.textContent = 'Copied ✓';
    setTimeout(() => { btn.textContent = 'Copy'; }, 1500);
    showToast('Room code copied');
  });
  $('btn-copy-link').addEventListener('click', async () => {
    const val = $('share-link-input').value;
    if (!val) return;
    await navigator.clipboard.writeText(val);
    const btn = $('btn-copy-link');
    btn.textContent = 'Copied ✓';
    setTimeout(() => { btn.textContent = 'Copy Link'; }, 1500);
    showToast('Share link copied to clipboard');
  });

  // Receive join & controls
  $('join-room-form').addEventListener('submit', (e) => {
    e.preventDefault();
    joinRoom($('join-code-input').value);
  });

  $('rx-password-form').addEventListener('submit', (e) => {
    e.preventDefault();
    state.receiverSession?.submitPassword($('rx-password-input').value);
  });

  $('btn-rx-download').addEventListener('click', () => {
    state.receiverSession?.startDownload({ directSaveSingle: false });
  });
  $('btn-rx-direct-save').addEventListener('click', () => {
    state.receiverSession?.startDownload({ directSaveSingle: true });
  });
  $('btn-rx-restart').addEventListener('click', () => {
    state.receiverSession?.startDownload({ freshRestart: true });
  });
  $('btn-rx-pause').addEventListener('click', () => state.receiverSession?.pause());
  $('btn-rx-resume').addEventListener('click', () => state.receiverSession?.resume());
  $('btn-rx-cancel').addEventListener('click', () => state.receiverSession?.cancel());
  $('btn-rx-save-all').addEventListener('click', () => state.receiverSession?.saveAllCompletedFiles());
  $('btn-rx-leave').addEventListener('click', leaveReceiverSession);
  $('btn-rx-retry').addEventListener('click', () => {
    if (state.lastJoinedRoomCode) {
      joinRoom(state.lastJoinedRoomCode);
    }
  });

  $('btn-copy-snippet').addEventListener('click', async () => {
    await navigator.clipboard.writeText($('rx-snippet-content').textContent);
    showToast('Snippet copied to clipboard');
  });

  // Nearby pairing
  $('btn-gen-pair-code').addEventListener('click', () => {
    if (state.signalingMode === 'cloud') {
      requestCloudPairCode();
    } else {
      sendWs({ type: 'request-pair-code' });
    }
  });
  $('pair-code-form').addEventListener('submit', (e) => {
    e.preventDefault();
    const code = $('pair-code-input').value.trim();
    if (/^\d{4}$/.test(code)) {
      joinRoom(code);
    } else {
      showToast('Enter a valid 4-digit numeric code');
    }
  });

  // Incoming nearby modal
  $('btn-accept-nearby').addEventListener('click', () => {
    $('nearby-offer-modal').classList.add('hidden');
    if (state.pendingOffer) {
      const offer = state.pendingOffer;
      state.pendingOffer = null;
      joinRoom(offer.roomId);
    }
  });
  $('btn-decline-nearby').addEventListener('click', () => {
    $('nearby-offer-modal').classList.add('hidden');
    if (state.pendingOffer) {
      if (state.signalingMode === 'cloud' && state.cloudBc) {
        state.cloudBc.postMessage({
          type: 'nearby-declined',
          targetPeerId: state.pendingOffer.fromPeerId,
          fromAlias: state.alias,
        });
      } else {
        sendWs({ type: 'nearby-decline', targetPeerId: state.pendingOffer.fromPeerId });
      }
      state.pendingOffer = null;
    }
  });
}

function handleInitialRoute() {
  const pathMatch = location.pathname.match(/^\/s\/([a-zA-Z0-9]+)/);
  const queryRoom = new URLSearchParams(location.search).get('room');
  const code = (pathMatch?.[1] || queryRoom || '').trim().toUpperCase();

  if (code) {
    switchTab('receive');
    $('join-code-input').value = code;
    state.pendingJoinRoom = code;
  } else if (location.pathname === '/nearby') {
    switchTab('nearby');
  }
}

async function probeBackendAndStart() {
  try {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 1200);
    const res = await fetch('/api/health', { signal: controller.signal });
    clearTimeout(timer);
    const ct = res.headers.get('content-type') || '';
    if (res.ok && ct.includes('application/json')) {
      const data = await res.json();
      if (data && data.ok) {
        state.signalingMode = 'ws';
        connectSignaling();
        updateFooterStatsText(data);
        setInterval(refreshFooterStats, 20000);
        return;
      }
    }
  } catch {}

  // Static deployment (Netlify / CDN) -> Cloud PeerJS signaling
  initCloudMode();
}

// Boot
initTheme();
bindEvents();
handleInitialRoute();
sweepOldOpfsPartials();
registerDownloadServiceWorker();
probeBackendAndStart();
