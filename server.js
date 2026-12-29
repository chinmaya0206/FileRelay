import http from 'node:http';
import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { WebSocketServer, WebSocket } from 'ws';
import QRCode from 'qrcode';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const PUBLIC_DIR = path.join(__dirname, 'public');
const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.txt': 'text/plain; charset=utf-8',
};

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

// Unambiguous room code alphabet (no 0/O, 1/I/L)
const CODE_ALPHABET = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';

function generateCode(length = 6) {
  const bytes = crypto.randomBytes(length);
  let out = '';
  for (let i = 0; i < length; i++) {
    out += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  }
  return out;
}

function generateAlias() {
  const adj = ADJECTIVES[crypto.randomInt(ADJECTIVES.length)];
  const noun = NOUNS[crypto.randomInt(NOUNS.length)];
  return `${adj}-${noun}`;
}

function normalizeClientIp(req) {
  const forwarded = req.headers['x-forwarded-for'];
  let ip = typeof forwarded === 'string' && forwarded.length > 0
    ? forwarded.split(',')[0].trim()
    : req.socket.remoteAddress || '127.0.0.1';

  if (ip.startsWith('::ffff:')) {
    ip = ip.slice(7);
  }
  if (ip === '::1' || ip === '127.0.0.1' || ip === 'localhost') {
    return 'local-loopback';
  }
  // Group IPv4 addresses on same /24 subnet or exact IP for NATed home/office networks
  const v4 = ip.match(/^(\d+\.\d+\.\d+)\.\d+$/);
  if (v4) {
    // Private RFC1918 LANs group by /24; public NAT IPs match exact IP
    if (ip.startsWith('10.') || ip.startsWith('192.168.') || /^172\.(1[6-9]|2\d|3[0-1])\./.test(ip)) {
      return `lan-${v4[1]}`;
    }
  }
  return `net-${ip}`;
}

// In-memory signaling state (zero file data or file contents ever stored)
const clients = new Map(); // peerId -> { ws, peerId, alias, device, networkKey, roomId, role }
const rooms = new Map();   // roomId -> { roomId, senderId, receivers: Set<peerId>, createdAt, metaSummary }
const pairCodes = new Map(); // 4-digit code -> { peerId, expiresAt }
const stats = {
  totalTransfersCompleted: 0,
  totalBytesTransferred: 0,
};

function safeSend(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function getNearbyPeers(networkKey, excludePeerId = null) {
  const list = [];
  for (const client of clients.values()) {
    if (client.networkKey === networkKey && client.peerId !== excludePeerId && client.nearbyVisible) {
      list.push({
        peerId: client.peerId,
        alias: client.alias,
        device: client.device,
        pairCode: client.pairCode || null,
      });
    }
  }
  return list;
}

function broadcastNearbyUpdate(networkKey) {
  for (const client of clients.values()) {
    if (client.networkKey === networkKey && client.nearbyVisible) {
      safeSend(client.ws, {
        type: 'nearby-peers',
        peers: getNearbyPeers(networkKey, client.peerId),
      });
    }
  }
}

function cleanupPeer(peerId) {
  const client = clients.get(peerId);
  if (!client) return;

  if (client.pairCode) {
    pairCodes.delete(client.pairCode);
  }

  // If peer was a sender of a room, notify receivers and close room
  if (client.role === 'sender' && client.roomId) {
    const room = rooms.get(client.roomId);
    if (room && room.senderId === peerId) {
      for (const rxId of room.receivers) {
        const rx = clients.get(rxId);
        if (rx) {
          safeSend(rx.ws, { type: 'room-closed', roomId: room.roomId, reason: 'Sender disconnected' });
          rx.roomId = null;
          rx.role = null;
        }
      }
      rooms.delete(room.roomId);
    }
  } else if (client.role === 'receiver' && client.roomId) {
    const room = rooms.get(client.roomId);
    if (room) {
      room.receivers.delete(peerId);
      const sender = clients.get(room.senderId);
      if (sender) {
        safeSend(sender.ws, { type: 'peer-left', peerId, roomId: room.roomId });
      }
    }
  }

  const networkKey = client.networkKey;
  const wasNearby = client.nearbyVisible;
  clients.delete(peerId);

  if (wasNearby) {
    broadcastNearbyUpdate(networkKey);
  }
}

function getIceServers() {
  const iceServers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun.cloudflare.com:3478' },
  ];
  if (process.env.TURN_URL) {
    const turn = { urls: process.env.TURN_URL };
    if (process.env.TURN_USER) turn.username = process.env.TURN_USER;
    if (process.env.TURN_PASS) turn.credential = process.env.TURN_PASS;
    iceServers.push(turn);
  }
  return iceServers;
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    const pathname = decodeURIComponent(url.pathname);

    if (pathname === '/favicon.ico') {
      const svgIcon = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#d9480f" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round"><rect width="24" height="24" rx="6" fill="#fff2eb" stroke="none"/><path d="M14 3.5H7.5a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2h9a2 2 0 0 0 2-2V8.5z"/><path d="M14 3.5v5h4.5"/><path d="M9 14.5h6"/><path d="m12.5 12 2.5 2.5-2.5 2.5"/></svg>`;
      res.writeHead(200, { 'Content-Type': 'image/svg+xml; charset=utf-8', 'Cache-Control': 'public, max-age=86400' });
      res.end(svgIcon);
      return;
    }

    if (pathname === '/api/health') {
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({
        ok: true,
        activeRooms: rooms.size,
        connectedPeers: clients.size,
        totalTransfersCompleted: stats.totalTransfersCompleted,
        totalBytesTransferred: stats.totalBytesTransferred,
      }));
      return;
    }

    if (pathname === '/api/ice') {
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ iceServers: getIceServers() }));
      return;
    }

    if (pathname === '/api/qr.svg') {
      const data = url.searchParams.get('data') || '';
      if (!data || data.length > 512) {
        res.writeHead(400, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Invalid QR payload');
        return;
      }
      const dark = url.searchParams.get('dark') === '1';
      const svg = await QRCode.toString(data, {
        type: 'svg',
        margin: 1,
        width: 220,
        color: {
          dark: dark ? '#F5F3EE' : '#141619',
          light: '#00000000',
        },
      });
      res.writeHead(200, {
        'Content-Type': 'image/svg+xml; charset=utf-8',
        'Cache-Control': 'public, max-age=3600',
      });
      res.end(svg);
      return;
    }

    // Serve static files from /public
    let targetPath = pathname === '/' ? '/index.html' : pathname;
    const safeResolved = path.normalize(path.join(PUBLIC_DIR, targetPath));
    if (!safeResolved.startsWith(PUBLIC_DIR)) {
      res.writeHead(403);
      res.end('Forbidden');
      return;
    }

    let fileContent;
    let ext = path.extname(safeResolved);
    try {
      const stat = await fs.stat(safeResolved);
      if (stat.isDirectory()) {
        fileContent = await fs.readFile(path.join(PUBLIC_DIR, 'index.html'));
        ext = '.html';
      } else {
        fileContent = await fs.readFile(safeResolved);
      }
    } catch {
      // SPA route fallback (e.g. /s/ABC123 or /nearby)
      if (!ext) {
        fileContent = await fs.readFile(path.join(PUBLIC_DIR, 'index.html'));
        ext = '.html';
      } else {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Not Found');
        return;
      }
    }

    res.writeHead(200, {
      'Content-Type': MIME_TYPES[ext] || 'application/octet-stream',
      'X-Content-Type-Options': 'nosniff',
    });
    res.end(fileContent);
  } catch (err) {
    console.error('HTTP error:', err);
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Internal Server Error');
  }
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws, req) => {
  const peerId = crypto.randomUUID();
  const networkKey = normalizeClientIp(req);
  const alias = generateAlias();

  const client = {
    ws,
    peerId,
    alias,
    device: 'Web Browser',
    networkKey,
    nearbyVisible: true,
    pairCode: null,
    roomId: null,
    role: null,
    isAlive: true,
  };
  clients.set(peerId, client);

  safeSend(ws, {
    type: 'welcome',
    peerId,
    alias,
    iceServers: getIceServers(),
    stats: {
      connectedPeers: clients.size,
      totalTransfersCompleted: stats.totalTransfersCompleted,
      totalBytesTransferred: stats.totalBytesTransferred,
    },
  });

  // Notify all peers of updated online count
  for (const c of clients.values()) {
    safeSend(c.ws, {
      type: 'stats-update',
      connectedPeers: clients.size,
      totalTransfersCompleted: stats.totalTransfersCompleted,
      totalBytesTransferred: stats.totalBytesTransferred,
    });
  }

  ws.on('pong', () => {
    client.isAlive = true;
  });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    switch (msg.type) {
      case 'register-device': {
        if (typeof msg.device === 'string' && msg.device.trim()) {
          client.device = msg.device.trim().slice(0, 64);
        }
        if (typeof msg.nearbyVisible === 'boolean') {
          client.nearbyVisible = msg.nearbyVisible;
        }
        broadcastNearbyUpdate(client.networkKey);
        break;
      }

      case 'request-pair-code': {
        if (client.pairCode) {
          pairCodes.delete(client.pairCode);
        }
        let code;
        do {
          code = String(crypto.randomInt(1000, 10000));
        } while (pairCodes.has(code));
        client.pairCode = code;
        pairCodes.set(code, { peerId, expiresAt: Date.now() + 15 * 60 * 1000 });
        safeSend(ws, { type: 'pair-code-issued', code });
        broadcastNearbyUpdate(client.networkKey);
        break;
      }

      case 'create-room': {
        // Clean previous sender room if any
        if (client.role === 'sender' && client.roomId && rooms.has(client.roomId)) {
          const oldRoom = rooms.get(client.roomId);
          for (const rxId of oldRoom.receivers) {
            const rx = clients.get(rxId);
            if (rx) safeSend(rx.ws, { type: 'room-closed', roomId: oldRoom.roomId, reason: 'Sender started a new share' });
          }
          rooms.delete(oldRoom.roomId);
        }

        let roomId = typeof msg.preferredRoomId === 'string'
          ? msg.preferredRoomId.toUpperCase().replace(/[^23456789ABCDEFGHJKLMNPQRSTUVWXYZ]/g, '').slice(0, 8)
          : '';
        if (!roomId || rooms.has(roomId)) {
          do {
            roomId = generateCode(6);
          } while (rooms.has(roomId));
        }

        client.roomId = roomId;
        client.role = 'sender';

        rooms.set(roomId, {
          roomId,
          senderId: peerId,
          receivers: new Set(),
          createdAt: Date.now(),
          fileCount: Number(msg.fileCount || 0),
          totalSize: Number(msg.totalSize || 0),
          protected: Boolean(msg.protected),
        });

        safeSend(ws, { type: 'room-created', roomId });
        break;
      }

      case 'update-room-meta': {
        if (client.role === 'sender' && client.roomId && rooms.has(client.roomId)) {
          const room = rooms.get(client.roomId);
          if (typeof msg.protected === 'boolean') room.protected = msg.protected;
          if (typeof msg.fileCount === 'number') room.fileCount = msg.fileCount;
          if (typeof msg.totalSize === 'number') room.totalSize = msg.totalSize;
        }
        break;
      }

      case 'close-room': {
        if (client.role === 'sender' && client.roomId && rooms.has(client.roomId)) {
          const room = rooms.get(client.roomId);
          for (const rxId of room.receivers) {
            const rx = clients.get(rxId);
            if (rx) {
              safeSend(rx.ws, { type: 'room-closed', roomId: room.roomId, reason: 'Sender stopped sharing' });
              rx.roomId = null;
              rx.role = null;
            }
          }
          rooms.delete(room.roomId);
          client.roomId = null;
          client.role = null;
        }
        break;
      }

      case 'join-room': {
        let code = String(msg.roomId || '').trim().toUpperCase();
        // Support 4-digit nearby pairing codes too!
        if (/^\d{4}$/.test(code)) {
          const entry = pairCodes.get(code);
          if (!entry || entry.expiresAt < Date.now()) {
            safeSend(ws, { type: 'room-error', roomId: code, message: 'Pairing code expired or not found.' });
            return;
          }
          const targetPeer = clients.get(entry.peerId);
          if (!targetPeer) {
            safeSend(ws, { type: 'room-error', roomId: code, message: 'Device is no longer online.' });
            return;
          }
          // Notify the paired device that this receiver connected via 4-digit code
          if (targetPeer.role === 'sender' && targetPeer.roomId && rooms.has(targetPeer.roomId)) {
            code = targetPeer.roomId;
          } else {
            // Pair them in reverse or notify sender device to drop files
            safeSend(targetPeer.ws, {
              type: 'pair-connected',
              peerId,
              alias: client.alias,
              device: client.device,
            });
            safeSend(ws, {
              type: 'paired-waiting',
              targetAlias: targetPeer.alias,
              targetDevice: targetPeer.device,
              code,
            });
            return;
          }
        }

        const room = rooms.get(code);
        if (!room) {
          safeSend(ws, { type: 'room-error', roomId: code, message: 'Share link not found or sender is offline.' });
          return;
        }
        const sender = clients.get(room.senderId);
        if (!sender) {
          rooms.delete(code);
          safeSend(ws, { type: 'room-error', roomId: code, message: 'Sender is offline.' });
          return;
        }

        // Leave prior receiver room if switching
        if (client.role === 'receiver' && client.roomId && client.roomId !== code) {
          const oldRoom = rooms.get(client.roomId);
          if (oldRoom) oldRoom.receivers.delete(peerId);
        }

        client.roomId = code;
        client.role = 'receiver';
        room.receivers.add(peerId);

        safeSend(ws, {
          type: 'room-joined',
          roomId: code,
          senderId: sender.peerId,
          senderAlias: sender.alias,
          senderDevice: sender.device,
          protected: room.protected,
        });

        safeSend(sender.ws, {
          type: 'peer-joined',
          peerId,
          alias: client.alias,
          device: client.device,
          roomId: code,
        });
        break;
      }

      case 'nearby-invite': {
        const target = clients.get(msg.targetPeerId);
        if (!target || !client.roomId) {
          safeSend(ws, { type: 'room-error', message: 'Target device is offline.' });
          return;
        }
        safeSend(target.ws, {
          type: 'nearby-offer',
          fromPeerId: peerId,
          fromAlias: client.alias,
          fromDevice: client.device,
          roomId: client.roomId,
          fileCount: Number(msg.fileCount || 0),
          totalSize: Number(msg.totalSize || 0),
          summary: typeof msg.summary === 'string' ? msg.summary.slice(0, 120) : '',
        });
        break;
      }

      case 'nearby-decline': {
        const sender = clients.get(msg.targetPeerId);
        if (sender) {
          safeSend(sender.ws, {
            type: 'nearby-declined',
            fromPeerId: peerId,
            fromAlias: client.alias,
          });
        }
        break;
      }

      case 'signal': {
        const target = clients.get(msg.targetPeerId);
        if (!target) return;
        safeSend(target.ws, {
          type: 'signal',
          fromPeerId: peerId,
          roomId: msg.roomId || client.roomId,
          payload: msg.payload,
        });
        break;
      }

      case 'transfer-metric': {
        // Aggregate anonymous completion stats (no filenames or peer info)
        const bytes = Number(msg.bytes || 0);
        if (bytes > 0 && Number.isFinite(bytes)) {
          stats.totalTransfersCompleted += 1;
          stats.totalBytesTransferred += bytes;
          for (const c of clients.values()) {
            safeSend(c.ws, {
              type: 'stats-update',
              connectedPeers: clients.size,
              totalTransfersCompleted: stats.totalTransfersCompleted,
              totalBytesTransferred: stats.totalBytesTransferred,
            });
          }
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    cleanupPeer(peerId);
  });

  ws.on('error', () => {
    cleanupPeer(peerId);
  });
});

// Keepalive sweep every 30s
const heartbeat = setInterval(() => {
  const now = Date.now();
  for (const [code, entry] of pairCodes.entries()) {
    if (entry.expiresAt < now) pairCodes.delete(code);
  }
  for (const client of clients.values()) {
    if (!client.isAlive) {
      client.ws.terminate();
      cleanupPeer(client.peerId);
      continue;
    }
    client.isAlive = false;
    client.ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, HOST, () => {
  console.log(`FileRelay P2P signaling server running at http://localhost:${PORT}`);
});
