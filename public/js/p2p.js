import { IncrementalSha256, sha256File, sha256Text } from './sha256.js';
import { ReceiverFileWriter, getResumeOffset, clearPartialFile, triggerBrowserDownload } from './storage.js';

const HEADER_BYTES = 12; // 4 bytes fileIndex (uint32) + 8 bytes byteOffset (float64)
const HIGH_WATERMARK = 2 * 1024 * 1024; // 2 MB
const LOW_WATERMARK = 256 * 1024;       // 256 KB

function randomHex(bytes = 16) {
  const arr = new Uint8Array(bytes);
  crypto.getRandomValues(arr);
  return Array.from(arr, (b) => b.toString(16).padStart(2, '0')).join('');
}

function encodeChunkPacket(fileIndex, byteOffset, chunkBytes) {
  const packet = new Uint8Array(HEADER_BYTES + chunkBytes.byteLength);
  const view = new DataView(packet.buffer);
  view.setUint32(0, fileIndex, false);
  view.setFloat64(4, byteOffset, false);
  packet.set(chunkBytes, HEADER_BYTES);
  return packet.buffer;
}

function decodeChunkPacket(arrayBuffer) {
  const view = new DataView(arrayBuffer);
  const fileIndex = view.getUint32(0, false);
  const byteOffset = view.getFloat64(4, false);
  const payload = new Uint8Array(arrayBuffer, HEADER_BYTES);
  return { fileIndex, byteOffset, payload };
}

async function inspectIcePath(pc) {
  try {
    const stats = await pc.getStats();
    let activePair = null;
    const candidates = new Map();
    stats.forEach((report) => {
      if (report.type === 'local-candidate' || report.type === 'remote-candidate') {
        candidates.set(report.id, report);
      }
      if (report.type === 'candidate-pair' && (report.nominated || report.state === 'succeeded')) {
        if (!activePair || report.nominated) activePair = report;
      }
    });
    if (!activePair) return { mode: 'Connecting', rttMs: null };
    const local = candidates.get(activePair.localCandidateId);
    const remote = candidates.get(activePair.remoteCandidateId);
    const rttMs = typeof activePair.currentRoundTripTime === 'number'
      ? Math.round(activePair.currentRoundTripTime * 1000)
      : null;

    if (local?.candidateType === 'relay' || remote?.candidateType === 'relay') {
      return { mode: 'Relayed (TURN)', rttMs };
    }
    if (local?.candidateType === 'host' && remote?.candidateType === 'host') {
      return { mode: 'Direct LAN', rttMs };
    }
    return { mode: 'Direct P2P', rttMs };
  } catch {
    return { mode: 'Direct P2P', rttMs: null };
  }
}

function waitForBufferDrain(dc) {
  if (dc.bufferedAmount < HIGH_WATERMARK) return Promise.resolve();
  return new Promise((resolve) => {
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      dc.removeEventListener('bufferedamountlow', onLow);
      clearInterval(poll);
      resolve();
    };
    const onLow = () => {
      if (dc.bufferedAmount <= LOW_WATERMARK) done();
    };
    dc.addEventListener('bufferedamountlow', onLow);
    // Safety poll in case a browser misses bufferedamountlow or channel closes
    const poll = setInterval(() => {
      if (dc.readyState !== 'open' || dc.bufferedAmount < HIGH_WATERMARK) {
        done();
      }
    }, 25);
  });
}

export class P2PSenderManager {
  constructor({ sendSignal, iceServers, onPeerUpdate, onTransferMetric }) {
    this.sendSignal = sendSignal;
    this.iceServers = iceServers || [{ urls: 'stun:stun.l.google.com:19302' }];
    this.onPeerUpdate = onPeerUpdate;
    this.onTransferMetric = onTransferMetric;

    this.files = []; // { file, relativePath, name, size, type, fingerprint }
    this.textSnippet = null;
    this.password = '';
    this.verifyIntegrity = true;
    this.peers = new Map(); // peerId -> peerSession
  }

  setFiles(fileEntries) {
    this.files = fileEntries.map((entry, idx) => {
      const f = entry.file || entry;
      const rel = entry.relativePath || f.webkitRelativePath || f.name;
      return {
        index: idx,
        file: f,
        name: f.name,
        relativePath: rel,
        size: f.size,
        mime: f.type || 'application/octet-stream',
        lastModified: f.lastModified || 0,
        fingerprint: `${rel}_${f.size}_${f.lastModified || 0}`,
      };
    });
    this.textSnippet = null;
  }

  setTextSnippet(text) {
    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
    const file = new File([blob], 'shared-snippet.txt', { type: 'text/plain;charset=utf-8', lastModified: Date.now() });
    this.textSnippet = text;
    this.files = [{
      index: 0,
      file,
      name: file.name,
      relativePath: file.name,
      size: file.size,
      mime: file.type,
      lastModified: file.lastModified,
      fingerprint: `snippet_${file.size}_${file.lastModified}`,
    }];
  }

  setPassword(pw) {
    this.password = (pw || '').trim();
  }

  setVerifyIntegrity(enabled) {
    this.verifyIntegrity = Boolean(enabled);
  }

  getManifest() {
    return {
      isTextSnippet: Boolean(this.textSnippet !== null),
      textPreview: this.textSnippet !== null ? this.textSnippet : null,
      verifyIntegrity: this.verifyIntegrity,
      files: this.files.map((f) => ({
        index: f.index,
        name: f.name,
        relativePath: f.relativePath,
        size: f.size,
        mime: f.mime,
        lastModified: f.lastModified,
        fingerprint: f.fingerprint,
      })),
    };
  }

  async addPeer(peerId, meta = {}) {
    if (this.peers.has(peerId)) {
      this.removePeer(peerId);
    }

    const pc = new RTCPeerConnection({ iceServers: this.iceServers });
    const dc = pc.createDataChannel('filerelay-data', { ordered: true });
    dc.binaryType = 'arraybuffer';
    dc.bufferedAmountLowThreshold = LOW_WATERMARK;

    const peer = this._createPeerState(peerId, meta, pc, dc, null);
    this.peers.set(peerId, peer);
    this._emitPeer(peer);

    pc.onicecandidate = (e) => {
      if (e.candidate) {
        this.sendSignal(peerId, { type: 'ice', candidate: e.candidate });
      }
    };

    pc.oniceconnectionstatechange = () => {
      if (pc.iceConnectionState === 'failed') {
        peer.status = 'reconnecting';
        this._emitPeer(peer);
        try {
          pc.restartIce();
        } catch {}
      } else if (pc.iceConnectionState === 'disconnected') {
        peer.status = 'reconnecting';
        this._emitPeer(peer);
      }
    };

    dc.onopen = () => this._onPeerChannelOpen(peer);
    dc.onclose = () => this._onPeerChannelClose(peer);
    dc.onmessage = (evt) => this._onPeerMessage(peer, evt.data);

    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    this.sendSignal(peerId, { type: 'offer', sdp: pc.localDescription });
  }

  attachPeerJsConnection(conn, meta = {}) {
    // Remove previous failed/disconnected attempts from the same remote PeerJS ID
    for (const [existingId, existing] of this.peers.entries()) {
      if (
        existingId.startsWith(conn.peer + '_') &&
        ['error', 'disconnected', 'cancelled'].includes(existing.status)
      ) {
        this.removePeer(existingId);
      }
    }

    const peerId = conn.peer + '_' + (conn.connectionId || randomHex(4));
    if (this.peers.has(peerId)) {
      this.removePeer(peerId);
    }

    const peer = this._createPeerState(peerId, meta, conn.peerConnection, conn.dataChannel, conn);
    this.peers.set(peerId, peer);
    this._emitPeer(peer);

    const onOpen = () => {
      peer.pc = conn.peerConnection;
      peer.dc = conn.dataChannel;
      if (peer.dc) {
        peer.dc.binaryType = 'arraybuffer';
        peer.dc.bufferedAmountLowThreshold = LOW_WATERMARK;
      }
      this._onPeerChannelOpen(peer);
    };

    if (conn.open) {
      onOpen();
    } else {
      conn.on('open', onOpen);
    }

    conn.on('data', (data) => this._onPeerMessage(peer, data));
    conn.on('close', () => this._onPeerChannelClose(peer));
    conn.on('error', (err) => {
      peer.status = 'error';
      const msg = err?.type === 'negotiation-failed'
        ? 'NAT/firewall blocked connection'
        : (err?.message || err?.type || 'Peer connection error');
      peer.error = msg;
      this._emitPeer(peer);
    });

    return peerId;
  }

  _createPeerState(peerId, meta, pc, dc, peerJsConn) {
    return {
      peerId,
      alias: meta.alias || 'Receiver',
      device: meta.device || 'Web Browser',
      pc,
      dc,
      peerJsConn,
      status: 'connecting',
      pathMode: 'Connecting',
      rttMs: null,
      authorized: !this.password,
      authSalt: randomHex(16),
      authChallenge: randomHex(16),
      paused: false,
      cancelled: false,
      sending: false,
      currentFileIndex: 0,
      bytesSentTotal: 0,
      totalExpectedBytes: this.files.reduce((acc, f) => acc + f.size, 0),
      speedBps: 0,
      lastTickTime: performance.now(),
      lastTickBytes: 0,
      statsTimer: null,
      pendingIce: [],
    };
  }

  _onPeerChannelOpen(peer) {
    peer.status = peer.authorized ? 'ready' : 'awaiting-password';
    this._emitPeer(peer);

    if (peer.pc) {
      peer.statsTimer = setInterval(async () => {
        if (!peer.pc || peer.pc.connectionState === 'closed') return;
        const info = await inspectIcePath(peer.pc);
        peer.pathMode = info.mode;
        peer.rttMs = info.rttMs;
        this._emitPeer(peer);
      }, 2000);
    }

    if (this.password) {
      this._sendCtrl(peer, {
        type: 'AUTH_REQUIRED',
        salt: peer.authSalt,
        challenge: peer.authChallenge,
      });
    } else {
      this._sendCtrl(peer, {
        type: 'MANIFEST',
        manifest: this.getManifest(),
      });
    }
  }

  _onPeerChannelClose(peer) {
    if (peer.status !== 'completed' && peer.status !== 'cancelled') {
      peer.status = 'disconnected';
      this._emitPeer(peer);
    }
  }

  _onPeerMessage(peer, data) {
    if (typeof data === 'string') {
      try {
        const msg = JSON.parse(data);
        this._handleControl(peer, msg);
      } catch {}
    }
  }

  async handleSignal(peerId, payload) {
    const peer = this.peers.get(peerId);
    if (!peer) return;

    if (payload.type === 'answer') {
      await peer.pc.setRemoteDescription(new RTCSessionDescription(payload.sdp));
      for (const c of peer.pendingIce) {
        await peer.pc.addIceCandidate(new RTCIceCandidate(c));
      }
      peer.pendingIce = [];
    } else if (payload.type === 'ice' && payload.candidate) {
      if (peer.pc.remoteDescription) {
        await peer.pc.addIceCandidate(new RTCIceCandidate(payload.candidate));
      } else {
        peer.pendingIce.push(payload.candidate);
      }
    }
  }

  _sendCtrl(peer, obj) {
    if (peer.dc && peer.dc.readyState === 'open') {
      peer.dc.send(JSON.stringify(obj));
    }
  }

  _handleControl(peer, msg) {
    switch (msg.type) {
      case 'AUTH_RESPONSE': {
        if (!this.password) {
          peer.authorized = true;
          this._sendCtrl(peer, { type: 'AUTH_OK' });
          this._sendCtrl(peer, { type: 'MANIFEST', manifest: this.getManifest() });
          return;
        }
        const pwDigest = sha256Text(`${peer.authSalt}:${this.password}`);
        const expected = sha256Text(`${peer.authChallenge}:${pwDigest}`);
        if (msg.proof === expected) {
          peer.authorized = true;
          peer.status = 'ready';
          this._emitPeer(peer);
          this._sendCtrl(peer, { type: 'AUTH_OK' });
          this._sendCtrl(peer, { type: 'MANIFEST', manifest: this.getManifest() });
        } else {
          peer.authChallenge = randomHex(16);
          this._sendCtrl(peer, {
            type: 'AUTH_FAIL',
            salt: peer.authSalt,
            challenge: peer.authChallenge,
          });
        }
        break;
      }

      case 'START_TRANSFER': {
        if (!peer.authorized) return;
        const offsets = Array.isArray(msg.offsets) ? msg.offsets : [];
        const startFileIndex = Number(msg.startFileIndex || 0);
        this._startStreaming(peer, startFileIndex, offsets);
        break;
      }

      case 'PAUSE_TRANSFER': {
        peer.paused = true;
        peer.status = 'paused';
        peer.speedBps = 0;
        this._emitPeer(peer);
        break;
      }

      case 'RESUME_TRANSFER': {
        if (!peer.authorized) return;
        peer.paused = false;
        const fileIndex = Number(msg.fileIndex ?? peer.currentFileIndex);
        const offset = Number(msg.offset || 0);
        if (!peer.sending) {
          const offsets = [];
          offsets[fileIndex] = offset;
          this._startStreaming(peer, fileIndex, offsets);
        }
        break;
      }

      case 'CANCEL_TRANSFER': {
        peer.cancelled = true;
        peer.paused = false;
        peer.status = 'cancelled';
        peer.speedBps = 0;
        this._emitPeer(peer);
        break;
      }
    }
  }

  async _startStreaming(peer, startFileIndex = 0, offsets = []) {
    if (peer.sending) return;
    peer.sending = true;
    peer.paused = false;
    peer.cancelled = false;
    peer.status = 'transferring';
    peer.lastTickTime = performance.now();
    peer.lastTickBytes = 0;

    // Account for any already-resumed bytes in progress display
    let preCompletedBytes = 0;
    for (let i = 0; i < this.files.length; i++) {
      if (i < startFileIndex) preCompletedBytes += this.files[i].size;
      else if (i === startFileIndex) preCompletedBytes += Number(offsets[i] || 0);
    }
    peer.bytesSentTotal = preCompletedBytes;
    peer.lastTickBytes = preCompletedBytes;
    this._emitPeer(peer);

    const maxMsg = peer.pc?.sctp?.maxMessageSize || 65536;
    const chunkSize = Math.min(32768, Math.max(16384, maxMsg - 1024));

    try {
      for (let i = startFileIndex; i < this.files.length; i++) {
        if (peer.cancelled || peer.dc.readyState !== 'open') break;
        const entry = this.files[i];
        const file = entry.file;
        let offset = i === startFileIndex ? Number(offsets[i] || 0) : Number(offsets[i] || 0);
        if (offset < 0 || offset > file.size) offset = 0;

        peer.currentFileIndex = i;
        this._sendCtrl(peer, {
          type: 'FILE_START',
          fileIndex: i,
          offset,
          size: file.size,
        });

        // If starting at 0 and integrity check enabled, hash incrementally in one pass!
        const inlineHasher = (this.verifyIntegrity && offset === 0) ? new IncrementalSha256() : null;

        while (offset < file.size) {
          if (peer.cancelled || peer.dc.readyState !== 'open') break;

          if (peer.paused) {
            this._sendCtrl(peer, { type: 'TRANSFER_PAUSED', fileIndex: i, offset });
            peer.sending = false;
            return;
          }

          if (peer.dc.bufferedAmount >= HIGH_WATERMARK) {
            await waitForBufferDrain(peer.dc);
            if (peer.cancelled || peer.paused || peer.dc.readyState !== 'open') continue;
          }

          const end = Math.min(offset + chunkSize, file.size);
          const sliceBuf = await file.slice(offset, end).arrayBuffer();
          const chunkBytes = new Uint8Array(sliceBuf);

          if (inlineHasher) inlineHasher.update(chunkBytes);

          const packet = encodeChunkPacket(i, offset, chunkBytes);
          peer.dc.send(packet);

          offset = end;
          peer.bytesSentTotal += chunkBytes.byteLength;

          const now = performance.now();
          const dt = (now - peer.lastTickTime) / 1000;
          if (dt >= 0.25) {
            peer.speedBps = (peer.bytesSentTotal - peer.lastTickBytes) / dt;
            peer.lastTickTime = now;
            peer.lastTickBytes = peer.bytesSentTotal;
            this._emitPeer(peer);
          }
        }

        if (peer.cancelled || peer.dc.readyState !== 'open') break;
        if (peer.paused) {
          peer.sending = false;
          return;
        }

        let sha256 = null;
        if (this.verifyIntegrity) {
          if (inlineHasher) {
            sha256 = inlineHasher.digestHex();
          } else {
            peer.status = 'hashing';
            this._emitPeer(peer);
            sha256 = await sha256File(file);
            peer.status = 'transferring';
          }
        }

        this._sendCtrl(peer, {
          type: 'FILE_DONE',
          fileIndex: i,
          sha256,
        });
      }

      if (!peer.cancelled && !peer.paused && peer.dc.readyState === 'open') {
        peer.status = 'completed';
        peer.speedBps = 0;
        this._sendCtrl(peer, { type: 'ALL_DONE' });
        this._emitPeer(peer);
        if (this.onTransferMetric) {
          this.onTransferMetric(peer.totalExpectedBytes);
        }
      }
    } catch (err) {
      console.error('Sender stream error:', err);
      peer.status = 'error';
      peer.error = err.message;
      this._emitPeer(peer);
    } finally {
      peer.sending = false;
    }
  }

  removePeer(peerId) {
    const peer = this.peers.get(peerId);
    if (!peer) return;
    peer.cancelled = true;
    if (peer.statsTimer) clearInterval(peer.statsTimer);
    try { peer.peerJsConn?.close(); } catch {}
    try { peer.dc?.close(); } catch {}
    try { peer.pc?.close(); } catch {}
    this.peers.delete(peerId);
    if (this.onPeerUpdate) {
      this.onPeerUpdate({ peerId, removed: true });
    }
  }

  destroyAll() {
    for (const id of Array.from(this.peers.keys())) {
      this.removePeer(id);
    }
  }

  _emitPeer(peer) {
    if (!this.onPeerUpdate) return;
    this.onPeerUpdate({
      peerId: peer.peerId,
      alias: peer.alias,
      device: peer.device,
      status: peer.status,
      pathMode: peer.pathMode,
      rttMs: peer.rttMs,
      bytesSent: peer.bytesSentTotal,
      totalBytes: peer.totalExpectedBytes,
      speedBps: peer.speedBps,
      currentFileIndex: peer.currentFileIndex,
      fileCount: this.files.length,
      error: peer.error || null,
    });
  }
}

export class P2PReceiverSession {
  constructor({
    senderId,
    iceServers,
    sendSignal,
    externalConn = null,
    onStateChange,
    onConnectionError,
    onAuthRequired,
    onAuthError,
    onManifest,
    onProgress,
    onFileComplete,
    onAllComplete,
  }) {
    this.senderId = senderId;
    this.iceServers = iceServers || [{ urls: 'stun:stun.l.google.com:19302' }];
    this.sendSignal = sendSignal;
    this.externalConn = externalConn;
    this.onStateChange = onStateChange;
    this.onConnectionError = onConnectionError;
    this.onAuthRequired = onAuthRequired;
    this.onAuthError = onAuthError;
    this.onManifest = onManifest;
    this.onProgress = onProgress;
    this.onFileComplete = onFileComplete;
    this.onAllComplete = onAllComplete;

    this.pc = externalConn ? externalConn.peerConnection : new RTCPeerConnection({ iceServers: this.iceServers });
    this.dc = externalConn ? externalConn.dataChannel : null;
    this.pendingIce = [];
    this.manifest = null;
    this.writers = new Map(); // fileIndex -> ReceiverFileWriter
    this.fileStartReady = new Map(); // fileIndex -> { promise, resolve, done }
    this.completedResults = new Map(); // fileIndex -> result
    this.writeQueues = new Map(); // fileIndex -> Promise chain
    this.ctrlQueue = Promise.resolve();
    this.resumeOffsets = [];
    this.fileReceivedBytes = [];
    this.directHandles = new Map();

    this.authSalt = '';
    this.authChallenge = '';
    this.status = 'connecting';
    this.pathMode = 'Connecting';
    this.rttMs = null;
    this.statsTimer = null;
    this.connectTimer = null;

    this.totalBytes = 0;
    this.receivedBytesTotal = 0;
    this.speedBps = 0;
    this.lastTickTime = performance.now();
    this.lastTickBytes = 0;
    this.paused = false;
    this.currentFileIndex = 0;

    if (this.externalConn) {
      this._setupExternalConnection(this.externalConn);
    } else {
      this._setupPeerConnection();
    }
  }

  _setupExternalConnection(conn) {
    this.connectTimer = setTimeout(() => {
      if (this.status === 'connecting') {
        this._setState('error');
        if (this.onConnectionError) {
          this.onConnectionError('Connection timed out while traversing NAT/firewall. Please retry.');
        }
      }
    }, 22000);

    const onOpen = () => {
      if (this.connectTimer) {
        clearTimeout(this.connectTimer);
        this.connectTimer = null;
      }
      this.pc = conn.peerConnection;
      this.dc = conn.dataChannel;
      if (this.dc) this.dc.binaryType = 'arraybuffer';
      this._setState('connected');
      if (this.pc) {
        this.statsTimer = setInterval(async () => {
          if (!this.pc || this.pc.connectionState === 'closed') return;
          const info = await inspectIcePath(this.pc);
          this.pathMode = info.mode;
          this.rttMs = info.rttMs;
          this._emitProgress();
        }, 2000);
      }
    };

    if (conn.open) {
      onOpen();
    } else {
      conn.on('open', onOpen);
    }

    conn.on('data', (data) => this._dispatchIncomingData(data));
    conn.on('close', () => {
      if (this.connectTimer) {
        clearTimeout(this.connectTimer);
        this.connectTimer = null;
      }
      if (this.status !== 'completed' && this.status !== 'cancelled' && this.status !== 'error') {
        this._setState('disconnected');
      }
    });
    conn.on('error', (err) => {
      if (this.connectTimer) {
        clearTimeout(this.connectTimer);
        this.connectTimer = null;
      }
      if (this.status !== 'completed' && this.status !== 'cancelled') {
        this._setState('error');
        if (this.onConnectionError) {
          const msg = err?.type === 'negotiation-failed'
            ? 'Direct WebRTC negotiation failed (strict NAT/firewall). Click Retry to try again.'
            : (err?.message || 'Peer connection failed.');
          this.onConnectionError(msg);
        }
      }
    });
  }

  _dispatchIncomingData(data) {
    if (typeof data === 'string') {
      try {
        const msg = JSON.parse(data);
        this.ctrlQueue = this.ctrlQueue
          .then(() => this._handleControl(msg))
          .catch((err) => console.error('Control handler error:', err));
      } catch {}
    } else if (data instanceof ArrayBuffer) {
      this._handleChunk(data);
    } else if (ArrayBuffer.isView(data)) {
      const slice = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
      this._handleChunk(slice);
    } else if (data instanceof Blob) {
      data.arrayBuffer().then((buf) => this._handleChunk(buf)).catch(() => {});
    }
  }

  _setupPeerConnection() {
    this.pc.onicecandidate = (e) => {
      if (e.candidate) {
        this.sendSignal(this.senderId, { type: 'ice', candidate: e.candidate });
      }
    };

    this.pc.oniceconnectionstatechange = () => {
      const s = this.pc.iceConnectionState;
      if (s === 'disconnected' || s === 'failed') {
        this._setState('reconnecting');
      }
    };

    this.pc.ondatachannel = (evt) => {
      this.dc = evt.channel;
      this.dc.binaryType = 'arraybuffer';

      this.dc.onopen = () => {
        this._setState('connected');
        this.statsTimer = setInterval(async () => {
          if (this.pc.connectionState === 'closed') return;
          const info = await inspectIcePath(this.pc);
          this.pathMode = info.mode;
          this.rttMs = info.rttMs;
          this._emitProgress();
        }, 2000);
      };

      this.dc.onclose = () => {
        if (this.status !== 'completed' && this.status !== 'cancelled') {
          this._setState('disconnected');
        }
      };

      this.dc.onmessage = (msgEvt) => this._dispatchIncomingData(msgEvt.data);
    };
  }

  async handleSignal(payload) {
    if (payload.type === 'offer') {
      await this.pc.setRemoteDescription(new RTCSessionDescription(payload.sdp));
      for (const c of this.pendingIce) {
        await this.pc.addIceCandidate(new RTCIceCandidate(c));
      }
      this.pendingIce = [];
      const answer = await this.pc.createAnswer();
      await this.pc.setLocalDescription(answer);
      this.sendSignal(this.senderId, { type: 'answer', sdp: this.pc.localDescription });
    } else if (payload.type === 'ice' && payload.candidate) {
      if (this.pc.remoteDescription) {
        await this.pc.addIceCandidate(new RTCIceCandidate(payload.candidate));
      } else {
        this.pendingIce.push(payload.candidate);
      }
    }
  }

  _sendCtrl(obj) {
    if (this.dc && this.dc.readyState === 'open') {
      this.dc.send(JSON.stringify(obj));
    }
  }

  submitPassword(password) {
    const pwDigest = sha256Text(`${this.authSalt}:${password}`);
    const proof = sha256Text(`${this.authChallenge}:${pwDigest}`);
    this._sendCtrl({ type: 'AUTH_RESPONSE', proof });
  }

  async _handleControl(msg) {
    switch (msg.type) {
      case 'AUTH_REQUIRED': {
        this.authSalt = msg.salt;
        this.authChallenge = msg.challenge;
        this._setState('awaiting-password');
        if (this.onAuthRequired) this.onAuthRequired();
        break;
      }

      case 'AUTH_FAIL': {
        this.authSalt = msg.salt;
        this.authChallenge = msg.challenge;
        if (this.onAuthError) this.onAuthError();
        break;
      }

      case 'AUTH_OK': {
        this._setState('connected');
        break;
      }

      case 'MANIFEST': {
        this.manifest = msg.manifest;
        this.totalBytes = this.manifest.files.reduce((acc, f) => acc + f.size, 0);
        // Check OPFS for resumable byte offsets
        this.resumeOffsets = await Promise.all(
          this.manifest.files.map((f) => getResumeOffset(f))
        );
        this.fileReceivedBytes = this.resumeOffsets.slice();
        this.receivedBytesTotal = this.fileReceivedBytes.reduce((a, b) => a + b, 0);

        // Pre-create deferred write queues for every file so chunks never drop
        this.fileStartReady.clear();
        this.writeQueues.clear();
        this.manifest.files.forEach((_, idx) => {
          let resolveFn;
          const promise = new Promise((res) => {
            resolveFn = res;
          });
          this.fileStartReady.set(idx, { promise, resolve: resolveFn, done: false });
          this.writeQueues.set(idx, promise);
        });

        this._setState('ready');
        if (this.onManifest) {
          this.onManifest(this.manifest, this.resumeOffsets);
        }
        break;
      }

      case 'FILE_START': {
        const idx = msg.fileIndex;
        this.currentFileIndex = idx;
        this._setState('receiving');
        this.lastTickTime = performance.now();

        const fileMeta = this.manifest.files[idx];
        const resumeFrom = Number(msg.offset || 0);
        this.fileReceivedBytes[idx] = resumeFrom;
        this.receivedBytesTotal = this.fileReceivedBytes.reduce((a, b) => a + b, 0);
        this.lastTickBytes = this.receivedBytesTotal;

        const directHandle = this.directHandles.get(idx) || null;
        const writer = new ReceiverFileWriter(fileMeta, { directHandle });
        this.writers.set(idx, writer);

        const gate = this.fileStartReady.get(idx);
        const initPromise = writer.init(resumeFrom);
        if (gate && !gate.done) {
          await initPromise;
          gate.done = true;
          gate.resolve();
        } else {
          // Resuming an already-started file
          const prev = this.writeQueues.get(idx) || Promise.resolve();
          const chained = prev.then(() => initPromise);
          this.writeQueues.set(idx, chained);
          await chained;
        }
        break;
      }

      case 'TRANSFER_PAUSED': {
        const writer = this.writers.get(msg.fileIndex);
        const q = this.writeQueues.get(msg.fileIndex) || Promise.resolve();
        await q;
        if (writer) await writer.pause();
        this._setState('paused');
        this.speedBps = 0;
        this._emitProgress();
        break;
      }

      case 'FILE_DONE': {
        const idx = msg.fileIndex;
        const q = this.writeQueues.get(idx) || Promise.resolve();
        await q;
        const writer = this.writers.get(idx);
        const fileMeta = this.manifest.files[idx];
        if (writer) {
          this._setState('verifying');
          const result = await writer.finalize(msg.sha256 || null);
          this.completedResults.set(idx, result);
          if (this.onFileComplete) {
            this.onFileComplete(idx, fileMeta, result);
          }
        }
        break;
      }

      case 'ALL_DONE': {
        this.receivedBytesTotal = this.totalBytes;
        this._setState('completed');
        this.speedBps = 0;
        this._emitProgress();
        if (this.onAllComplete) {
          this.onAllComplete(this.manifest, this.completedResults);
        }
        break;
      }
    }
  }

  _handleChunk(arrayBuffer) {
    const { fileIndex, payload } = decodeChunkPacket(arrayBuffer);
    const prevQueue = this.writeQueues.get(fileIndex);
    if (!prevQueue) return;

    const copy = new Uint8Array(payload); // copy view safely across async disk write
    const nextQueue = prevQueue.then(async () => {
      const writer = this.writers.get(fileIndex);
      if (writer) await writer.writeChunk(copy);
    });
    this.writeQueues.set(fileIndex, nextQueue);

    this.fileReceivedBytes[fileIndex] = (this.fileReceivedBytes[fileIndex] || 0) + copy.byteLength;
    this.receivedBytesTotal = this.fileReceivedBytes.reduce((a, b) => a + b, 0);
    const now = performance.now();
    const dt = (now - this.lastTickTime) / 1000;
    if (dt >= 0.25) {
      this.speedBps = (this.receivedBytesTotal - this.lastTickBytes) / dt;
      this.lastTickTime = now;
      this.lastTickBytes = this.receivedBytesTotal;
      this._emitProgress();
    }
  }

  async startDownload({ directSaveSingle = false, freshRestart = false } = {}) {
    if (!this.manifest) return;
    let startFileIndex = 0;
    const offsets = new Array(this.manifest.files.length).fill(0);

    if (freshRestart) {
      for (const f of this.manifest.files) {
        await clearPartialFile(f);
      }
      this.resumeOffsets = offsets.slice();
      this.fileReceivedBytes = offsets.slice();
      this.receivedBytesTotal = 0;
    } else {
      for (let i = 0; i < this.manifest.files.length; i++) {
        const resOff = this.resumeOffsets[i] || 0;
        if (resOff >= this.manifest.files[i].size && this.manifest.files[i].size > 0) {
          offsets[i] = this.manifest.files[i].size;
          if (i === startFileIndex) startFileIndex++;
        } else {
          offsets[i] = resOff;
          break;
        }
      }
      if (startFileIndex >= this.manifest.files.length) {
        startFileIndex = 0;
        offsets.fill(0);
      }
    }

    if (directSaveSingle && this.manifest.files.length === 1 && window.showSaveFilePicker) {
      try {
        const handle = await window.showSaveFilePicker({
          suggestedName: this.manifest.files[0].name,
        });
        this.directHandles.set(0, handle);
      } catch (err) {
        if (err.name === 'AbortError') return;
      }
    }

    this.paused = false;
    this._sendCtrl({
      type: 'START_TRANSFER',
      startFileIndex,
      offsets,
    });
  }

  pause() {
    this.paused = true;
    this._sendCtrl({ type: 'PAUSE_TRANSFER' });
  }

  async resume() {
    if (!this.manifest) return;
    this.paused = false;
    const idx = this.currentFileIndex;
    const writer = this.writers.get(idx);
    const offset = writer ? writer.bytesWritten : (this.resumeOffsets[idx] || 0);
    this._sendCtrl({
      type: 'RESUME_TRANSFER',
      fileIndex: idx,
      offset,
    });
  }

  cancel() {
    this._setState('cancelled');
    this._sendCtrl({ type: 'CANCEL_TRANSFER' });
    this.destroy();
  }

  async saveCompletedFile(fileIndex) {
    const result = this.completedResults.get(fileIndex);
    const meta = this.manifest?.files[fileIndex];
    if (!result || !meta) return;
    if (result.alreadySavedToDisk) return;
    if (result.file) {
      await triggerBrowserDownload(result.file, meta.name, meta.mime);
    }
  }

  async saveAllCompletedFiles() {
    if (!this.manifest) return;
    for (let idx = 0; idx < this.manifest.files.length; idx++) {
      await this.saveCompletedFile(idx);
      if (idx < this.manifest.files.length - 1) {
        await new Promise((r) => setTimeout(r, 250));
      }
    }
  }

  _setState(state) {
    this.status = state;
    if (this.onStateChange) this.onStateChange(state);
    this._emitProgress();
  }

  _emitProgress() {
    if (!this.onProgress) return;
    this.onProgress({
      status: this.status,
      pathMode: this.pathMode,
      rttMs: this.rttMs,
      receivedBytes: this.receivedBytesTotal,
      totalBytes: this.totalBytes,
      speedBps: this.speedBps,
      currentFileIndex: this.currentFileIndex,
      fileCount: this.manifest ? this.manifest.files.length : 0,
    });
  }

  destroy() {
    if (this.statsTimer) clearInterval(this.statsTimer);
    if (this.connectTimer) clearTimeout(this.connectTimer);
    for (const w of this.writers.values()) {
      w.pause().catch(() => {});
    }
    try { this.externalConn?.close(); } catch {}
    try { this.dc?.close(); } catch {}
    try { this.pc?.close(); } catch {}
  }
}
