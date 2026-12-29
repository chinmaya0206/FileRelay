# FileRelay — Direct P2P File Transfer

Browser-to-browser WebRTC file sharing with OPFS disk streaming, backpressure flow control, resumable downloads, SHA-256 verification, password protection, QR sharing, and nearby pairing.

## Features
- **Zero Cloud Storage:** Files stream directly between peers over DTLS-encrypted WebRTC DataChannels.
- **No File Size Limit:** Chunks stream incrementally to disk via OPFS without filling RAM.
- **Byte-Offset Resume:** Interrupted transfers resume from the exact byte saved on disk.
- **SHA-256 Verification & Password Gate:** Optional password lock and automatic integrity checks.

## Deploy on Cloudflare Pages (24/7 Free Static Hosting)
FileRelay automatically detects static hosting (when `/api/health` is absent) and switches to Cloud P2P Signaling via PeerJS (`https://peerjs.com`), client-side SVG QR generation, and `BroadcastChannel` local discovery.

1. Connect this repository to **Cloudflare Pages**.
2. Set **Framework preset** to `None`.
3. Leave **Build command** empty.
4. Set **Build output directory** to `public`.
5. Click **Save and Deploy** (`_redirects` is already included inside `public/` for `/s/*` and `/nearby` routes).

## Self-Host Locally or with Docker (Optional)
If you want your own self-hosted WebSocket signaling server (`/ws`) and LAN IP-based discovery:

```bash
npm install
npm start
```

Then open `http://localhost:3000`. Optional environment variables: `PORT`, `HOST`, `TURN_URL`, `TURN_USER`, `TURN_PASS`.

---
*Copyright © 2026 chinmaya0206. All rights reserved. Source code is viewable for reference only; copying, modifying, or redistributing is prohibited.*
