# FileRelay — Direct P2P File Transfer

Browser-to-browser WebRTC file sharing with OPFS disk streaming, backpressure flow control, resumable downloads, SHA-256 verification, password protection, QR sharing, and same-network/nearby pairing.

## Deploy on Netlify (Static — Zero Backend Needed)
FileRelay automatically detects static hosting (when `/api/health` is absent) and switches to **Cloud P2P Signaling** via PeerJS (`0.peerjs.com`), client-side SVG QR generation, and `BroadcastChannel` local tab discovery.

### Option 1: Netlify Drop (Drag & Drop)
1. Unzip `filerelay-netlify-drop.zip` (or use the `public/` folder).
2. Go to [app.netlify.com/drop](https://app.netlify.com/drop).
3. Drag and drop the folder onto Netlify Drop — live in seconds! (`_redirects` is already included for `/s/*` and `/nearby` routes.)

### Option 2: Netlify Git / CLI Deploy
1. Connect the repository to Netlify (or run `npx netlify-cli deploy --prod`).
2. `netlify.toml` is already configured with `publish = "public"` and SPA redirects.
   - Build command: *(leave empty — no build step needed)*
   - Publish directory: `public`

## Self-Host Locally or with Docker (Optional)
If you want your own self-hosted WebSocket signaling server (`/ws`) and LAN IP-based discovery:
```bash
npm install
npm start
```
Then open `http://localhost:3000`. Optional env vars: `PORT`, `HOST`, `TURN_URL`, `TURN_USER`, `TURN_PASS`.
