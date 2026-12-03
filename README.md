# kwinks

Chatting app with messages, screen share and calls.

- `crates/app`: the native macOS client (Rust, GPUI Kit). It handles chat, voice calls (WebRTC with Opus) and screen sharing.
- `server`: the Go room server. It relays chat messages and WebRTC signaling over WebSocket.
- `worker`: the Cloudflare Worker. It runs one `server` container per room (Cloudflare Containers).

## Run locally

```sh
PORT=8787 go run ./server     # rooms at ws://localhost:8787/rooms/<room>/ws
cargo run -p kwinks           # connect to ws://localhost:8787
```

Open two copies of the client, join the same room, and press **Start call**.
macOS asks for Microphone and Screen Recording access the first time.

## Deploy

Deploying needs Docker running, because Wrangler builds `server/Dockerfile` into the container image.

```sh
cd worker && npm install && npx wrangler deploy
```

Then point the client at `wss://kwinks.<your-subdomain>.workers.dev`.

## Tests

```sh
cd server && go test ./...
cargo test -p kwinks
# end to end against a running server (uses the real mic and screen):
cargo test -p kwinks -- --ignored
```

## How calls work

Each pair of people in a call gets its own peer connection (a mesh), so it suits small groups.
Audio is Opus at 48 kHz. Screen share sends JPEG frames at about 5 fps over a data channel.
ICE uses Cloudflare's public STUN server only. Add TURN (Cloudflare Realtime TURN) for peers behind strict NATs.
