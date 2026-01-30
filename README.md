# SSE Server

A **Server-Sent Events (SSE)** server written in Go. It supports one-way real-time connections (server → client), manages many concurrent connections, and broadcasts messages to all connected clients.

## Features

- **SSE endpoint** — Long-lived client connections for real-time events
- **Broadcast** — Send messages to all clients, or by **group** / client IDs (JSON body or query params)
- **Status** — View connected client count and uptime
- **Health check** — Endpoint to verify server is running
- **Graceful shutdown** — Clean shutdown on SIGINT/SIGTERM
- **Rate limiting** — Limit concurrent connections
- **Environment-based config** — Port, timeouts, keep-alive, max connections

## Requirements

- Go 1.21+

## Project structure

```
├── main.go              # Entry point, router, graceful shutdown
├── config/
│   └── config.go        # Configuration (env)
├── handler/
│   ├── sse.go           # SSE handler, broadcast handler, status
│   └── middleware.go    # Timeout, rate limit
├── manager/
│   ├── connection.go    # Client connection management
│   └── broadcast.go     # Broadcast logic (if used)
├── go.mod
└── README.md
```

## Configuration

| Environment variable   | Default   | Description              |
|------------------------|-----------|--------------------------|
| `PORT`                 | `8080`    | HTTP port                |
| `READ_TIMEOUT`         | `300s`    | Request read timeout     |
| `WRITE_TIMEOUT`        | `300s`    | Response write timeout   |
| `KEEP_ALIVE_INTERVAL`  | `15s`     | SSE keep-alive interval  |
| `MAX_CONNECTIONS`      | `1000000` | Max concurrent connections |
| `MESSAGE_BUFFER_SIZE`  | `256`     | Message buffer size      |
| `MAX_HEADER_BYTES`     | `1048576` | Max header size (1MB)    |

## API

### 1. Connect to SSE — `GET /events`

Clients connect to receive events. The server sends a `connected` event on success, then streams broadcast messages and keep-alive.

**Query params:**

- `groups` — Comma-separated group names. Client will receive only broadcasts targeting those groups (and “all”). Example: `?groups=room1,room2`

**Example (curl):**

```bash
curl -N http://localhost:8080/events
curl -N "http://localhost:8080/events?groups=room1,room2"
```

**Example (JavaScript):**

```javascript
const es = new EventSource('http://localhost:8080/events?groups=room1');

es.addEventListener('connected', (e) => {
  const data = JSON.parse(e.data);
  console.log('Connected:', data);
});

es.onmessage = (e) => {
  const data = JSON.parse(e.data);
  console.log('Message:', data);
};
```

### 2. Broadcast — `POST /broadcast`

Send a message to all connected clients, or to specific **groups** or **client IDs**.

**Query params (broadcast to all):**

```bash
curl -X POST "http://localhost:8080/broadcast?message=hello"
curl -X POST "http://localhost:8080/broadcast?event=notification&message=hello"
```

**JSON body (broadcast to all):**

```bash
curl -X POST "http://localhost:8080/broadcast" \
  -H "Content-Type: application/json" \
  -d '{"message":"hello","event":"notification"}'
```

**JSON body with target (broadcast by group or client IDs):**

- `target.all` — `true` = send to all (default when no target).
- `target.groups` — send only to clients that joined these groups (e.g. `["room1","room2"]`).
- `target.client_ids` — send only to these client IDs.
- `target.exclude` — client IDs to exclude (works with `all` or `groups`).

```bash
# Send only to clients in group "room1"
curl -X POST "http://localhost:8080/broadcast" \
  -H "Content-Type: application/json" \
  -d '{"message":"hello","target":{"groups":["room1"]}}'

# Send to groups room1 and room2, excluding one client
curl -X POST "http://localhost:8080/broadcast" \
  -H "Content-Type: application/json" \
  -d '{"message":"hello","target":{"groups":["room1","room2"],"exclude":["client-id-to-exclude"]}}'

# Send to specific client IDs
curl -X POST "http://localhost:8080/broadcast" \
  -H "Content-Type: application/json" \
  -d '{"message":"hello","target":{"client_ids":["id1","id2"]}}'
```

**Response (202 Accepted):**

```json
{
  "status": "accepted",
  "clients": 5
}
```

### 3. Status — `GET /status`

View server status.

```bash
curl http://localhost:8080/status
```

**Response:**

```json
{
  "connected_clients": 5,
  "timestamp": 1738234567,
  "uptime": "1h30m0s"
}
```

### 4. Health — `GET /health`

Check if the server is up.

```bash
curl http://localhost:8080/health
# OK
```

## Run and build

**Run directly:**

```bash
go run .
```

**Run on a different port:**

```bash
PORT=3000 go run .
```

**Build binary:**

```bash
go build -o sse-server .
./sse-server
```

**Stop server:** `Ctrl+C` — server performs a graceful shutdown within 30 seconds.

## License

MIT
