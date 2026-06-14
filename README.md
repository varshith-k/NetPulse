# NetPulse: Distributed Real-Time Communication System

NetPulse is a C++17 TCP/UDP communication project built for systems and networking interviews. It demonstrates socket programming, multithreaded connection handling, message routing, structured logging, metrics, graceful disconnects, and UDP heartbeat discovery on Linux/macOS terminals.

## Architecture

```text
TCP clients
  | JOIN / CHAT / DIRECT / PING / LEAVE frames
  v
NetPulse server
  |-- accept thread: accepts TCP clients
  |-- client worker threads: one thread per connected client
  |-- routing layer: broadcast and direct delivery
  |-- metrics thread: active clients, msg/sec, avg latency
  |-- UDP heartbeat thread: optional discovery beacon
```

Messages use a length-prefixed TCP frame. Each payload contains type, id, timestamp, sender, target, and body. The server acknowledges routed messages and records delivery failures when a target disconnects or cannot be reached.

## Features

- TCP chat server supporting multiple concurrent clients.
- Interactive and scripted TCP clients.
- Message routing for broadcast chat and direct messages.
- Graceful disconnects with `LEAVE` and socket cleanup.
- Basic reliability: length-prefixed frames, complete-send loop, ACK/SYSTEM responses, delivery failure tracking.
- UDP broadcast heartbeat for service discovery.
- Structured JSON logs for connection events, routing, errors, metrics, and latency.
- Performance metrics: active clients, messages/sec, average observed latency.
- Multi-client simulation script for basic testing.

## Build

```bash
make
```

Outputs:

```text
bin/netpulse_server
bin/netpulse_client
bin/netpulse_discovery
```

## Run

Start the server:

```bash
./bin/netpulse_server --port 5050 --udp-port 5051 --verbose
```

Start clients in separate terminals:

```bash
./bin/netpulse_client --host 127.0.0.1 --port 5050 --name alice
./bin/netpulse_client --host 127.0.0.1 --port 5050 --name bob
```

Client commands:

```text
hello everyone
/dm bob private hello
/ping
/quit
```

Listen for UDP server heartbeat:

```bash
./bin/netpulse_discovery --udp-port 5051 --seconds 10
```

Run the multi-client simulation:

```bash
make test
```

The simulation defaults to TCP port `15050` to avoid colliding with common local development ports.

You can tune the simulation:

```bash
CLIENTS=20 MESSAGES=10 PORT=5050 ./tests/simulate_clients.sh
```

## Sample Output

Server logs are structured JSON:

```json
{"ts":"2026-05-24T14:00:00Z","level":"INFO","event":"client_joined","message":"name=alice endpoint=127.0.0.1:54122"}
{"ts":"2026-05-24T14:00:01Z","level":"INFO","event":"message_route","message":"from=alice bytes=14"}
{"ts":"2026-05-24T14:00:05Z","level":"INFO","event":"metrics","message":"{\"active_clients\":2,\"messages_received\":8,\"messages_delivered\":13,\"delivery_failures\":0,\"messages_per_sec\":1.60,\"avg_latency_ms\":0.42}"}
```

Client output:

```text
[SYSTEM] server -> alice: connected as alice (0 ms)
[CHAT] bob -> all: hello everyone (1 ms)
[ACK] server -> alice: broadcast delivered (0 ms)
```

UDP discovery output:

```text
Listening for UDP NetPulse heartbeat on port 5051...
192.168.1.12:5051 NETPULSE_HEARTBEAT tcp_port=5050 active_clients=2 ts_ms=1779631200000
```

## Resume Talking Points

- Built a multithreaded C++ TCP server with one worker thread per client and synchronized shared connection state.
- Designed a compact application protocol with length-prefixed frames to avoid partial-read bugs common in TCP streams.
- Implemented broadcast/direct message routing, ACKs, delivery failure tracking, and graceful disconnect handling.
- Added UDP heartbeat discovery to show hybrid TCP/UDP communication patterns.
- Instrumented the system with structured logs and live metrics for throughput, active connections, and latency.
- Created a load simulation script to validate concurrent clients and message delivery behavior.

## File Layout

```text
include/
  client.hpp
  logger.hpp
  metrics.hpp
  net_utils.hpp
  protocol.hpp
  server.hpp
src/
  client.cpp
  discovery.cpp
  logger.cpp
  metrics.cpp
  net_utils.cpp
  server.cpp
tests/
  simulate_clients.sh
Makefile
README.md
```
