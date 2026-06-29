# telemetry-ingestor — Design Spec

**Date:** 2026-06-27
**Branch:** feat/sql → new branch per implementation

---

## Goal

Build `telemetry-ingestor`: a service that polls industrial machines over Modbus TCP, normalizes readings into the canonical event envelope, and publishes them to Redis Streams (`oxkern:telemetry`). Also deliver the real Redis Streams `Bus` implementation to replace the current `Stub`.

---

## Scope

- `internal/bus/redis.go` — real Redis Streams `Bus`
- `cmd/telemetry-ingestor/main.go` — config loading, wires components
- `cmd/telemetry-ingestor/service.go` — HTTP server (`/healthz`), graceful shutdown
- `cmd/telemetry-ingestor/poller.go` — goroutine-per-device Modbus poller
- `devices.json` — example device/register config at repo root
- `docker-compose.yml` — add `telemetry-ingestor` service
- `Taskfile.yml` — add `telemetry-ingestor` to SERVICES list

---

## New dependencies

| Package | Reason |
|---|---|
| `github.com/goburrow/modbus` | Modbus TCP client — no stdlib alternative |
| `github.com/redis/go-redis/v9` | Redis Streams — needed for real Bus impl |

---

## Configuration

Environment variables (prefix `TELEMETRY_INGESTOR`):

| Variable | Default | Description |
|---|---|---|
| `TELEMETRY_INGESTOR_HTTP_ADDR` | `:8082` | HTTP listen address |
| `REDIS_ADDR` | `localhost:6379` | Shared Redis address |
| `TELEMETRY_INGESTOR_DEVICES_FILE` | `./devices.json` | Path to device config |

---

## `devices.json` format

```json
{
  "devices": [
    {
      "id": "plasma-01",
      "host": "192.168.1.10",
      "port": 502,
      "slave_id": 1,
      "poll_interval": "1s",
      "registers": [
        {
          "address": 100,
          "type": "holding",
          "data_type": "float32",
          "name": "arc_voltage",
          "unit": "V",
          "scale": 1.0
        },
        {
          "address": 102,
          "type": "holding",
          "data_type": "uint16",
          "name": "plasma_current",
          "unit": "A",
          "scale": 0.1
        },
        {
          "address": 200,
          "type": "input",
          "data_type": "int16",
          "name": "coolant_temp",
          "unit": "°C",
          "scale": 0.1
        }
      ]
    }
  ]
}
```

**Fields:**

- `id` — arbitrary string, used as `device_id` in events; should match an asset ID in asset-registry
- `host` / `port` — Modbus TCP endpoint (default port 502)
- `slave_id` — Modbus unit ID (1–247)
- `poll_interval` — Go duration string, per-device (`"500ms"`, `"1s"`, `"5s"`)
- `registers[].address` — Modbus register address (0-based)
- `registers[].type` — `"holding"` or `"input"`
- `registers[].data_type` — `"uint16"` (default), `"int16"`, `"uint32"`, `"int32"`, `"float32"`
- `registers[].name` — free-form semantic name (e.g. `"arc_voltage"`, `"spindle_speed"`)
- `registers[].unit` — free-form unit string (e.g. `"V"`, `"rpm"`, `"°C"`)
- `registers[].scale` — multiplier applied after type conversion (omit or `1.0` for no scaling)

`uint32`, `int32`, and `float32` each occupy 2 consecutive Modbus registers.

---

## Event published to `oxkern:telemetry`

```json
{
  "id": "a3f1c9d2e4b60018",
  "source": "telemetry-ingestor",
  "type": "telemetry.reading",
  "ts": "2025-04-10T14:32:00Z",
  "payload": {
    "device_id": "plasma-01",
    "readings": [
      { "name": "arc_voltage",    "value": 142.5, "unit": "V"  },
      { "name": "plasma_current", "value": 38.2,  "unit": "A"  },
      { "name": "coolant_temp",   "value": 21.0,  "unit": "°C" }
    ]
  }
}
```

Uses the existing `event.New()` helper from `internal/event`.

---

## Architecture

### `internal/bus/redis.go`

Implements the `Bus` interface using `go-redis/v9`:

- `Publish` → `XADD <stream> * data <json-encoded-event>`
- `Subscribe` → `XGROUP CREATE` (ignore "already exists"), blocking `XREADGROUP` loop, `XACK` on successful handler return

### `poller.go` — Poller struct

```
Poller.Start(ctx):
  for each device:
    go pollDevice(ctx, device)

pollDevice(ctx, device):
  create Modbus TCP client
  ticker := time.NewTicker(device.PollInterval)
  for:
    select:
      case <-ticker.C:
        readings = []
        for each register:
          raw = client.ReadHoldingRegisters / ReadInputRegisters
          value = convert(raw, data_type) * scale
          readings = append(readings, Reading{name, value, unit})
        ev = event.New("telemetry-ingestor", "telemetry.reading", payload)
        bus.Publish(ctx, "oxkern:telemetry", ev)
      case <-ctx.Done():
        return
  on Modbus error: log warning, continue (retry next tick)
```

### `service.go`

Mirrors `asset-registry/service.go` pattern exactly:
- `Run(ctx)` starts HTTP server
- Registers `GET /healthz`
- Graceful shutdown on ctx cancellation

### `main.go`

1. Load config
2. Connect Redis bus (`bus.NewRedis`)
3. Load and parse `devices.json`
4. Start `Poller`
5. Start `Service` (HTTP)
6. Block until signal

---

## Error handling

- Modbus read error on a register: log warning, skip that register for this tick, include the rest
- Device unreachable: log warning per tick, keep goroutine alive (reconnects automatically via goburrow/modbus)
- Redis publish error: log error, continue (don't crash)
- Bad `devices.json`: fatal at startup

---

## What is NOT in scope

- Coil and discrete input register types (can be added later)
- Persistent retry / circuit breaker per device
- Dynamic device list reload (requires restart)
- Authentication or TLS for Modbus connections
- Buffering events when Redis is unavailable
