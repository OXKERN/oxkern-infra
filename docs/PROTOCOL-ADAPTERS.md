# Protocol Adapters

oxkern-infra is a **platform**, not a protocol library.

The platform handles versioning, distribution, diffing, eventing, and storage.
How data gets from a physical machine into the platform is intentionally left open.
Anyone — a manufacturer, an integrator, or an end user — can write an adapter.

---

## The contract

An adapter has one job: collect data from a machine and deliver it to the platform.

**Input:** whatever the machine speaks (Modbus, OPC-UA, a proprietary serial protocol,
a shared folder, a REST API, a CSV file).

**Output:** a snapshot pushed to `config-store` via HTTP, or a telemetry reading pushed
to `oxkern:telemetry` via Redis Streams.

That is the entire contract. The platform does not care what happens before that POST
request arrives.

---

## Two adapter types

### Telemetry adapter

Reads live sensor data and publishes it to the event bus.

```
machine sensor → [adapter] → XADD oxkern:telemetry
```

Payload format:
```json
{
  "id": "a3f1c9d2e4b60018",
  "source": "my-adapter",
  "type": "telemetry.reading",
  "ts": "2026-07-01T13:00:00Z",
  "payload": {
    "device_id": "plasma-01",
    "readings": [
      { "name": "arc_voltage",    "value": 142.5, "unit": "V"  },
      { "name": "plasma_current", "value": 38.2,  "unit": "A"  }
    ]
  }
}
```

### Config adapter

Reads machine parameters and files, detects changes, and pushes snapshots.

```
machine config → [adapter] → POST /api/v1/snapshots
```

Request body:
```json
{
  "asset_id":   "plasma-01",
  "agent_id":   "my-adapter-hostname",
  "trigger":    "change",
  "parameters": {
    "kerf_width":   1.2,
    "pierce_delay": 0.3,
    "gas_pressure": 5.0
  },
  "files": [
    {
      "name":     "cut-profile-A.cnc",
      "checksum": "sha256:abc123...",
      "content":  "<base64-encoded file bytes>"
    }
  ]
}
```

---

## Protocol viability reference

This is the realistic picture for common industrial protocols.

| Protocol | Machines | Viability | Notes |
|---|---|---|---|
| **Modbus TCP** | Plasma cutters, VFDs, PLCs, sensors | ✅ Built-in | Port 502, widely supported |
| **Modbus RTU** | Older PLCs, sensors via RS-485 | ✅ Easy | Same as TCP, serial port |
| **MTConnect** | FANUC, Mazak, Okuma, Haas CNCs | ✅ Easy | HTTP + XML, open standard |
| **OPC-UA** | Modern PLCs, Siemens, Beckhoff | ✅ Good | Open standard, Go library available |
| **Siemens S7** | S7-200, 300, 400, 1200, 1500 | ✅ Good | Go library available |
| **EtherNet/IP** | Allen-Bradley / Rockwell PLCs | ⚠️ Medium | Go library available |
| **FANUC FOCAS2** | FANUC CNC controllers | ⚠️ Medium | C library, requires CGo wrapping |
| **Heidenhain DNC** | Heidenhain CNC controllers | ⚠️ Medium | Serial/TCP, documented protocol |
| **EtherCAT** | Beckhoff, high-speed motion | ❌ Hard | Kernel-level real-time, C only |
| **PROFINET** | Siemens production lines | ❌ Hard | Proprietary stack, hardware-dependent |
| **PROFIBUS** | Legacy Siemens, older PLCs | ❌ Hard | Hardware gateway required |

> **80% of common machines** (plasma, CNC with Modbus or MTConnect, Siemens/Schneider PLCs)
> are straightforward to integrate. EtherCAT and PROFINET require dedicated hardware
> gateways and are out of scope for software-only adapters.

---

## How to write an adapter

An adapter is any program that can make HTTP requests and optionally connect to Redis.
Language, framework, and runtime are irrelevant to the platform.

### Minimum viable adapter (any language)

```
1. Connect to the machine using its native protocol
2. Read parameters and/or files
3. Compute a checksum of the current state
4. If checksum differs from the last push, or baseline interval elapsed:
   POST https://config-store/api/v1/snapshots
   Authorization: Bearer <api-key>
   Content-Type: application/json
   { "asset_id": "...", "agent_id": "...", "trigger": "change|scheduled", ... }
5. Wait for next poll interval, repeat
```

### Built-in adapter (Go, inside config-agent)

The `config-agent` binary is designed for this. Add a new `collect*` function in
`cmd/config-agent/collector.go`:

```go
// Existing built-in collectors:
func collectModbus(host string, port int, slaveID byte, registers []RegisterConfig) (map[string]any, error)
func collectFiles(patterns []string) ([]CollectedFile, error)

// New collector follows the same signature:
func collectOPCUA(endpoint string, nodeIDs []string) (map[string]any, error)
func collectS7(host string, rack, slot int, dataBlocks []S7Block) (map[string]any, error)
func collectMTConnect(agentURL string, dataItems []string) (map[string]any, error)
```

All collectors return `(map[string]any, error)`. The rest of the agent — change detection,
checksum, push — is reused unchanged.

### External adapter (standalone process)

An adapter does not have to live inside `config-agent`. It can be:

- A Python script running on a Windows machine next to a FANUC controller
- A Node.js process reading from a machine's REST API
- A shell script that SSHs into a machine and SFTPs config files
- A manufacturer-provided binary that emits JSON to stdout

As long as it posts to the right endpoint, it integrates fully.

### Manual push (no adapter at all)

For machines with no network access or no protocol support, a human can push snapshots
manually:

```bash
curl -X POST https://config-store/api/v1/snapshots \
  -H "Authorization: Bearer <api-key>" \
  -H "Content-Type: application/json" \
  -d '{
    "asset_id":   "legacy-lathe-01",
    "agent_id":   "manual",
    "trigger":    "manual",
    "parameters": { "spindle_speed": 1200, "feed_rate": 0.15 },
    "files": []
  }'
```

The platform stores it, versions it, and makes it diffable — same as any automated snapshot.

---

## Deployment topology

The adapter runs where it has access to the machine. The platform runs wherever makes sense.

```
FACTORY NETWORK (isolated VLAN)          PLATFORM NETWORK
─────────────────────────────────        ────────────────────────
 plasma-01 :502 (Modbus TCP)
      │
 config-agent  ──────────────────────→  config-store  :8083
  (runs on                               (HTTP POST /api/v1/snapshots)
   intranet server)
      │
 telemetry-ingestor ─────────────────→  Redis Streams  :6379
                                         oxkern:telemetry
```

A single `config-agent` instance can serve multiple machines on the same network.
Each machine gets its own goroutine inside the agent process.

For factories with multiple isolated network segments, run one agent per segment.

---

## What the platform provides

Once an adapter delivers data, the platform handles everything else:

- **Versioned history** — every snapshot is stored with a timestamp and trigger
- **Diff API** — compare any two snapshots: what changed, what was added, what was removed
- **Event bus** — `config.snapshot.received` events on `oxkern:configs` for downstream consumers
- **File download** — retrieve the exact file content at any point in time
- **Asset catalogue** — link snapshots to registered machines with type, area, and use metadata
- **Audit trail** — every change is recorded with agent ID and trigger

The adapter author does not implement any of this.

---

## Roadmap for built-in adapters

These are candidates for inclusion in `config-agent` as built-in collectors.
Priority is based on machine prevalence in plasma cutting and CNC environments.

| Priority | Protocol | Target machines |
|---|---|---|
| 1 | Modbus TCP | ✅ Done — plasma cutters, VFDs, generic PLCs |
| 2 | MTConnect | FANUC, Mazak, Okuma, Haas CNCs |
| 3 | OPC-UA | Modern PLCs, Siemens TIA Portal machines |
| 4 | Siemens S7 | S7-1200 / S7-1500 without OPC-UA |
| 5 | EtherNet/IP | Allen-Bradley / Rockwell |
| 6 | FANUC FOCAS2 | FANUC CNC controllers (requires CGo) |

Protocols beyond this list are left to community adapters or manual push.
