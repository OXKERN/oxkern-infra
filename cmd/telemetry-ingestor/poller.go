package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"time"

	"github.com/goburrow/modbus"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/event"
)

type DeviceConfig struct {
	ID           string           `json:"id"`
	Host         string           `json:"host"`
	Port         int              `json:"port"`
	SlaveID      byte             `json:"slave_id"`
	PollInterval string           `json:"poll_interval"`
	Registers    []RegisterConfig `json:"registers"`
}

type RegisterConfig struct {
	Address  uint16  `json:"address"`
	Type     string  `json:"type"`      // "holding" | "input"
	DataType string  `json:"data_type"` // "uint16" | "int16" | "uint32" | "int32" | "float32"
	Name     string  `json:"name"`
	Unit     string  `json:"unit"`
	Scale    float64 `json:"scale"`
}

type devicesFile struct {
	Devices []DeviceConfig `json:"devices"`
}

// Reading is a single named measurement from a device register.
type Reading struct {
	Name  string  `json:"name"`
	Value float64 `json:"value"`
	Unit  string  `json:"unit"`
}

// TelemetryPayload is the event.Event payload for "telemetry.reading" events.
type TelemetryPayload struct {
	DeviceID string    `json:"device_id"`
	Readings []Reading `json:"readings"`
}

// Poller spawns one goroutine per device and publishes telemetry events.
type Poller struct {
	devices []DeviceConfig
	bus     bus.Bus
	log     *slog.Logger
}

func loadDevices(path string) ([]DeviceConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read devices file: %w", err)
	}
	var df devicesFile
	if err := json.Unmarshal(data, &df); err != nil {
		return nil, fmt.Errorf("parse devices file: %w", err)
	}
	for i := range df.Devices {
		for j := range df.Devices[i].Registers {
			if df.Devices[i].Registers[j].Scale == 0 {
				df.Devices[i].Registers[j].Scale = 1.0
			}
			if df.Devices[i].Registers[j].DataType == "" {
				df.Devices[i].Registers[j].DataType = "uint16"
			}
		}
	}
	return df.Devices, nil
}

func newPoller(devices []DeviceConfig, b bus.Bus, log *slog.Logger) *Poller {
	return &Poller{devices: devices, bus: b, log: log}
}

// Start spawns one goroutine per device. It returns immediately.
func (p *Poller) Start(ctx context.Context) {
	for _, d := range p.devices {
		go p.pollDevice(ctx, d)
	}
}

func (p *Poller) pollDevice(ctx context.Context, d DeviceConfig) {
	interval, err := time.ParseDuration(d.PollInterval)
	if err != nil {
		p.log.Error("invalid poll_interval", "device", d.ID, "err", err)
		return
	}

	handler := modbus.NewTCPClientHandler(fmt.Sprintf("%s:%d", d.Host, d.Port))
	handler.SlaveId = d.SlaveID
	handler.Timeout = 5 * time.Second
	defer handler.Close()

	client := modbus.NewClient(handler)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			p.poll(ctx, client, d)
		case <-ctx.Done():
			return
		}
	}
}

func (p *Poller) poll(ctx context.Context, client modbus.Client, d DeviceConfig) {
	var readings []Reading

	for _, reg := range d.Registers {
		count := registerCount(reg.DataType)

		var raw []byte
		var err error
		switch reg.Type {
		case "holding":
			raw, err = client.ReadHoldingRegisters(reg.Address, count)
		case "input":
			raw, err = client.ReadInputRegisters(reg.Address, count)
		default:
			p.log.Warn("unknown register type", "device", d.ID, "register", reg.Name, "type", reg.Type)
			continue
		}

		if err != nil {
			p.log.Warn("modbus read", "device", d.ID, "register", reg.Name, "err", err)
			continue
		}

		value := convertRaw(raw, reg.DataType) * reg.Scale
		readings = append(readings, Reading{Name: reg.Name, Value: value, Unit: reg.Unit})
	}

	if len(readings) == 0 {
		return
	}

	ev, err := event.New("telemetry-ingestor", "telemetry.reading", TelemetryPayload{
		DeviceID: d.ID,
		Readings: readings,
	})
	if err != nil {
		p.log.Error("event create", "device", d.ID, "err", err)
		return
	}

	if err := p.bus.Publish(ctx, "oxkern:telemetry", ev); err != nil {
		p.log.Error("bus publish", "device", d.ID, "err", err)
	}
}

// registerCount returns how many 16-bit Modbus registers the data type spans.
func registerCount(dataType string) uint16 {
	switch dataType {
	case "uint32", "int32", "float32":
		return 2
	default:
		return 1
	}
}

// convertRaw interprets raw Modbus bytes as the given data type.
// Modbus uses big-endian byte order within registers.
func convertRaw(data []byte, dataType string) float64 {
	switch dataType {
	case "int16":
		return float64(int16(binary.BigEndian.Uint16(data)))
	case "uint32":
		return float64(binary.BigEndian.Uint32(data))
	case "int32":
		return float64(int32(binary.BigEndian.Uint32(data)))
	case "float32":
		return float64(math.Float32frombits(binary.BigEndian.Uint32(data)))
	default: // uint16
		return float64(binary.BigEndian.Uint16(data))
	}
}
