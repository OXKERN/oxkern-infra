package main

import (
	"encoding/binary"
	"math"
	"os"
	"testing"
)

func TestConvertRaw_uint16(t *testing.T) {
	data := []byte{0x00, 0x2A} // big-endian 42
	if got := convertRaw(data, "uint16"); got != 42.0 {
		t.Fatalf("got %v, want 42.0", got)
	}
}

func TestConvertRaw_int16_negative(t *testing.T) {
	data := []byte{0xFF, 0xFF} // two's complement -1
	if got := convertRaw(data, "int16"); got != -1.0 {
		t.Fatalf("got %v, want -1.0", got)
	}
}

func TestConvertRaw_uint32(t *testing.T) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, 70000)
	if got := convertRaw(b, "uint32"); got != 70000.0 {
		t.Fatalf("got %v, want 70000.0", got)
	}
}

func TestConvertRaw_int32_negative(t *testing.T) {
	b := make([]byte, 4)
	var neg int32 = -1000
	binary.BigEndian.PutUint32(b, uint32(neg))
	if got := convertRaw(b, "int32"); got != -1000.0 {
		t.Fatalf("got %v, want -1000.0", got)
	}
}

func TestConvertRaw_float32(t *testing.T) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, math.Float32bits(142.5))
	want := float64(float32(142.5))
	if got := convertRaw(b, "float32"); got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestConvertRaw_unknownDefaultsToUint16(t *testing.T) {
	data := []byte{0x01, 0x00} // big-endian 256
	if got := convertRaw(data, "unknown"); got != 256.0 {
		t.Fatalf("got %v, want 256.0", got)
	}
}

func TestRegisterCount(t *testing.T) {
	cases := []struct {
		dataType string
		want     uint16
	}{
		{"uint16", 1},
		{"int16", 1},
		{"uint32", 2},
		{"int32", 2},
		{"float32", 2},
		{"", 1},
		{"unknown", 1},
	}
	for _, tc := range cases {
		if got := registerCount(tc.dataType); got != tc.want {
			t.Errorf("registerCount(%q) = %d, want %d", tc.dataType, got, tc.want)
		}
	}
}

func TestLoadDevices_parsesAndAppliesDefaults(t *testing.T) {
	const content = `{
  "devices": [
    {
      "id": "dev-01",
      "host": "192.168.1.1",
      "port": 502,
      "slave_id": 1,
      "poll_interval": "1s",
      "registers": [
        {"address": 100, "type": "holding", "name": "voltage", "unit": "V"}
      ]
    }
  ]
}`
	f, err := os.CreateTemp(t.TempDir(), "devices*.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	f.Close()

	devices, err := loadDevices(f.Name())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(devices) != 1 {
		t.Fatalf("got %d devices, want 1", len(devices))
	}
	d := devices[0]
	if d.ID != "dev-01" {
		t.Errorf("ID: got %q, want %q", d.ID, "dev-01")
	}
	if d.Registers[0].Scale != 1.0 {
		t.Errorf("Scale default: got %v, want 1.0", d.Registers[0].Scale)
	}
	if d.Registers[0].DataType != "uint16" {
		t.Errorf("DataType default: got %q, want %q", d.Registers[0].DataType, "uint16")
	}
}

func TestLoadDevices_missingFile(t *testing.T) {
	_, err := loadDevices("/nonexistent/path/devices.json")
	if err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}
