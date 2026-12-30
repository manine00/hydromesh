package protocol

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

// MsgType identifies binary wire frames exchanged between coordinator and TCP worker nodes,
// as well as direct peer-to-peer halo frames between neighboring worker nodes.
type MsgType uint8

const (
	MsgInit         MsgType = 1
	MsgInitAck      MsgType = 2
	MsgStep         MsgType = 3
	MsgStepDone     MsgType = 4
	MsgHalo         MsgType = 5
	MsgSnapshotReq  MsgType = 6
	MsgSnapshotResp MsgType = 7
	MsgRenderReq    MsgType = 8
	MsgRenderResp   MsgType = 9
	MsgSplash       MsgType = 10
	MsgObstacle     MsgType = 11
	MsgSyncStatic   MsgType = 12
	MsgAck          MsgType = 13
	MsgPing         MsgType = 14
	MsgPong         MsgType = 15
	MsgShutdown     MsgType = 16
	MsgError        MsgType = 17
)

const maxFrameBytes = 128 * 1024 * 1024 // 128 MiB safety guard

// WriteFrame writes a length-prefixed binary frame: [1B type][4B big-endian len][payload].
func WriteFrame(w io.Writer, typ MsgType, payload []byte) error {
	var hdr [5]byte
	hdr[0] = byte(typ)
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// ReadFrame reads a length-prefixed binary frame.
func ReadFrame(r io.Reader) (MsgType, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	typ := MsgType(hdr[0])
	n := binary.BigEndian.Uint32(hdr[1:5])
	if n > maxFrameBytes {
		return 0, nil, fmt.Errorf("frame payload too large: %d bytes", n)
	}
	buf := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, buf); err != nil {
			return 0, nil, err
		}
	}
	return typ, buf, nil
}

// WriteJSON marshals v as JSON and writes it as a frame.
func WriteJSON(w io.Writer, typ MsgType, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return WriteFrame(w, typ, data)
}

// HaloPacket represents a compact binary halo edge message sent peer-to-peer between neighboring nodes.
// Wire layout:
//   [8B step][1B stage][1B fromDir][4B floatCount][4B byteCount][float64s LE][raw bytes]
type HaloPacket struct {
	Step    uint64
	Stage   uint8 // 0 = UV, 1 = H, 2 = Static(B+Solid)
	FromDir uint8 // Receiver's direction from which this halo arrives (e.g., DirWest)
	Floats  []float64
	Bytes   []byte
}

func EncodeHalo(p HaloPacket) []byte {
	nFloats := len(p.Floats)
	nBytes := len(p.Bytes)
	buf := make([]byte, 18+nFloats*8+nBytes)
	binary.LittleEndian.PutUint64(buf[0:8], p.Step)
	buf[8] = p.Stage
	buf[9] = p.FromDir
	binary.LittleEndian.PutUint32(buf[10:14], uint32(nFloats))
	binary.LittleEndian.PutUint32(buf[14:18], uint32(nBytes))
	off := 18
	for _, f := range p.Floats {
		binary.LittleEndian.PutUint64(buf[off:off+8], math.Float64bits(f))
		off += 8
	}
	copy(buf[off:], p.Bytes)
	return buf
}

func DecodeHalo(buf []byte) (HaloPacket, error) {
	if len(buf) < 18 {
		return HaloPacket{}, fmt.Errorf("halo packet too short: %d", len(buf))
	}
	step := binary.LittleEndian.Uint64(buf[0:8])
	stage := buf[8]
	fromDir := buf[9]
	nFloats := int(binary.LittleEndian.Uint32(buf[10:14]))
	nBytes := int(binary.LittleEndian.Uint32(buf[14:18]))
	expected := 18 + nFloats*8 + nBytes
	if len(buf) != expected {
		return HaloPacket{}, fmt.Errorf("halo packet size mismatch: got %d, want %d", len(buf), expected)
	}
	floats := make([]float64, nFloats)
	off := 18
	for i := 0; i < nFloats; i++ {
		floats[i] = math.Float64frombits(binary.LittleEndian.Uint64(buf[off : off+8]))
		off += 8
	}
	var raw []byte
	if nBytes > 0 {
		raw = make([]byte, nBytes)
		copy(raw, buf[off:])
	}
	return HaloPacket{
		Step:    step,
		Stage:   stage,
		FromDir: fromDir,
		Floats:  floats,
		Bytes:   raw,
	}, nil
}

// EncodeFloat64Slice encodes a []float64 slice in compact little-endian binary form.
func EncodeFloat64Slice(dst []byte, src []float64) {
	for i, v := range src {
		binary.LittleEndian.PutUint64(dst[i*8:(i+1)*8], math.Float64bits(v))
	}
}

// DecodeFloat64Slice decodes little-endian float64 values into a slice of length n.
func DecodeFloat64Slice(src []byte, n int) []float64 {
	out := make([]float64, n)
	for i := 0; i < n; i++ {
		out[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[i*8 : (i+1)*8]))
	}
	return out
}
