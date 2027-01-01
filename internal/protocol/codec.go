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
	MsgInit          MsgType = 1
	MsgInitAck       MsgType = 2
	MsgStep          MsgType = 3
	MsgStepDone      MsgType = 4
	MsgHalo          MsgType = 5
	MsgSnapshotReq   MsgType = 6
	MsgSnapshotResp  MsgType = 7
	MsgRenderReq     MsgType = 8
	MsgRenderResp    MsgType = 9
	MsgSplash        MsgType = 10
	MsgObstacle      MsgType = 11
	MsgSyncStatic    MsgType = 12
	MsgAck           MsgType = 13
	MsgPing          MsgType = 14
	MsgPong          MsgType = 15
	MsgShutdown      MsgType = 16
	MsgError         MsgType = 17
	MsgStepBatch     MsgType = 18
	MsgStepBatchDone MsgType = 19
)

const (
	maxFrameBytes  = 128 * 1024 * 1024 // 128 MiB safety guard
	haloHeaderSize = 19
	haloFlagF32    = 1 << 0
)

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
//
//	[8B step][1B stage][1B fromDir][1B flags][4B floatCount][4B byteCount][float64s or float32s LE][raw bytes]
type HaloPacket struct {
	Step     uint64
	Stage    uint8 // 0 = UV, 1 = H, 2 = Static(B+Solid)
	FromDir  uint8 // Receiver's direction from which this halo arrives (e.g., DirWest)
	Float32  bool  // True when Floats32 carries 32-bit values instead of Floats (64-bit)
	Floats   []float64
	Floats32 []float32
	Bytes    []byte
}

// WireBytes returns the exact encoded wire payload size in bytes.
func (p HaloPacket) WireBytes() int {
	if p.Float32 {
		return haloHeaderSize + len(p.Floats32)*4 + len(p.Bytes)
	}
	return haloHeaderSize + len(p.Floats)*8 + len(p.Bytes)
}

func EncodeHalo(p HaloPacket) []byte {
	nBytes := len(p.Bytes)
	if p.Float32 {
		nFloats := len(p.Floats32)
		buf := make([]byte, haloHeaderSize+nFloats*4+nBytes)
		binary.LittleEndian.PutUint64(buf[0:8], p.Step)
		buf[8] = p.Stage
		buf[9] = p.FromDir
		buf[10] = haloFlagF32
		binary.LittleEndian.PutUint32(buf[11:15], uint32(nFloats))
		binary.LittleEndian.PutUint32(buf[15:19], uint32(nBytes))
		off := haloHeaderSize
		for _, f := range p.Floats32 {
			binary.LittleEndian.PutUint32(buf[off:off+4], math.Float32bits(f))
			off += 4
		}
		copy(buf[off:], p.Bytes)
		return buf
	}

	nFloats := len(p.Floats)
	buf := make([]byte, haloHeaderSize+nFloats*8+nBytes)
	binary.LittleEndian.PutUint64(buf[0:8], p.Step)
	buf[8] = p.Stage
	buf[9] = p.FromDir
	buf[10] = 0
	binary.LittleEndian.PutUint32(buf[11:15], uint32(nFloats))
	binary.LittleEndian.PutUint32(buf[15:19], uint32(nBytes))
	off := haloHeaderSize
	for _, f := range p.Floats {
		binary.LittleEndian.PutUint64(buf[off:off+8], math.Float64bits(f))
		off += 8
	}
	copy(buf[off:], p.Bytes)
	return buf
}

func DecodeHalo(buf []byte) (HaloPacket, error) {
	if len(buf) < haloHeaderSize {
		return HaloPacket{}, fmt.Errorf("halo packet too short: %d", len(buf))
	}
	step := binary.LittleEndian.Uint64(buf[0:8])
	stage := buf[8]
	fromDir := buf[9]
	flags := buf[10]
	isF32 := (flags & haloFlagF32) != 0
	nFloats := int(binary.LittleEndian.Uint32(buf[11:15]))
	nBytes := int(binary.LittleEndian.Uint32(buf[15:19]))

	elemSize := 8
	if isF32 {
		elemSize = 4
	}
	expected := haloHeaderSize + nFloats*elemSize + nBytes
	if len(buf) != expected {
		return HaloPacket{}, fmt.Errorf("halo packet size mismatch: got %d, want %d", len(buf), expected)
	}

	pkt := HaloPacket{
		Step:    step,
		Stage:   stage,
		FromDir: fromDir,
		Float32: isF32,
	}
	off := haloHeaderSize
	if isF32 {
		f32 := make([]float32, nFloats)
		for i := 0; i < nFloats; i++ {
			f32[i] = math.Float32frombits(binary.LittleEndian.Uint32(buf[off : off+4]))
			off += 4
		}
		pkt.Floats32 = f32
	} else {
		f64 := make([]float64, nFloats)
		for i := 0; i < nFloats; i++ {
			f64[i] = math.Float64frombits(binary.LittleEndian.Uint64(buf[off : off+8]))
			off += 8
		}
		pkt.Floats = f64
	}
	if nBytes > 0 {
		raw := make([]byte, nBytes)
		copy(raw, buf[off:])
		pkt.Bytes = raw
	}
	return pkt, nil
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
