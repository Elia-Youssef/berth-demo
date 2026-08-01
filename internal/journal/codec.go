package journal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"unicode/utf8"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

// Command fields follow their declaration order. Text is UTF-8 behind a
// uint32 byte length, and slices carry a uint32 element count. The outcome is
// the fixed tuple Pod, Session, Seats, Epoch, Version.

// EncodeFrame returns one complete length-prefixed and checksummed frame.
func EncodeFrame(frame Frame) ([]byte, error) {
	body := encoder{data: make([]byte, 0, 128)}
	body.u64(frame.Seq)
	kindPos := len(body.data)
	body.u8(0)
	kind, err := encodeCommand(&body, frame.Command)
	if err != nil {
		return nil, err
	}
	body.data[kindPos] = byte(kind)
	encodeOutcome(&body, frame.Outcome)
	if body.err != nil {
		return nil, body.err
	}
	if len(body.data) > int(MaxFrameBytes) {
		return nil, fmt.Errorf("%w: encoded %d bytes", ErrFrameTooLarge, len(body.data))
	}

	encoded := make([]byte, framePrefixBytes+len(body.data), framePrefixBytes+len(body.data)+frameCRCBytes)
	binary.BigEndian.PutUint32(encoded[:framePrefixBytes], uint32(len(body.data)))
	copy(encoded[framePrefixBytes:], body.data)
	checksum := crc32.Checksum(encoded, castagnoli)
	encoded = binary.BigEndian.AppendUint32(encoded, checksum)
	return encoded, nil
}

// DecodeFrame verifies and decodes exactly one complete frame.
func DecodeFrame(data []byte) (Frame, error) {
	var frame Frame
	if len(data) < framePrefixBytes {
		return frame, fmt.Errorf("%w: missing frame length", ErrCorrupt)
	}

	length := binary.BigEndian.Uint32(data[:framePrefixBytes])
	if length > MaxFrameBytes {
		return frame, fmt.Errorf("%w: declared %d bytes", ErrFrameTooLarge, length)
	}
	expected := framePrefixBytes + int(length) + frameCRCBytes
	if len(data) != expected {
		return frame, fmt.Errorf("%w: declared frame size %d, got %d", ErrCorrupt, expected, len(data))
	}

	crcOffset := framePrefixBytes + int(length)
	wantCRC := binary.BigEndian.Uint32(data[crcOffset:])
	gotCRC := crc32.Checksum(data[:crcOffset], castagnoli)
	if gotCRC != wantCRC {
		return frame, fmt.Errorf("%w: CRC32C mismatch", ErrCorrupt)
	}

	decoder := decoder{data: data[framePrefixBytes:crcOffset]}
	frame.Seq = decoder.u64()
	kind := core.Kind(decoder.u8())
	frame.Command = decodeCommand(&decoder, kind)
	frame.Outcome = decodeOutcome(&decoder)
	if decoder.err != nil {
		return Frame{}, decoder.err
	}
	if decoder.remaining() != 0 {
		return Frame{}, fmt.Errorf("%w: %d trailing payload bytes", ErrCorrupt, decoder.remaining())
	}
	return frame, nil
}

func encodeCommand(e *encoder, command core.Command) (core.Kind, error) {
	switch command := command.(type) {
	case core.Allocate:
		e.raw(command.Key[:])
		e.u32(uint32(command.Session))
		e.text(command.SessionName)
		e.u32(uint32(command.Fleet))
		e.u16(command.Seats)
		e.playerIDs(command.Players)
		e.strings(command.PlayerNames)
		e.i64(int64(command.Deadline))
		return core.KindAllocate, e.err
	case core.Confirm:
		e.u32(uint32(command.Session))
		return core.KindConfirm, e.err
	case core.Release:
		e.u32(uint32(command.Session))
		return core.KindRelease, e.err
	case core.Disconnect:
		e.u32(uint32(command.Session))
		e.u32(uint32(command.Player))
		e.i64(int64(command.Deadline))
		return core.KindDisconnect, e.err
	case core.Reconnect:
		e.u32(uint32(command.Session))
		e.u32(uint32(command.Player))
		return core.KindReconnect, e.err
	case core.Heartbeat:
		e.u32(uint32(command.Pod))
		e.u32(uint32(command.Epoch))
		e.i64(int64(command.Deadline))
		return core.KindHeartbeat, e.err
	case core.Cordon:
		e.u32(uint32(command.Pod))
		return core.KindCordon, e.err
	case core.Uncordon:
		e.u32(uint32(command.Pod))
		return core.KindUncordon, e.err
	case core.Drain:
		e.u32(uint32(command.Pod))
		e.i64(int64(command.Deadline))
		return core.KindDrain, e.err
	case core.PodAdd:
		e.u32(uint32(command.Pod))
		e.text(command.PodName)
		e.u32(uint32(command.Fleet))
		e.text(command.FleetName)
		e.u16(command.Capacity)
		e.u32(command.Node)
		return core.KindPodAdd, e.err
	case core.PodCrash:
		e.u32(uint32(command.Pod))
		return core.KindPodCrash, e.err
	case core.Tick:
		e.i64(int64(command.Now))
		return core.KindTick, e.err
	case nil:
		return 0, fmt.Errorf("%w: nil command", ErrCorrupt)
	default:
		return 0, fmt.Errorf("%w: command must be a concrete value", ErrCorrupt)
	}
}

func decodeCommand(d *decoder, kind core.Kind) core.Command {
	switch kind {
	case core.KindAllocate:
		var key core.IdempotencyKey
		copy(key[:], d.take(len(key)))
		return core.Allocate{
			Key:         key,
			Session:     core.SessionID(d.u32()),
			SessionName: d.text(),
			Fleet:       core.FleetID(d.u32()),
			Seats:       d.u16(),
			Players:     d.playerIDs(),
			PlayerNames: d.strings(),
			Deadline:    core.Instant(d.i64()),
		}
	case core.KindConfirm:
		return core.Confirm{Session: core.SessionID(d.u32())}
	case core.KindRelease:
		return core.Release{Session: core.SessionID(d.u32())}
	case core.KindDisconnect:
		return core.Disconnect{
			Session:  core.SessionID(d.u32()),
			Player:   core.PlayerID(d.u32()),
			Deadline: core.Instant(d.i64()),
		}
	case core.KindReconnect:
		return core.Reconnect{
			Session: core.SessionID(d.u32()),
			Player:  core.PlayerID(d.u32()),
		}
	case core.KindHeartbeat:
		return core.Heartbeat{
			Pod:      core.PodID(d.u32()),
			Epoch:    core.LeaseEpoch(d.u32()),
			Deadline: core.Instant(d.i64()),
		}
	case core.KindCordon:
		return core.Cordon{Pod: core.PodID(d.u32())}
	case core.KindUncordon:
		return core.Uncordon{Pod: core.PodID(d.u32())}
	case core.KindDrain:
		return core.Drain{Pod: core.PodID(d.u32()), Deadline: core.Instant(d.i64())}
	case core.KindPodAdd:
		return core.PodAdd{
			Pod:       core.PodID(d.u32()),
			PodName:   d.text(),
			Fleet:     core.FleetID(d.u32()),
			FleetName: d.text(),
			Capacity:  d.u16(),
			Node:      d.u32(),
		}
	case core.KindPodCrash:
		return core.PodCrash{Pod: core.PodID(d.u32())}
	case core.KindTick:
		return core.Tick{Now: core.Instant(d.i64())}
	default:
		d.fail("unknown command kind %d", kind)
		return nil
	}
}

func encodeOutcome(e *encoder, outcome core.Outcome) {
	e.u32(uint32(outcome.Pod))
	e.u32(uint32(outcome.Session))
	e.u16(outcome.Seats)
	e.u32(uint32(outcome.Epoch))
	e.u64(outcome.Version)
}

func decodeOutcome(d *decoder) core.Outcome {
	return core.Outcome{
		Pod:     core.PodID(d.u32()),
		Session: core.SessionID(d.u32()),
		Seats:   d.u16(),
		Epoch:   core.LeaseEpoch(d.u32()),
		Version: d.u64(),
	}
}

type encoder struct {
	data []byte
	err  error
}

func (e *encoder) reserve(size int) bool {
	if e.err != nil {
		return false
	}
	if size < 0 || size > int(MaxFrameBytes)-len(e.data) {
		e.err = fmt.Errorf("%w: encoded body exceeds %d bytes", ErrFrameTooLarge, MaxFrameBytes)
		return false
	}
	return true
}

func (e *encoder) raw(value []byte) {
	if e.reserve(len(value)) {
		e.data = append(e.data, value...)
	}
}

func (e *encoder) u8(value uint8) {
	if e.reserve(1) {
		e.data = append(e.data, value)
	}
}

func (e *encoder) u16(value uint16) {
	if e.reserve(2) {
		e.data = binary.BigEndian.AppendUint16(e.data, value)
	}
}

func (e *encoder) u32(value uint32) {
	if e.reserve(4) {
		e.data = binary.BigEndian.AppendUint32(e.data, value)
	}
}

func (e *encoder) u64(value uint64) {
	if e.reserve(8) {
		e.data = binary.BigEndian.AppendUint64(e.data, value)
	}
}

func (e *encoder) i64(value int64) {
	e.u64(uint64(value))
}

func (e *encoder) text(value string) {
	if !utf8.ValidString(value) {
		e.err = fmt.Errorf("%w: string is not valid UTF-8", ErrCorrupt)
		return
	}
	if uint64(len(value)) > math.MaxUint32 {
		e.err = fmt.Errorf("%w: string length exceeds uint32", ErrFrameTooLarge)
		return
	}
	e.u32(uint32(len(value)))
	e.raw([]byte(value))
}

func (e *encoder) playerIDs(values []core.PlayerID) {
	if uint64(len(values)) > math.MaxUint32 {
		e.err = fmt.Errorf("%w: player count exceeds uint32", ErrFrameTooLarge)
		return
	}
	e.u32(uint32(len(values)))
	for _, value := range values {
		e.u32(uint32(value))
	}
}

func (e *encoder) strings(values []string) {
	if uint64(len(values)) > math.MaxUint32 {
		e.err = fmt.Errorf("%w: string count exceeds uint32", ErrFrameTooLarge)
		return
	}
	e.u32(uint32(len(values)))
	for _, value := range values {
		e.text(value)
	}
}

type decoder struct {
	data []byte
	pos  int
	err  error
}

func (d *decoder) remaining() int {
	return len(d.data) - d.pos
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
	}
}

func (d *decoder) take(size int) []byte {
	if d.err != nil {
		return nil
	}
	if size < 0 || size > d.remaining() {
		d.fail("truncated payload")
		return nil
	}
	value := d.data[d.pos : d.pos+size]
	d.pos += size
	return value
}

func (d *decoder) u8() uint8 {
	data := d.take(1)
	if len(data) != 1 {
		return 0
	}
	return data[0]
}

func (d *decoder) u16() uint16 {
	data := d.take(2)
	if len(data) != 2 {
		return 0
	}
	return binary.BigEndian.Uint16(data)
}

func (d *decoder) u32() uint32 {
	data := d.take(4)
	if len(data) != 4 {
		return 0
	}
	return binary.BigEndian.Uint32(data)
}

func (d *decoder) u64() uint64 {
	data := d.take(8)
	if len(data) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(data)
}

func (d *decoder) i64() int64 {
	return int64(d.u64())
}

func (d *decoder) text() string {
	size := d.u32()
	if d.err != nil {
		return ""
	}
	if uint64(size) > uint64(d.remaining()) {
		d.fail("string length %d exceeds remaining payload", size)
		return ""
	}
	data := d.take(int(size))
	if !utf8.Valid(data) {
		d.fail("string is not valid UTF-8")
		return ""
	}
	return string(data)
}

func (d *decoder) playerIDs() []core.PlayerID {
	count := d.u32()
	if d.err != nil {
		return nil
	}
	if uint64(count)*4 > uint64(d.remaining()) {
		d.fail("player count %d exceeds remaining payload", count)
		return nil
	}
	values := make([]core.PlayerID, int(count))
	for i := range values {
		values[i] = core.PlayerID(d.u32())
	}
	return values
}

func (d *decoder) strings() []string {
	count := d.u32()
	if d.err != nil {
		return nil
	}
	if uint64(count)*4 > uint64(d.remaining()) {
		d.fail("string count %d exceeds remaining payload", count)
		return nil
	}
	values := make([]string, int(count))
	for i := range values {
		values[i] = d.text()
	}
	return values
}
