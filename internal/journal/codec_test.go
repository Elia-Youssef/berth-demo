package journal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func TestFrameRoundTripAllCommands(t *testing.T) {
	key := core.IdempotencyKey{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	commands := []core.Command{
		core.Allocate{
			Key: key, Session: 7, SessionName: "session-seven", Fleet: 3, Seats: 2,
			Players: []core.PlayerID{8, 13}, PlayerNames: []string{"eight", "thirteen"}, Deadline: -19,
		},
		core.Confirm{Session: 7},
		core.Release{Session: 7},
		core.Disconnect{Session: 7, Player: 8, Deadline: 101},
		core.Reconnect{Session: 7, Player: 8},
		core.Heartbeat{Pod: 5, Epoch: 9, Deadline: 107},
		core.Cordon{Pod: 5},
		core.Uncordon{Pod: 5},
		core.Drain{Pod: 5, Deadline: 109},
		core.PodAdd{Pod: 5, PodName: "pod-five", Fleet: 3, FleetName: "fleet-three", Capacity: 144, Node: 21},
		core.PodCrash{Pod: 5},
		core.Tick{Now: -23},
	}

	for i, command := range commands {
		frame := Frame{
			Seq:     uint64(i),
			Command: command,
			Outcome: core.Outcome{Pod: 5, Session: 7, Seats: 2, Epoch: 9, Version: uint64(i) + 1},
		}
		encoded, err := EncodeFrame(frame)
		if err != nil {
			t.Fatalf("encode %s: %v", command.Kind(), err)
		}
		decoded, err := DecodeFrame(encoded)
		if err != nil {
			t.Fatalf("decode %s: %v", command.Kind(), err)
		}
		if !reflect.DeepEqual(decoded, frame) {
			t.Fatalf("round trip %s mismatch:\n got: %#v\nwant: %#v", command.Kind(), decoded, frame)
		}
	}
}

func TestFrameRoundTripFixedWidthBoundaries(t *testing.T) {
	frame := Frame{
		Seq: math.MaxUint64,
		Command: core.Heartbeat{
			Pod:      core.PodID(math.MaxUint32),
			Epoch:    core.LeaseEpoch(math.MaxUint32),
			Deadline: core.Instant(math.MinInt64),
		},
		Outcome: core.Outcome{
			Pod:     core.PodID(math.MaxUint32),
			Session: core.SessionID(math.MaxUint32),
			Seats:   math.MaxUint16,
			Epoch:   core.LeaseEpoch(math.MaxUint32),
			Version: math.MaxUint64,
		},
	}
	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, frame) {
		t.Fatalf("fixed-width boundary mismatch:\n got: %#v\nwant: %#v", decoded, frame)
	}
}

func TestEncodeFrameCRCCoversLengthAndBody(t *testing.T) {
	encoded, err := EncodeFrame(Frame{
		Seq:     37,
		Command: core.Tick{Now: 42},
		Outcome: core.Outcome{Version: 9},
	})
	if err != nil {
		t.Fatal(err)
	}

	crcOffset := len(encoded) - frameCRCBytes
	got := binary.BigEndian.Uint32(encoded[crcOffset:])
	want := crc32.Checksum(encoded[:crcOffset], crc32.MakeTable(crc32.Castagnoli))
	if got != want {
		t.Fatalf("CRC32C = %08x, want %08x", got, want)
	}

	for _, offset := range []int{3, framePrefixBytes, framePrefixBytes + 8, crcOffset - 1, crcOffset} {
		mutated := append([]byte(nil), encoded...)
		mutated[offset] ^= 0x01
		if _, err := DecodeFrame(mutated); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("mutation at byte %d returned %v, want ErrCorrupt", offset, err)
		}
	}
}

func TestDecodeFrameRejectsInvalidKindAndTrailingPayload(t *testing.T) {
	encoded, err := EncodeFrame(Frame{Seq: 1, Command: core.Tick{Now: 2}, Outcome: core.Outcome{Version: 1}})
	if err != nil {
		t.Fatal(err)
	}

	invalidKind := append([]byte(nil), encoded...)
	invalidKind[framePrefixBytes+8] = 0xff
	rewriteCRC(invalidKind)
	if _, err := DecodeFrame(invalidKind); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("invalid kind returned %v, want ErrCorrupt", err)
	}

	bodyEnd := len(encoded) - frameCRCBytes
	withTrailing := make([]byte, 0, len(encoded)+1)
	withTrailing = append(withTrailing, encoded[:bodyEnd]...)
	withTrailing = append(withTrailing, 0xff)
	withTrailing = append(withTrailing, make([]byte, frameCRCBytes)...)
	binary.BigEndian.PutUint32(withTrailing[:4], binary.BigEndian.Uint32(withTrailing[:4])+1)
	rewriteCRC(withTrailing)
	if _, err := DecodeFrame(withTrailing); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing payload returned %v, want ErrCorrupt", err)
	}
}

func TestFrameSizeBoundary(t *testing.T) {
	// A PodAdd body contributes 53 bytes outside PodName when FleetName is empty.
	const fixedPodAddBytes = 53
	maxName := strings.Repeat("x", int(MaxFrameBytes)-fixedPodAddBytes)
	frame := Frame{Command: core.PodAdd{PodName: maxName}}
	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("encode maximum frame: %v", err)
	}
	if got := binary.BigEndian.Uint32(encoded[:4]); got != MaxFrameBytes {
		t.Fatalf("declared length = %d, want %d", got, MaxFrameBytes)
	}
	if _, err := DecodeFrame(encoded); err != nil {
		t.Fatalf("decode maximum frame: %v", err)
	}

	frame.Command = core.PodAdd{PodName: maxName + "x"}
	if _, err := EncodeFrame(frame); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized encoding returned %v, want ErrFrameTooLarge", err)
	}

	declaredOversized := make([]byte, 4)
	binary.BigEndian.PutUint32(declaredOversized, MaxFrameBytes+1)
	if _, err := DecodeFrame(declaredOversized); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized declaration returned %v, want ErrFrameTooLarge", err)
	}
}

func TestDecodeFrameBoundsCollectionAllocation(t *testing.T) {
	encoded, err := EncodeFrame(Frame{
		Command: core.Allocate{SessionName: "s"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// seq (8), kind (1), key (16), session (4), session-name length (4), name (1),
	// fleet (4), seats (2), then the player count.
	playerCountOffset := framePrefixBytes + 8 + 1 + 16 + 4 + 4 + 1 + 4 + 2
	binary.BigEndian.PutUint32(encoded[playerCountOffset:playerCountOffset+4], ^uint32(0))
	rewriteCRC(encoded)
	if _, err := DecodeFrame(encoded); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("unbounded collection returned %v, want ErrCorrupt", err)
	}
}

func TestDecodeFrameRejectsIncompleteAndExtraBytes(t *testing.T) {
	encoded, err := EncodeFrame(Frame{Command: core.Tick{}})
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{nil, encoded[:3], encoded[:len(encoded)-1], append(encoded, 0)} {
		if _, err := DecodeFrame(data); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("DecodeFrame(%d bytes) returned %v, want ErrCorrupt", len(data), err)
		}
	}
}

func TestEncodeFrameRejectsNilAndPointerCommands(t *testing.T) {
	if _, err := EncodeFrame(Frame{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("nil command returned %v, want ErrCorrupt", err)
	}
	command := &core.Tick{}
	if _, err := EncodeFrame(Frame{Command: command}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("pointer command returned %v, want ErrCorrupt", err)
	}
}

func TestFrameRejectsMalformedUTF8(t *testing.T) {
	frame := Frame{Command: core.PodAdd{PodName: string([]byte{0xff})}}
	if _, err := EncodeFrame(frame); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("invalid UTF-8 encoding returned %v, want ErrCorrupt", err)
	}

	encoded, err := EncodeFrame(Frame{Command: core.PodAdd{PodName: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	// seq (8), kind (1), pod (4), string length (4), then the first name byte.
	nameOffset := framePrefixBytes + 8 + 1 + 4 + 4
	encoded[nameOffset] = 0xff
	rewriteCRC(encoded)
	if _, err := DecodeFrame(encoded); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("invalid UTF-8 decoding returned %v, want ErrCorrupt", err)
	}
}

func FuzzDecodeFrame(f *testing.F) {
	seeds := []Frame{
		{Seq: 1, Command: core.Tick{Now: 7}, Outcome: core.Outcome{Version: 1}},
		{Seq: 2, Command: core.PodAdd{Pod: 1, PodName: "pod", Fleet: 2, FleetName: "fleet", Capacity: 30, Node: 3}, Outcome: core.Outcome{Version: 2}},
		{Seq: 3, Command: core.Allocate{Key: core.IdempotencyKey{1}, Session: 2, SessionName: "room", Fleet: 1, Seats: 2, Players: []core.PlayerID{4, 5}, PlayerNames: []string{"a", "b"}, Deadline: 99}, Outcome: core.Outcome{Pod: 1, Session: 2, Seats: 2, Epoch: 1, Version: 3}},
	}
	for _, seed := range seeds {
		encoded, err := EncodeFrame(seed)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(encoded)
	}
	f.Add([]byte(nil))
	f.Add([]byte("BRTH"))

	f.Fuzz(func(t *testing.T, data []byte) {
		frame, err := DecodeFrame(data)
		if err != nil {
			return
		}
		encoded, err := EncodeFrame(frame)
		if err != nil {
			t.Fatalf("re-encode decoded frame: %v", err)
		}
		roundTripped, err := DecodeFrame(encoded)
		if err != nil {
			t.Fatalf("decode re-encoded frame: %v", err)
		}
		if !reflect.DeepEqual(roundTripped, frame) {
			t.Fatalf("valid frame changed on round trip: got %#v, want %#v", roundTripped, frame)
		}
	})
}

func rewriteCRC(encoded []byte) {
	crcOffset := len(encoded) - frameCRCBytes
	checksum := crc32.Checksum(encoded[:crcOffset], castagnoli)
	binary.BigEndian.PutUint32(encoded[crcOffset:], checksum)
}
