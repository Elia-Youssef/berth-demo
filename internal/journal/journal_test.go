package journal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func TestAppenderAndReadAll(t *testing.T) {
	var stream bytes.Buffer
	appender, err := NewAppender(&stream, -123)
	if err != nil {
		t.Fatal(err)
	}
	frames := []Frame{
		{Seq: 0, Command: core.Tick{Now: 1}, Outcome: core.Outcome{Version: 1}},
		{Seq: 9, Command: core.Cordon{Pod: 2}, Outcome: core.Outcome{Pod: 2, Version: 2}},
	}
	for _, frame := range frames {
		if err := appender.Append(frame); err != nil {
			t.Fatal(err)
		}
	}

	result, err := ReadAll(bytes.NewReader(stream.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if result.Header != (Header{Version: FormatVersion, Origin: -123}) {
		t.Fatalf("header = %#v", result.Header)
	}
	if result.Truncated {
		t.Fatal("complete stream reported truncated")
	}
	if !reflect.DeepEqual(result.Frames, frames) {
		t.Fatalf("frames = %#v, want %#v", result.Frames, frames)
	}

	data := stream.Bytes()
	if string(data[:4]) != "BRTH" {
		t.Fatalf("magic = %q", data[:4])
	}
	if got := binary.BigEndian.Uint16(data[4:6]); got != FormatVersion {
		t.Fatalf("format version = %d", got)
	}
}

func TestAppenderRequiresIncreasingSequence(t *testing.T) {
	var stream bytes.Buffer
	appender, err := NewAppender(&stream, 0)
	if err != nil {
		t.Fatal(err)
	}
	frame := Frame{Seq: 10, Command: core.Tick{}}
	if err := appender.Append(frame); err != nil {
		t.Fatal(err)
	}
	committedBytes := stream.Len()
	for _, sequence := range []uint64{10, 9} {
		frame.Seq = sequence
		if err := appender.Append(frame); !errors.Is(err, ErrSequence) {
			t.Fatalf("sequence %d returned %v, want ErrSequence", sequence, err)
		}
		if stream.Len() != committedBytes {
			t.Fatalf("rejected sequence %d wrote bytes", sequence)
		}
	}
	frame.Seq = 11
	if err := appender.Append(frame); err != nil {
		t.Fatalf("append after sequence rejection: %v", err)
	}
}

func TestReadAllRejectsNonIncreasingSequence(t *testing.T) {
	stream := encodedStream(t, 0,
		Frame{Seq: 8, Command: core.Tick{}},
		Frame{Seq: 8, Command: core.Tick{}},
	)
	if _, err := ReadAll(bytes.NewReader(stream)); !errors.Is(err, ErrSequence) {
		t.Fatalf("ReadAll returned %v, want ErrSequence", err)
	}
}

func TestReadAllTruncatedFinalFrame(t *testing.T) {
	first := Frame{Seq: 1, Command: core.Tick{Now: 1}, Outcome: core.Outcome{Version: 1}}
	second := Frame{Seq: 2, Command: core.Tick{Now: 2}, Outcome: core.Outcome{Version: 2}}
	stream := encodedStream(t, 17, first, second)
	firstBytes, err := EncodeFrame(first)
	if err != nil {
		t.Fatal(err)
	}
	secondStart := headerBytes + len(firstBytes)

	for _, cut := range []int{secondStart + 1, secondStart + framePrefixBytes, len(stream) - 1} {
		result, err := ReadAll(bytes.NewReader(stream[:cut]))
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if !result.Truncated {
			t.Fatalf("cut %d not reported truncated", cut)
		}
		if !reflect.DeepEqual(result.Frames, []Frame{first}) {
			t.Fatalf("cut %d retained frames %#v", cut, result.Frames)
		}
	}

	result, err := ReadAll(bytes.NewReader(stream[:secondStart]))
	if err != nil {
		t.Fatal(err)
	}
	if result.Truncated {
		t.Fatal("clean frame boundary reported truncated")
	}
}

func TestReadAllFailsClosedOnCompleteCorruption(t *testing.T) {
	stream := encodedStream(t, 0, Frame{Seq: 1, Command: core.Tick{}})
	stream[len(stream)-1] ^= 1
	result, err := ReadAll(bytes.NewReader(stream))
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadAll returned %v, want ErrCorrupt", err)
	}
	if result.Truncated {
		t.Fatal("complete corrupt frame reported truncated")
	}
}

func TestReadAllHeaderErrors(t *testing.T) {
	if _, err := ReadAll(bytes.NewReader([]byte("BRT"))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short header returned %v, want ErrCorrupt", err)
	}

	var stream bytes.Buffer
	if _, err := NewAppender(&stream, 0); err != nil {
		t.Fatal(err)
	}
	badMagic := append([]byte(nil), stream.Bytes()...)
	badMagic[0] = 'X'
	if _, err := ReadAll(bytes.NewReader(badMagic)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic returned %v, want ErrBadMagic", err)
	}

	unsupported := append([]byte(nil), stream.Bytes()...)
	binary.BigEndian.PutUint16(unsupported[4:6], FormatVersion+1)
	if _, err := ReadAll(bytes.NewReader(unsupported)); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("unsupported version returned %v, want ErrUnsupportedVersion", err)
	}
}

func TestReadAllRejectsOversizedTailBeforeReadingBody(t *testing.T) {
	var stream bytes.Buffer
	if _, err := NewAppender(&stream, 0); err != nil {
		t.Fatal(err)
	}
	if err := binary.Write(&stream, binary.BigEndian, MaxFrameBytes+1); err != nil {
		t.Fatal(err)
	}
	result, err := ReadAll(bytes.NewReader(stream.Bytes()))
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("ReadAll returned %v, want ErrFrameTooLarge", err)
	}
	if result.Truncated {
		t.Fatal("oversized declaration reported truncated")
	}
}

func TestRecoverReappliesAndVerifiesOutcomes(t *testing.T) {
	commands := []core.Command{
		core.PodAdd{Pod: 0, PodName: "pod-0", Fleet: 0, FleetName: "fleet-0", Capacity: 4, Node: 0},
		core.Allocate{
			Key: core.IdempotencyKey{1}, Session: 0, SessionName: "session-0", Fleet: 0, Seats: 2,
			Players: []core.PlayerID{0, 1}, PlayerNames: []string{"player-0", "player-1"}, Deadline: 10,
		},
		core.Allocate{
			Key: core.IdempotencyKey{1}, Session: 0, SessionName: "session-0", Fleet: 0, Seats: 2,
			Players: []core.PlayerID{0, 1}, PlayerNames: []string{"player-0", "player-1"}, Deadline: 10,
		},
		core.Confirm{Session: 0},
		core.Tick{Now: 5},
	}

	state := &core.State{}
	frames := make([]Frame, 0, len(commands))
	for i, command := range commands {
		next, outcome, _, err := state.Apply(command)
		if err != nil {
			t.Fatalf("apply %s: %v", command.Kind(), err)
		}
		frames = append(frames, Frame{Seq: uint64(i + 1), Command: command, Outcome: outcome})
		state = next
	}

	recovered, result, err := Recover(bytes.NewReader(encodedStream(t, -99, frames...)))
	if err != nil {
		t.Fatal(err)
	}
	if result.Header.Origin != -99 || result.Truncated {
		t.Fatalf("read result = %#v", result)
	}
	if recovered.Version() != state.Version() || recovered.Now() != state.Now() || recovered.Fingerprint() != state.Fingerprint() {
		t.Fatalf("recovered state does not match source: got version=%d now=%d fingerprint=%x; want version=%d now=%d fingerprint=%x",
			recovered.Version(), recovered.Now(), recovered.Fingerprint(), state.Version(), state.Now(), state.Fingerprint())
	}
}

func TestRecoverReportsFirstOutcomeDivergence(t *testing.T) {
	state := &core.State{}
	command := core.PodAdd{Pod: 0, PodName: "pod-0", Fleet: 0, FleetName: "fleet-0", Capacity: 2}
	_, outcome, _, err := state.Apply(command)
	if err != nil {
		t.Fatal(err)
	}
	outcome.Version++
	_, _, err = Recover(bytes.NewReader(encodedStream(t, 0, Frame{Seq: 41, Command: command, Outcome: outcome})))
	var divergence *DivergenceError
	if !errors.As(err, &divergence) {
		t.Fatalf("Recover returned %v, want DivergenceError", err)
	}
	if divergence.Seq != 41 || divergence.Cause != nil {
		t.Fatalf("divergence = %#v", divergence)
	}
}

func TestRecoverWrapsReplayRejection(t *testing.T) {
	frame := Frame{Seq: 12, Command: core.Confirm{Session: 99}, Outcome: core.Outcome{Version: 1}}
	_, _, err := Recover(bytes.NewReader(encodedStream(t, 0, frame)))
	var divergence *DivergenceError
	if !errors.As(err, &divergence) {
		t.Fatalf("Recover returned %v, want DivergenceError", err)
	}
	var rejection *core.RejectionError
	if !errors.As(err, &rejection) {
		t.Fatalf("Recover error does not unwrap rejection: %v", err)
	}
	if divergence.Seq != 12 || rejection.Reason != core.UnknownSession {
		t.Fatalf("divergence = %#v, rejection = %#v", divergence, rejection)
	}
}

func TestAppenderWriterFailureIsSticky(t *testing.T) {
	writer := &failWriter{remaining: headerBytes + 2}
	appender, err := NewAppender(writer, 0)
	if err != nil {
		t.Fatal(err)
	}
	frame := Frame{Seq: 1, Command: core.Tick{}}
	firstErr := appender.Append(frame)
	if firstErr == nil {
		t.Fatal("Append succeeded through failing writer")
	}
	writes := writer.writes
	if secondErr := appender.Append(frame); !errors.Is(secondErr, firstErr) && secondErr.Error() != firstErr.Error() {
		t.Fatalf("sticky error = %v, want %v", secondErr, firstErr)
	}
	if writer.writes != writes {
		t.Fatal("poisoned appender wrote again")
	}
}

func TestNewAppenderRejectsNilWriter(t *testing.T) {
	if _, err := NewAppender(nil, 0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("NewAppender returned %v, want ErrCorrupt", err)
	}
	if _, err := ReadAll(nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadAll returned %v, want ErrCorrupt", err)
	}
}

func encodedStream(t *testing.T, origin core.Instant, frames ...Frame) []byte {
	t.Helper()
	var stream bytes.Buffer
	_, err := NewAppender(&stream, origin)
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range frames {
		encoded, err := EncodeFrame(frame)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Write(encoded); err != nil {
			t.Fatal(err)
		}
	}
	return stream.Bytes()
}

type failWriter struct {
	remaining int
	writes    int
}

func (w *failWriter) Write(data []byte) (int, error) {
	w.writes++
	if w.remaining <= 0 {
		return 0, io.ErrClosedPipe
	}
	if len(data) <= w.remaining {
		w.remaining -= len(data)
		return len(data), nil
	}
	written := w.remaining
	w.remaining = 0
	return written, io.ErrClosedPipe
}
