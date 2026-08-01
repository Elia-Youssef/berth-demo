package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

const (
	// FormatVersion is the version written in every journal header.
	FormatVersion uint16 = 1
	// MaxFrameBytes bounds the declared frame body before any allocation occurs.
	MaxFrameBytes uint32 = 1 << 20

	headerBytes      = 4 + 2 + 8
	framePrefixBytes = 4
	frameCRCBytes    = 4
)

var (
	// ErrBadMagic reports a stream that does not begin with the BRTH header.
	ErrBadMagic = errors.New("bad journal magic")
	// ErrUnsupportedVersion reports a header version this package cannot read.
	ErrUnsupportedVersion = errors.New("unsupported journal version")
	// ErrCorrupt reports a complete but invalid header, frame, or payload.
	ErrCorrupt = errors.New("corrupt journal")
	// ErrFrameTooLarge reports a frame body above MaxFrameBytes.
	ErrFrameTooLarge = errors.New("journal frame too large")
	// ErrSequence reports a non-increasing frame sequence.
	ErrSequence = errors.New("non-increasing journal sequence")

	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

const journalMagic = "BRTH"

// Header describes the versioned journal stream and its logical origin.
type Header struct {
	Version uint16
	Origin  core.Instant
}

// Frame is one accepted command and its durable outcome.
type Frame struct {
	Seq     uint64
	Command core.Command
	Outcome core.Outcome
}

// ReadResult contains every verified complete frame in a journal.
type ReadResult struct {
	Header    Header
	Frames    []Frame
	Truncated bool
}

// Appender writes one journal header followed by increasing frames.
type Appender struct {
	w       io.Writer
	lastSeq uint64
	hasSeq  bool
	failed  error
}

// NewAppender writes a journal header and returns an appender for its frames.
func NewAppender(w io.Writer, origin core.Instant) (*Appender, error) {
	if w == nil {
		return nil, fmt.Errorf("%w: nil writer", ErrCorrupt)
	}

	header := make([]byte, headerBytes)
	copy(header[:4], journalMagic)
	binary.BigEndian.PutUint16(header[4:6], FormatVersion)
	binary.BigEndian.PutUint64(header[6:14], uint64(origin))
	if err := writeFull(w, header); err != nil {
		return nil, fmt.Errorf("write journal header: %w", err)
	}

	return &Appender{w: w}, nil
}

// Append writes one frame after verifying that its sequence increases.
func (a *Appender) Append(frame Frame) error {
	if a == nil || a.w == nil {
		return fmt.Errorf("%w: nil appender", ErrCorrupt)
	}
	if a.failed != nil {
		return a.failed
	}
	if a.hasSeq && frame.Seq <= a.lastSeq {
		return fmt.Errorf("%w: got %d after %d", ErrSequence, frame.Seq, a.lastSeq)
	}

	encoded, err := EncodeFrame(frame)
	if err != nil {
		return err
	}
	if err := writeFull(a.w, encoded); err != nil {
		a.failed = fmt.Errorf("append frame %d: %w", frame.Seq, err)
		return a.failed
	}

	a.lastSeq = frame.Seq
	a.hasSeq = true
	return nil
}

// ReadAll verifies a journal and ignores only an incomplete final frame.
func ReadAll(r io.Reader) (ReadResult, error) {
	var result ReadResult
	if r == nil {
		return result, fmt.Errorf("%w: nil reader", ErrCorrupt)
	}

	header := make([]byte, headerBytes)
	if _, err := io.ReadFull(r, header); err != nil {
		return result, fmt.Errorf("%w: incomplete header: %v", ErrCorrupt, err)
	}
	if string(header[:4]) != journalMagic {
		return result, ErrBadMagic
	}
	result.Header.Version = binary.BigEndian.Uint16(header[4:6])
	if result.Header.Version != FormatVersion {
		return result, fmt.Errorf("%w: %d", ErrUnsupportedVersion, result.Header.Version)
	}
	result.Header.Origin = core.Instant(int64(binary.BigEndian.Uint64(header[6:14])))

	var lastSeq uint64
	var hasSeq bool
	for {
		prefix := make([]byte, framePrefixBytes)
		n, err := io.ReadFull(r, prefix)
		if err != nil {
			if errors.Is(err, io.EOF) && n == 0 {
				return result, nil
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				result.Truncated = true
				return result, nil
			}
			return result, fmt.Errorf("read frame length: %w", err)
		}

		length := binary.BigEndian.Uint32(prefix)
		if length > MaxFrameBytes {
			return result, fmt.Errorf("%w: declared %d bytes", ErrFrameTooLarge, length)
		}
		encoded := make([]byte, framePrefixBytes+int(length)+frameCRCBytes)
		copy(encoded[:framePrefixBytes], prefix)
		if _, err := io.ReadFull(r, encoded[framePrefixBytes:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				result.Truncated = true
				return result, nil
			}
			return result, fmt.Errorf("read frame body: %w", err)
		}

		frame, err := DecodeFrame(encoded)
		if err != nil {
			return result, err
		}
		if hasSeq && frame.Seq <= lastSeq {
			return result, fmt.Errorf("%w: got %d after %d", ErrSequence, frame.Seq, lastSeq)
		}

		result.Frames = append(result.Frames, frame)
		lastSeq = frame.Seq
		hasSeq = true
	}
}

// Recover verifies and deterministically replays every complete journal frame.
func Recover(r io.Reader) (*core.State, ReadResult, error) {
	result, err := ReadAll(r)
	if err != nil {
		return nil, result, err
	}

	state := &core.State{}
	for _, frame := range result.Frames {
		next, recomputed, _, applyErr := state.Apply(frame.Command)
		if applyErr != nil {
			return nil, result, &DivergenceError{
				Seq:        frame.Seq,
				Recorded:   frame.Outcome,
				Recomputed: recomputed,
				Cause:      applyErr,
			}
		}
		if recomputed != frame.Outcome {
			return nil, result, &DivergenceError{
				Seq:        frame.Seq,
				Recorded:   frame.Outcome,
				Recomputed: recomputed,
			}
		}
		state = next
	}

	return state, result, nil
}

// DivergenceError reports the first journal outcome that replay cannot prove.
type DivergenceError struct {
	Seq        uint64
	Recorded   core.Outcome
	Recomputed core.Outcome
	Cause      error
}

// Error implements error.
func (e *DivergenceError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Cause != nil {
		return fmt.Sprintf("journal divergence at sequence %d: replay rejected command: %v", e.Seq, e.Cause)
	}
	return fmt.Sprintf("journal divergence at sequence %d: recorded %+v, recomputed %+v", e.Seq, e.Recorded, e.Recomputed)
}

// Unwrap exposes a replay rejection while retaining DivergenceError details.
func (e *DivergenceError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
