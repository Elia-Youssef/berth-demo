package api

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
	"github.com/Elia-Youssef/berth-demo/internal/engine"
)

func TestDecoderSynthesizesTicksAndPreservesMetadata(t *testing.T) {
	decoder := NewDecoder(10)
	submissions, err := decoder.Decode(CommandInput{
		At: 5, Kind: "pod-add", Pod: "pod-zero", Fleet: "fleet-zero", Capacity: 4,
		Beat: "fleet_ready", Note: "first pod",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(submissions) != 2 {
		t.Fatalf("submission count = %d, want 2", len(submissions))
	}
	tick, ok := submissions[0].Cmd.(core.Tick)
	if !ok || tick.Now != 5 || submissions[0].Seq != 10 || submissions[0].Meta != (engine.Metadata{}) {
		t.Fatalf("synthesized tick = %#v", submissions[0])
	}
	podAdd, ok := submissions[1].Cmd.(core.PodAdd)
	if !ok || podAdd.Pod != 0 || podAdd.Fleet != 0 || podAdd.PodName != "pod-zero" || podAdd.FleetName != "fleet-zero" {
		t.Fatalf("pod-add = %#v", submissions[1].Cmd)
	}
	if submissions[1].Seq != 11 || submissions[1].Meta != (engine.Metadata{Beat: "fleet_ready", Note: "first pod"}) {
		t.Fatalf("pod-add envelope = %#v", submissions[1])
	}

	explicit, err := decoder.Decode(CommandInput{At: 6, Kind: "tick", Beat: "clock", Note: "advance"})
	if err != nil {
		t.Fatal(err)
	}
	if len(explicit) != 1 || explicit[0].Seq != 12 || explicit[0].Meta.Beat != "clock" {
		t.Fatalf("explicit tick submissions = %#v", explicit)
	}
	if command, ok := explicit[0].Cmd.(core.Tick); !ok || command.Now != 6 {
		t.Fatalf("explicit tick command = %#v", explicit[0].Cmd)
	}

	sameInstant, err := decoder.Decode(CommandInput{At: 6, Kind: "cordon", Pod: "pod-zero"})
	if err != nil {
		t.Fatal(err)
	}
	if len(sameInstant) != 1 || sameInstant[0].Seq != 13 || sameInstant[0].Cmd.Kind() != core.KindCordon {
		t.Fatalf("same-instant submissions = %#v", sameInstant)
	}
}

func TestDecoderAssignsIDsByIndependentFirstAppearance(t *testing.T) {
	decoder := NewDecoder(1)
	heartbeat := mustDecodeOne(t, decoder, CommandInput{Kind: "heartbeat", Pod: "pod-beta", Epoch: 7, Deadline: 2})
	if command := heartbeat.Cmd.(core.Heartbeat); command.Pod != 0 || command.Epoch != 7 {
		t.Fatalf("heartbeat = %#v", command)
	}
	podAdd := mustDecodeOne(t, decoder, CommandInput{Kind: "pod-add", Pod: "pod-alpha", Fleet: "fleet-blue", Capacity: 3})
	if command := podAdd.Cmd.(core.PodAdd); command.Pod != 1 || command.Fleet != 0 {
		t.Fatalf("pod-add = %#v", command)
	}
	allocation := mustDecodeOne(t, decoder, CommandInput{
		Kind: "allocate", Key: strings.Repeat("0", 32), Session: "room-z", Fleet: "fleet-blue",
		Seats: 2, Players: []string{"player-b", "player-a"}, Deadline: 3,
	})
	command := allocation.Cmd.(core.Allocate)
	if command.Session != 0 || command.Fleet != 0 || !slices.Equal(command.Players, []core.PlayerID{0, 1}) {
		t.Fatalf("allocation IDs = %#v", command)
	}
	reconnect := mustDecodeOne(t, decoder, CommandInput{Kind: "reconnect", Session: "room-a", Player: "player-c"})
	if command := reconnect.Cmd.(core.Reconnect); command.Session != 1 || command.Player != 2 {
		t.Fatalf("reconnect IDs = %#v", command)
	}
	reused := mustDecodeOne(t, decoder, CommandInput{Kind: "pod-add", Pod: "pod-beta", Fleet: "fleet-blue", Capacity: 3})
	if command := reused.Cmd.(core.PodAdd); command.Pod != 0 || command.Fleet != 0 {
		t.Fatalf("reused IDs = %#v", command)
	}
}

func TestDecoderCoversEveryCommandKind(t *testing.T) {
	decoder := NewDecoder(1)
	inputs := []CommandInput{
		{Kind: "allocate", Key: strings.Repeat("1", 32), Session: "room", Fleet: "fleet", Seats: 1, Players: []string{"player"}, Deadline: 2},
		{Kind: "confirm", Session: "room"},
		{Kind: "release", Session: "room"},
		{Kind: "disconnect", Session: "room", Player: "player", Deadline: 2},
		{Kind: "reconnect", Session: "room", Player: "player"},
		{Kind: "heartbeat", Pod: "pod", Epoch: 1, Deadline: 2},
		{Kind: "cordon", Pod: "pod"},
		{Kind: "uncordon", Pod: "pod"},
		{Kind: "drain", Pod: "pod", Deadline: 2},
		{Kind: "pod-add", Pod: "pod", Fleet: "fleet", Capacity: 2, Node: 9},
		{Kind: "pod-crash", Pod: "pod"},
		{Kind: "tick"},
	}
	for kind, input := range inputs {
		submission := mustDecodeOne(t, decoder, input)
		if submission.Cmd.Kind() != core.Kind(kind) {
			t.Errorf("input %d decoded kind %s, want %s", kind, submission.Cmd.Kind(), core.Kind(kind))
		}
	}
}

func TestDecodeFailureDoesNotConsumeState(t *testing.T) {
	decoder := NewDecoder(7)
	_, err := decoder.Decode(CommandInput{
		At: 1, Kind: "allocate", Key: strings.Repeat("A", 32), Session: "rejected-room",
		Fleet: "rejected-fleet", Seats: 1, Players: []string{"rejected-player"}, Deadline: 2,
	})
	if !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("invalid-key error = %v", err)
	}
	submissions, err := decoder.Decode(CommandInput{At: 1, Kind: "pod-add", Pod: "pod-zero", Fleet: "fleet-zero", Capacity: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(submissions) != 2 || submissions[0].Seq != 7 || submissions[1].Seq != 8 {
		t.Fatalf("sequences after rejected input = %#v", submissions)
	}
	if command := submissions[1].Cmd.(core.PodAdd); command.Pod != 0 || command.Fleet != 0 {
		t.Fatalf("IDs after rejected input = %#v", command)
	}

	_, err = decoder.Decode(CommandInput{At: 0, Kind: "confirm", Session: "time-rejected-room"})
	if !errors.Is(err, ErrTimeRegression) {
		t.Fatalf("time-regression error = %v", err)
	}
	accepted := mustDecodeOne(t, decoder, CommandInput{At: 1, Kind: "confirm", Session: "room-zero"})
	if accepted.Seq != 9 || accepted.Cmd.(core.Confirm).Session != 0 {
		t.Fatalf("state after time rejection = %#v", accepted)
	}
}

func TestSequenceOverflowIsTransactional(t *testing.T) {
	decoder := NewDecoder(^uint64(0))
	_, err := decoder.Decode(CommandInput{At: 1, Kind: "pod-add", Pod: "pod", Fleet: "fleet", Capacity: 1})
	if !errors.Is(err, ErrSequenceOverflow) {
		t.Fatalf("two-frame overflow error = %v", err)
	}
	last, err := decoder.Decode(CommandInput{Kind: "tick"})
	if err != nil {
		t.Fatal(err)
	}
	if len(last) != 1 || last[0].Seq != ^uint64(0) {
		t.Fatalf("last sequence = %#v", last)
	}
	if _, err := decoder.Decode(CommandInput{Kind: "tick"}); !errors.Is(err, ErrSequenceOverflow) {
		t.Fatalf("exhausted sequence error = %v", err)
	}
}

func TestDecodeJSONLIsStrictAndReportsPhysicalLine(t *testing.T) {
	decoder := NewDecoder(1)
	input := "\n" +
		`{"at":0,"kind":"pod-add","pod":"pod-zero","fleet":"fleet-zero","capacity":2}` + "\n" +
		`{"at":0,"kind":"cordon","pod":"pod-zero","unexpected":true}` + "\n"
	_, err := decoder.DecodeJSONL(strings.NewReader(input))
	var decodeError *DecodeError
	if !errors.As(err, &decodeError) || decodeError.Line != 3 || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("strict JSON error = %#v", err)
	}

	_, err = NewDecoder(1).DecodeJSONL(strings.NewReader(
		`{"at":2,"kind":"tick"}` + "\n" + `{"at":1,"kind":"tick"}` + "\n",
	))
	if !errors.As(err, &decodeError) || decodeError.Line != 2 || !errors.Is(err, ErrTimeRegression) {
		t.Fatalf("time line error = %#v", err)
	}

	oversized := strings.Repeat(" ", MaxJSONLLineBytes+1)
	_, err = NewDecoder(1).DecodeJSONL(strings.NewReader(oversized))
	if !errors.As(err, &decodeError) || decodeError.Line != 1 {
		t.Fatalf("oversized line error = %#v", err)
	}
}

func TestDecodeJSONLRollsBackTheEntireStreamOnLaterFailure(t *testing.T) {
	decoder := NewDecoder(7)
	input := strings.Join([]string{
		`{"at":5,"kind":"pod-add","pod":"pod-zero","fleet":"fleet-zero","capacity":2}`,
		`{"at":5,"kind":"cordon","pod":"pod-zero","unexpected":true}`,
	}, "\n")
	if submissions, err := decoder.DecodeJSONL(strings.NewReader(input)); err == nil || submissions != nil {
		t.Fatalf("failed JSONL decode = (%#v, %v), want nil submissions and an error", submissions, err)
	}

	retried, err := decoder.DecodeJSONL(strings.NewReader(
		`{"at":5,"kind":"pod-add","pod":"pod-zero","fleet":"fleet-zero","capacity":2}`,
	))
	if err != nil {
		t.Fatal(err)
	}
	if len(retried) != 2 || retried[0].Seq != 7 || retried[1].Seq != 8 {
		t.Fatalf("retry submissions = %#v", retried)
	}
	if tick, ok := retried[0].Cmd.(core.Tick); !ok || tick.Now != 5 {
		t.Fatalf("retry synthesized tick = %#v", retried[0].Cmd)
	}
	if podAdd, ok := retried[1].Cmd.(core.PodAdd); !ok || podAdd.Pod != 0 || podAdd.Fleet != 0 {
		t.Fatalf("retry IDs = %#v", retried[1].Cmd)
	}
}

func TestDecodeJSONLProducesCoreApplicableStream(t *testing.T) {
	input := strings.Join([]string{
		`{"at":0,"kind":"pod-add","pod":"pod-zero","fleet":"fleet-zero","capacity":2,"beat":"pod_ready"}`,
		`{"at":2,"kind":"allocate","key":"00000000000000000000000000000000","session":"room-zero","fleet":"fleet-zero","seats":1,"players":["player-zero"],"deadline":5,"beat":"placed"}`,
		`{"at":3,"kind":"tick","beat":"clock"}`,
	}, "\n")
	submissions, err := NewDecoder(1).DecodeJSONL(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if len(submissions) != 4 {
		t.Fatalf("submission count = %d, want 4", len(submissions))
	}
	state := &core.State{}
	for index, submission := range submissions {
		if submission.Seq != uint64(index+1) {
			t.Fatalf("submission %d sequence = %d", index, submission.Seq)
		}
		next, _, _, err := state.Apply(submission.Cmd)
		if err != nil {
			t.Fatalf("apply submission %d (%s): %v", index, submission.Cmd.Kind(), err)
		}
		state = next
	}
	if state.Now() != 3 || len(state.Sessions()) != 1 {
		t.Fatalf("decoded final state: now=%d sessions=%v", state.Now(), state.Sessions())
	}
}

func TestMetadataAndInputSlicesDoNotEnterCommands(t *testing.T) {
	players := []string{"player-zero", "player-one"}
	input := CommandInput{
		Kind: "allocate", Key: strings.Repeat("0", 32), Session: "room", Fleet: "fleet",
		Seats: 2, Players: players, Deadline: 2, Beat: "first", Note: "caption one",
	}
	first := mustDecodeOne(t, NewDecoder(1), input)
	input.Beat = "second"
	input.Note = "caption two"
	second := mustDecodeOne(t, NewDecoder(1), input)
	if !reflect.DeepEqual(first.Cmd, second.Cmd) {
		t.Fatalf("metadata changed command: %#v vs %#v", first.Cmd, second.Cmd)
	}
	players[0] = "mutated"
	command := first.Cmd.(core.Allocate)
	if command.PlayerNames[0] != "player-zero" {
		t.Fatal("decoded command aliases input player names")
	}
}

func TestDecoderConcurrentSequencesAreUnique(t *testing.T) {
	const count = 64
	decoder := NewDecoder(100)
	sequences := make(chan uint64, count)
	errorsChannel := make(chan error, count)
	var wait sync.WaitGroup
	for range count {
		wait.Add(1)
		go func() {
			defer wait.Done()
			submissions, err := decoder.Decode(CommandInput{Kind: "tick"})
			if err != nil {
				errorsChannel <- err
				return
			}
			sequences <- submissions[0].Seq
		}()
	}
	wait.Wait()
	close(sequences)
	close(errorsChannel)
	for err := range errorsChannel {
		t.Error(err)
	}
	got := make([]uint64, 0, count)
	for sequence := range sequences {
		got = append(got, sequence)
	}
	slices.Sort(got)
	for index, sequence := range got {
		if sequence != uint64(index+100) {
			t.Fatalf("sequence[%d] = %d, want %d", index, sequence, index+100)
		}
	}
}

func mustDecodeOne(t *testing.T, decoder *Decoder, input CommandInput) engine.Submission {
	t.Helper()
	submissions, err := decoder.Decode(input)
	if err != nil {
		t.Fatalf("decode %q: %v", input.Kind, err)
	}
	if len(submissions) != 1 {
		t.Fatalf("decode %q produced %d submissions, want 1", input.Kind, len(submissions))
	}
	return submissions[0]
}
