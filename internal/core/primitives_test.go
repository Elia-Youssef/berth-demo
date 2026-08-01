package core

import (
	"errors"
	"testing"
)

func TestOccupancyStartsEntirelyFree(t *testing.T) {
	occupancy := newOccupancy(17)
	if got := occupancy.Count(Free); got != 17 {
		t.Fatalf("free seats = %d, want 17", got)
	}
	if got := occupancy.Total(); got != 17 {
		t.Fatalf("total seats = %d, want 17", got)
	}
	for bucket := Reserved; bucket < numBuckets; bucket++ {
		if got := occupancy.Count(bucket); got != 0 {
			t.Errorf("%s seats = %d, want 0", bucket, got)
		}
	}
}

func TestTransferConservesEveryBucketPair(t *testing.T) {
	for from := Bucket(0); from < numBuckets; from++ {
		for to := Bucket(0); to < numBuckets; to++ {
			occupancy := newOccupancy(9)
			if err := occupancy.transfer(Free, from, 9); err != nil {
				t.Fatalf("seed %s: %v", from, err)
			}
			before := occupancy.Total()
			if err := occupancy.transfer(from, to, 4); err != nil {
				t.Fatalf("transfer %s to %s: %v", from, to, err)
			}
			if got := occupancy.Total(); got != before {
				t.Errorf("transfer %s to %s changed total from %d to %d", from, to, before, got)
			}
			if from != to {
				if got := occupancy.Count(from); got != 5 {
					t.Errorf("transfer %s to %s left %d at source, want 5", from, to, got)
				}
				if got := occupancy.Count(to); got != 4 {
					t.Errorf("transfer %s to %s put %d at destination, want 4", from, to, got)
				}
			}
		}
	}
}

func TestTransferRejectsBoundaryViolationsWithoutMutation(t *testing.T) {
	occupancy := newOccupancy(3)
	before := occupancy
	if err := occupancy.transfer(Free, Reserved, 4); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("error = %v, want ErrInsufficient", err)
	}
	if occupancy != before {
		t.Fatal("insufficient transfer mutated occupancy")
	}

	if err := occupancy.transfer(numBuckets, Reserved, 1); !errors.Is(err, errInvalidBucket) {
		t.Fatalf("invalid-source error = %v, want errInvalidBucket", err)
	}
	if occupancy != before {
		t.Fatal("invalid-source transfer mutated occupancy")
	}
	if err := occupancy.transfer(Free, numBuckets, 1); !errors.Is(err, errInvalidBucket) {
		t.Fatalf("invalid-destination error = %v, want errInvalidBucket", err)
	}
	if occupancy != before {
		t.Fatal("invalid-destination transfer mutated occupancy")
	}

	if err := occupancy.transfer(Free, Reserved, 0); err != nil {
		t.Fatalf("zero transfer: %v", err)
	}
	if occupancy != before {
		t.Fatal("zero transfer mutated occupancy")
	}
	if err := occupancy.transfer(Free, Free, 3); err != nil {
		t.Fatalf("same-bucket transfer: %v", err)
	}
	if occupancy != before {
		t.Fatal("same-bucket transfer mutated occupancy")
	}
	if err := occupancy.transfer(Free, Reserved, 3); err != nil {
		t.Fatalf("exact depletion: %v", err)
	}
	if occupancy.Count(Free) != 0 || occupancy.Count(Reserved) != 3 || occupancy.Total() != 3 {
		t.Fatalf("exact depletion result = %#v", occupancy)
	}

	overflow := Occupancy{}
	overflow.n[Free] = 1
	overflow.n[Reserved] = ^uint16(0)
	overflowBefore := overflow
	if got := overflow.Total(); got != uint32(^uint16(0))+1 {
		t.Fatalf("widened total = %d, want 65536", got)
	}
	if err := overflow.transfer(Free, Reserved, 1); !errors.Is(err, errBucketOverflow) {
		t.Fatalf("overflow error = %v, want errBucketOverflow", err)
	}
	if overflow != overflowBefore {
		t.Fatal("overflow transfer mutated occupancy")
	}

	maximum := newOccupancy(^uint16(0))
	if maximum.Total() != uint32(^uint16(0)) {
		t.Fatalf("maximum capacity total = %d", maximum.Total())
	}
}

func TestNewEvictableRequiresDrainingWithoutLiveClaims(t *testing.T) {
	base := Pod{ID: 7, Capacity: 4, Occ: newOccupancy(4)}
	if capability, err := NewEvictable(base); capability != nil || rejectionReason(err) != NotEvictable {
		t.Fatalf("non-draining error = %v, want NotEvictable", err)
	}

	liveBuckets := []Bucket{Occupied, Reserved, HeldForReconnect}
	for _, bucket := range liveBuckets {
		pod := base
		pod.Draining = true
		if err := pod.Occ.transfer(Free, bucket, 1); err != nil {
			t.Fatalf("seed %s: %v", bucket, err)
		}
		if capability, err := NewEvictable(pod); capability != nil || rejectionReason(err) != NotEvictable {
			t.Errorf("%s error = %v, want NotEvictable", bucket, err)
		} else {
			var rejection *RejectionError
			if !errors.As(err, &rejection) || rejection.Pod != pod.ID {
				t.Errorf("%s rejection context = %#v, want pod %s", bucket, rejection, pod.ID)
			}
		}
	}

	drained := base
	drained.Draining = true
	if err := drained.Occ.transfer(Free, Draining, drained.Capacity); err != nil {
		t.Fatal(err)
	}
	capability, err := NewEvictable(drained)
	if err != nil {
		t.Fatalf("drained pod: %v", err)
	}
	if got := capability.PodID(); got != drained.ID {
		t.Fatalf("capability pod = %s, want %s", got, drained.ID)
	}
}

func TestStableStringForms(t *testing.T) {
	if got := PodID(42).String(); got != "42" {
		t.Errorf("ID string = %q, want %q", got, "42")
	}
	if got := HeldForReconnect.String(); got != "held-for-reconnect" {
		t.Errorf("bucket string = %q", got)
	}
	if got := KindPodCrash.String(); got != "pod-crash" {
		t.Errorf("kind string = %q", got)
	}
	if got := ReconnectWindowClosed.String(); got != "reconnect-window-closed" {
		t.Errorf("reason string = %q", got)
	}
	if got := AwaitingConfirm.String(); got != "awaiting-confirm" {
		t.Errorf("phase string = %q", got)
	}
	if got := Bucket(255).String(); got != "Bucket(255)" {
		t.Errorf("invalid bucket string = %q", got)
	}

	bucketNames := []string{"free", "reserved", "occupied", "held-for-reconnect", "draining"}
	for bucket, want := range bucketNames {
		if got := Bucket(bucket).String(); got != want {
			t.Errorf("Bucket(%d).String() = %q, want %q", bucket, got, want)
		}
	}
	kindNames := []string{"allocate", "confirm", "release", "disconnect", "reconnect", "heartbeat", "cordon", "uncordon", "drain", "pod-add", "pod-crash", "tick"}
	for kind, want := range kindNames {
		if got := Kind(kind).String(); got != want {
			t.Errorf("Kind(%d).String() = %q, want %q", kind, got, want)
		}
	}
	reasonNames := []string{"capacity-exhausted", "pod-cordoned", "pod-draining", "reconnect-window-closed", "unknown-pod", "unknown-session", "stale-epoch", "not-evictable", "session-already-placed", "invalid-request", "unknown-player", "invalid-transition", "idempotency-conflict"}
	for reason, want := range reasonNames {
		if got := Reason(reason).String(); got != want {
			t.Errorf("Reason(%d).String() = %q, want %q", reason, got, want)
		}
	}
	phaseNames := []string{"awaiting-confirm", "in-play"}
	for phase, want := range phaseNames {
		if got := SessionPhase(phase).String(); got != want {
			t.Errorf("SessionPhase(%d).String() = %q, want %q", phase, got, want)
		}
	}

	if got := Kind(255).String(); got != "Kind(255)" {
		t.Errorf("invalid kind string = %q", got)
	}
	if got := Reason(255).String(); got != "Reason(255)" {
		t.Errorf("invalid reason string = %q", got)
	}
	if got := SessionPhase(255).String(); got != "SessionPhase(255)" {
		t.Errorf("invalid phase string = %q", got)
	}
	rejection := &RejectionError{Reason: CapacityExhausted, Pod: 1, Fleet: 2, Session: 3, Player: 4, Requested: 5, FreeSeats: 6}
	wantError := "capacity-exhausted: pod=1 fleet=2 session=3 player=4 requested=5 free=6"
	if got := rejection.Error(); got != wantError {
		t.Errorf("rejection error = %q, want %q", got, wantError)
	}
	var nilRejection *RejectionError
	if got := nilRejection.Error(); got != "<nil>" {
		t.Errorf("nil rejection error = %q", got)
	}
}

func rejectionReason(err error) Reason {
	var rejection *RejectionError
	if !errors.As(err, &rejection) {
		return Reason(255)
	}
	return rejection.Reason
}
