package core

import "fmt"

// Reason classifies a domain rejection.
type Reason uint8

const (
	CapacityExhausted Reason = iota
	PodCordoned
	PodDraining
	ReconnectWindowClosed
	UnknownPod
	UnknownSession
	StaleEpoch
	NotEvictable
	SessionAlreadyPlaced
	InvalidRequest
	UnknownPlayer
	InvalidTransition
	IdempotencyConflict
)

// RejectionError carries the complete domain context for a rejected command.
type RejectionError struct {
	Reason    Reason
	Pod       PodID
	Fleet     FleetID
	Session   SessionID
	Player    PlayerID
	Requested uint16
	FreeSeats uint16
}

// Error implements error.
func (e *RejectionError) Error() string {
	if e == nil {
		return "<nil>"
	}

	return fmt.Sprintf(
		"%s: pod=%s fleet=%s session=%s player=%s requested=%d free=%d",
		e.Reason, e.Pod, e.Fleet, e.Session, e.Player, e.Requested, e.FreeSeats,
	)
}

// String returns the rejection reason's stable external name.
func (r Reason) String() string {
	names := [...]string{
		CapacityExhausted:     "capacity-exhausted",
		PodCordoned:           "pod-cordoned",
		PodDraining:           "pod-draining",
		ReconnectWindowClosed: "reconnect-window-closed",
		UnknownPod:            "unknown-pod",
		UnknownSession:        "unknown-session",
		StaleEpoch:            "stale-epoch",
		NotEvictable:          "not-evictable",
		SessionAlreadyPlaced:  "session-already-placed",
		InvalidRequest:        "invalid-request",
		UnknownPlayer:         "unknown-player",
		InvalidTransition:     "invalid-transition",
		IdempotencyConflict:   "idempotency-conflict",
	}
	if r > IdempotencyConflict {
		return fmt.Sprintf("Reason(%d)", uint8(r))
	}

	return names[r]
}
