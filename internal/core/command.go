package core

import "fmt"

// Kind identifies one member of the sealed command set.
type Kind uint8

const (
	KindAllocate Kind = iota
	KindConfirm
	KindRelease
	KindDisconnect
	KindReconnect
	KindHeartbeat
	KindCordon
	KindUncordon
	KindDrain
	KindPodAdd
	KindPodCrash
	KindTick
	numKinds
)

// Command is the sealed input to State.Apply.
type Command interface {
	Kind() Kind
	isCommand()
}

// String returns the command kind's stable external name.
func (k Kind) String() string {
	names := [...]string{
		KindAllocate:   "allocate",
		KindConfirm:    "confirm",
		KindRelease:    "release",
		KindDisconnect: "disconnect",
		KindReconnect:  "reconnect",
		KindHeartbeat:  "heartbeat",
		KindCordon:     "cordon",
		KindUncordon:   "uncordon",
		KindDrain:      "drain",
		KindPodAdd:     "pod-add",
		KindPodCrash:   "pod-crash",
		KindTick:       "tick",
	}
	if k >= numKinds {
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}

	return names[k]
}

// Allocate requests seats for a pre-formed session.
type Allocate struct {
	Key         IdempotencyKey
	Session     SessionID
	SessionName string
	Fleet       FleetID
	Seats       uint16
	Players     []PlayerID
	PlayerNames []string
	Deadline    Instant
}

// Kind returns KindAllocate.
func (Allocate) Kind() Kind { return KindAllocate }
func (Allocate) isCommand() {}

// Confirm moves a reserved session into play.
type Confirm struct {
	Session SessionID
}

// Kind returns KindConfirm.
func (Confirm) Kind() Kind { return KindConfirm }
func (Confirm) isCommand() {}

// Release removes every remaining seat claim for a session.
type Release struct {
	Session SessionID
}

// Kind returns KindRelease.
func (Release) Kind() Kind { return KindRelease }
func (Release) isCommand() {}

// Disconnect opens a reconnect hold for one player.
type Disconnect struct {
	Session  SessionID
	Player   PlayerID
	Deadline Instant
}

// Kind returns KindDisconnect.
func (Disconnect) Kind() Kind { return KindDisconnect }
func (Disconnect) isCommand() {}

// Reconnect restores one player's held seat.
type Reconnect struct {
	Session SessionID
	Player  PlayerID
}

// Kind returns KindReconnect.
func (Reconnect) Kind() Kind { return KindReconnect }
func (Reconnect) isCommand() {}

// Heartbeat arms a pod's absolute liveness deadline for its current epoch.
type Heartbeat struct {
	Pod      PodID
	Epoch    LeaseEpoch
	Deadline Instant
}

// Kind returns KindHeartbeat.
func (Heartbeat) Kind() Kind { return KindHeartbeat }
func (Heartbeat) isCommand() {}

// Cordon excludes a pod from new placement decisions.
type Cordon struct {
	Pod PodID
}

// Kind returns KindCordon.
func (Cordon) Kind() Kind { return KindCordon }
func (Cordon) isCommand() {}

// Uncordon returns a non-draining pod to placement eligibility.
type Uncordon struct {
	Pod PodID
}

// Kind returns KindUncordon.
func (Uncordon) Kind() Kind { return KindUncordon }
func (Uncordon) isCommand() {}

// Drain withdraws a pod's capacity without evicting live sessions.
type Drain struct {
	Pod      PodID
	Deadline Instant
}

// Kind returns KindDrain.
func (Drain) Kind() Kind { return KindDrain }
func (Drain) isCommand() {}

// PodAdd registers a pod and its durable fleet and name data.
type PodAdd struct {
	Pod       PodID
	PodName   string
	Fleet     FleetID
	FleetName string
	Capacity  uint16
	Node      uint32
}

// Kind returns KindPodAdd.
func (PodAdd) Kind() Kind { return KindPodAdd }
func (PodAdd) isCommand() {}

// PodCrash advances a pod epoch and displaces its active sessions.
type PodCrash struct {
	Pod PodID
}

// Kind returns KindPodCrash.
func (PodCrash) Kind() Kind { return KindPodCrash }
func (PodCrash) isCommand() {}

// Tick advances logical time and carries every expiry sweep.
type Tick struct {
	Now Instant
}

// Kind returns KindTick.
func (Tick) Kind() Kind { return KindTick }
func (Tick) isCommand() {}

var kindDispatch = [numKinds]Command{
	KindAllocate:   Allocate{},
	KindConfirm:    Confirm{},
	KindRelease:    Release{},
	KindDisconnect: Disconnect{},
	KindReconnect:  Reconnect{},
	KindHeartbeat:  Heartbeat{},
	KindCordon:     Cordon{},
	KindUncordon:   Uncordon{},
	KindDrain:      Drain{},
	KindPodAdd:     PodAdd{},
	KindPodCrash:   PodCrash{},
	KindTick:       Tick{},
}
