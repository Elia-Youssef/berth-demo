package core

import (
	"fmt"
	"slices"
)

// Instant is a logical nanosecond offset supplied through commands.
type Instant int64

// SessionPhase identifies the durable allocation phase of a session.
type SessionPhase uint8

const (
	// AwaitingConfirm identifies a reserved session whose caller has not acknowledged placement.
	AwaitingConfirm SessionPhase = iota
	// InPlay identifies a confirmed active session.
	InPlay
)

// String returns the session phase's stable external name.
func (p SessionPhase) String() string {
	names := [...]string{
		AwaitingConfirm: "awaiting-confirm",
		InPlay:          "in-play",
	}
	if p > InPlay {
		return fmt.Sprintf("SessionPhase(%d)", uint8(p))
	}

	return names[p]
}

// Session is a durable pre-formed roster and its current seat claim.
type Session struct {
	ID                  SessionID
	Fleet               FleetID
	Pod                 PodID
	Placed              bool
	Phase               SessionPhase
	ReservationDeadline Instant
	OriginalSeats       uint16
	ActiveSeats         uint16
	ClaimedSeats        uint16
	Players             []PlayerID
}

// Hold records a player's reconnect entitlement, including closed-window tombstones.
type Hold struct {
	Session  SessionID
	Player   PlayerID
	Pod      PodID
	Deadline Instant
	Open     bool
}

// State is an immutable snapshot of every durable domain table.
type State struct {
	pods         []Pod
	podNames     []string
	fleets       []Fleet
	sessionNames []string
	playerNames  []string
	sessions     []Session
	holds        []Hold
	idem         map[IdempotencyKey]Outcome
	idemLog      []IdempotencyEntry
	now          Instant
	version      uint64
}

// Now returns the state's logical instant.
func (s *State) Now() Instant {
	return s.now
}

// Version returns the state's accepted-command version.
func (s *State) Version() uint64 {
	return s.version
}

// Pods returns an isolated copy of the pod table.
func (s *State) Pods() []Pod {
	return slices.Clone(s.pods)
}

// Fleets returns an isolated copy of the fleet table.
func (s *State) Fleets() []Fleet {
	return slices.Clone(s.fleets)
}

// Sessions returns an isolated deep copy of the session table.
func (s *State) Sessions() []Session {
	sessions := slices.Clone(s.sessions)
	for i := range sessions {
		sessions[i].Players = slices.Clone(sessions[i].Players)
	}

	return sessions
}

// Holds returns an isolated copy of the reconnect-hold table.
func (s *State) Holds() []Hold {
	return slices.Clone(s.holds)
}

// PodName resolves a durable pod name.
func (s *State) PodName(id PodID) (string, bool) {
	return nameAt(s.podNames, uint32(id))
}

// SessionName resolves a durable session name.
func (s *State) SessionName(id SessionID) (string, bool) {
	return nameAt(s.sessionNames, uint32(id))
}

// PlayerName resolves a durable player name.
func (s *State) PlayerName(id PlayerID) (string, bool) {
	return nameAt(s.playerNames, uint32(id))
}

func nameAt(names []string, id uint32) (string, bool) {
	if uint64(id) >= uint64(len(names)) {
		return "", false
	}

	return names[id], true
}

func (s *State) shallowClone() *State {
	if s == nil {
		return &State{}
	}

	next := *s
	return &next
}

func cloneIdempotencyEntries(entries []IdempotencyEntry) []IdempotencyEntry {
	cloned := slices.Clip(slices.Clone(entries))
	for i := range cloned {
		cloned[i].Intent = cloneAllocationIntent(cloned[i].Intent)
	}

	return cloned
}
