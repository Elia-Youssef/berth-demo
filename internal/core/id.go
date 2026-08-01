package core

import "fmt"

// ID is a dense, strongly typed domain identifier.
type ID[T any] uint32

type podTag struct{}
type sessionTag struct{}
type playerTag struct{}
type fleetTag struct{}
type epochTag struct{}

// PodID identifies a game-server process.
type PodID = ID[podTag]

// SessionID identifies a pre-formed player session.
type SessionID = ID[sessionTag]

// PlayerID identifies a player within a session roster.
type PlayerID = ID[playerTag]

// FleetID identifies a fleet of compatible pods.
type FleetID = ID[fleetTag]

// LeaseEpoch fences stale work from an earlier pod lifetime.
type LeaseEpoch = ID[epochTag]

// IdempotencyKey is a caller-supplied allocation identity.
type IdempotencyKey [16]byte

// String returns the identifier's deterministic decimal representation.
func (id ID[T]) String() string {
	return fmt.Sprintf("%d", uint32(id))
}
