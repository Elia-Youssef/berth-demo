package core

import (
	"cmp"
	"maps"
	"slices"
)

// Outcome is the durable accepted result stored beside a journaled command.
type Outcome struct {
	Pod     PodID
	Session SessionID
	Seats   uint16
	Epoch   LeaseEpoch
	Version uint64
}

// IdempotencyEntry binds a canonical allocation intent to its original outcome.
type IdempotencyEntry struct {
	Key     IdempotencyKey
	Intent  AllocationIntent
	Outcome Outcome
}

// AllocationIntent is the canonical identity checked on an idempotency-key hit.
type AllocationIntent struct {
	Session     SessionID
	SessionName string
	Fleet       FleetID
	Seats       uint16
	Players     []PlayerID
	PlayerNames []string
	Deadline    Instant
}

func canonicalAllocationIntent(command Allocate) (AllocationIntent, error) {
	if command.Seats == 0 || command.SessionName == "" || len(command.Players) != int(command.Seats) || len(command.PlayerNames) != len(command.Players) {
		return AllocationIntent{}, invalidAllocation(command)
	}

	type rosterEntry struct {
		player PlayerID
		name   string
	}
	roster := make([]rosterEntry, len(command.Players))
	for i := range command.Players {
		if command.PlayerNames[i] == "" {
			return AllocationIntent{}, invalidAllocation(command)
		}
		roster[i] = rosterEntry{player: command.Players[i], name: command.PlayerNames[i]}
	}
	slices.SortFunc(roster, func(a, b rosterEntry) int {
		return cmp.Compare(a.player, b.player)
	})

	intent := AllocationIntent{
		Session:     command.Session,
		SessionName: command.SessionName,
		Fleet:       command.Fleet,
		Seats:       command.Seats,
		Players:     make([]PlayerID, len(roster)),
		PlayerNames: make([]string, len(roster)),
		Deadline:    command.Deadline,
	}
	for i, entry := range roster {
		if i > 0 && roster[i-1].player == entry.player {
			return AllocationIntent{}, invalidAllocation(command)
		}
		intent.Players[i] = entry.player
		intent.PlayerNames[i] = entry.name
	}

	return intent, nil
}

func (s *State) lookupIdempotency(key IdempotencyKey) (IdempotencyEntry, bool) {
	if s == nil || s.idem == nil {
		return IdempotencyEntry{}, false
	}
	outcome, ok := s.idem[key]
	if !ok {
		return IdempotencyEntry{}, false
	}
	index, found := slices.BinarySearchFunc(s.idemLog, key, func(entry IdempotencyEntry, target IdempotencyKey) int {
		return slices.Compare(entry.Key[:], target[:])
	})
	if !found {
		return IdempotencyEntry{}, false
	}

	entry := s.idemLog[index]
	entry.Intent = cloneAllocationIntent(entry.Intent)
	entry.Outcome = outcome
	return entry, true
}

func (s *State) withIdempotency(entry IdempotencyEntry) *State {
	next := s.shallowClone()
	var existingMap map[IdempotencyKey]Outcome
	var existingLog []IdempotencyEntry
	if s != nil {
		existingMap = s.idem
		existingLog = s.idemLog
	}
	next.idem = maps.Clone(existingMap)
	if next.idem == nil {
		next.idem = make(map[IdempotencyKey]Outcome)
	}
	next.idemLog = cloneIdempotencyEntries(existingLog)
	next.idem[entry.Key] = entry.Outcome
	entry.Intent = cloneAllocationIntent(entry.Intent)

	index, found := slices.BinarySearchFunc(next.idemLog, entry.Key, func(existing IdempotencyEntry, target IdempotencyKey) int {
		return slices.Compare(existing.Key[:], target[:])
	})
	if found {
		next.idemLog[index] = entry
		return next
	}

	next.idemLog = slices.Insert(next.idemLog, index, entry)
	next.idemLog = slices.Clip(next.idemLog)
	return next
}

func invalidAllocation(command Allocate) error {
	return &RejectionError{
		Reason:    InvalidRequest,
		Fleet:     command.Fleet,
		Session:   command.Session,
		Requested: command.Seats,
	}
}

func cloneAllocationIntent(intent AllocationIntent) AllocationIntent {
	intent.Players = slices.Clip(slices.Clone(intent.Players))
	intent.PlayerNames = slices.Clip(slices.Clone(intent.PlayerNames))
	return intent
}
