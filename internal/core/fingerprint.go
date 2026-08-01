package core

import (
	"encoding/binary"
	"hash/fnv"
)

// Fingerprint returns the FNV-1a digest of the canonical state encoding.
func (s *State) Fingerprint() uint64 {
	current := s
	if current == nil {
		current = &State{}
	}
	encoding := make(canonicalEncoding, 0, 256)
	encoding.byte(1)
	encoding.u64(uint64(current.now))
	encoding.u64(current.version)

	encoding.byte(2)
	encoding.count(len(current.fleets))
	for _, fleet := range current.fleets {
		encoding.u32(uint32(fleet.ID))
		encoding.name(fleet.Name)
	}

	encoding.byte(3)
	encoding.names(current.podNames)
	encoding.byte(4)
	encoding.names(current.sessionNames)
	encoding.byte(5)
	encoding.names(current.playerNames)

	encoding.byte(6)
	encoding.count(len(current.pods))
	for _, pod := range current.pods {
		encoding.u32(uint32(pod.ID))
		encoding.u32(uint32(pod.Fleet))
		encoding.u16(pod.Capacity)
		for bucket := Bucket(0); bucket < numBuckets; bucket++ {
			encoding.u16(pod.Occ.Count(bucket))
		}
		encoding.u32(uint32(pod.Epoch))
		encoding.boolean(pod.Cordoned)
		encoding.boolean(pod.Draining)
		encoding.u32(pod.NodeID)
		encoding.u64(uint64(pod.HeartbeatDeadline))
		encoding.u64(uint64(pod.DrainDeadline))
	}

	encoding.byte(7)
	encoding.count(len(current.sessions))
	for _, session := range current.sessions {
		encoding.u32(uint32(session.ID))
		encoding.u32(uint32(session.Fleet))
		encoding.u32(uint32(session.Pod))
		encoding.boolean(session.Placed)
		encoding.byte(byte(session.Phase))
		encoding.u64(uint64(session.ReservationDeadline))
		encoding.u16(session.OriginalSeats)
		encoding.u16(session.ActiveSeats)
		encoding.u16(session.ClaimedSeats)
		encoding.count(len(session.Players))
		for _, player := range session.Players {
			encoding.u32(uint32(player))
		}
	}

	encoding.byte(8)
	encoding.count(len(current.holds))
	for _, hold := range current.holds {
		encoding.u32(uint32(hold.Session))
		encoding.u32(uint32(hold.Player))
		encoding.u32(uint32(hold.Pod))
		encoding.u64(uint64(hold.Deadline))
		encoding.boolean(hold.Open)
	}

	encoding.byte(9)
	encoding.count(len(current.idemLog))
	for _, entry := range current.idemLog {
		encoding = append(encoding, entry.Key[:]...)
		encoding.u32(uint32(entry.Intent.Session))
		encoding.u32(uint32(entry.Intent.Fleet))
		encoding.u16(entry.Intent.Seats)
		encoding.u64(uint64(entry.Intent.Deadline))
		encoding.count(len(entry.Intent.Players))
		for _, player := range entry.Intent.Players {
			encoding.u32(uint32(player))
		}
		encoding.u32(uint32(entry.Outcome.Pod))
		encoding.u32(uint32(entry.Outcome.Session))
		encoding.u16(entry.Outcome.Seats)
		encoding.u32(uint32(entry.Outcome.Epoch))
		encoding.u64(entry.Outcome.Version)
	}

	hash := fnv.New64a()
	_, _ = hash.Write(encoding)
	return hash.Sum64()
}

type canonicalEncoding []byte

func (e *canonicalEncoding) byte(value byte) {
	*e = append(*e, value)
}

func (e *canonicalEncoding) boolean(value bool) {
	if value {
		e.byte(1)
		return
	}
	e.byte(0)
}

func (e *canonicalEncoding) u16(value uint16) {
	*e = binary.BigEndian.AppendUint16(*e, value)
}

func (e *canonicalEncoding) u32(value uint32) {
	*e = binary.BigEndian.AppendUint32(*e, value)
}

func (e *canonicalEncoding) u64(value uint64) {
	*e = binary.BigEndian.AppendUint64(*e, value)
}

func (e *canonicalEncoding) count(value int) {
	e.u32(uint32(value))
}

func (e *canonicalEncoding) name(value string) {
	e.count(len(value))
	*e = append(*e, value...)
}

func (e *canonicalEncoding) names(values []string) {
	e.count(len(values))
	for _, value := range values {
		e.name(value)
	}
}
