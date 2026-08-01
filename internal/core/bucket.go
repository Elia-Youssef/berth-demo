package core

import (
	"errors"
	"fmt"
)

// ErrInsufficient reports that a bucket cannot supply the requested seat count.
var ErrInsufficient = errors.New("insufficient seats")

var (
	errInvalidBucket  = errors.New("invalid occupancy bucket")
	errBucketOverflow = errors.New("occupancy bucket overflow")
)

// Bucket identifies one partition of a pod's fixed seat capacity.
type Bucket uint8

const (
	// Free seats are eligible for placement.
	Free Bucket = iota
	// Reserved seats await allocation confirmation.
	Reserved
	// Occupied seats belong to an active session.
	Occupied
	// HeldForReconnect seats remain assigned during a reconnect window.
	HeldForReconnect
	// Draining seats have been withdrawn from future placement.
	Draining
	numBuckets
)

// Occupancy is the complete partition of one pod's fixed seat capacity.
type Occupancy struct {
	n [numBuckets]uint16
}

func newOccupancy(capacity uint16) Occupancy {
	var occupancy Occupancy
	occupancy.n[Free] = capacity
	return occupancy
}

func (o *Occupancy) transfer(from, to Bucket, seats uint16) error {
	if from >= numBuckets || to >= numBuckets {
		return errInvalidBucket
	}
	if o.n[from] < seats {
		return ErrInsufficient
	}
	if from == to || seats == 0 {
		return nil
	}
	if ^uint16(0)-o.n[to] < seats {
		return errBucketOverflow
	}

	o.n[from] -= seats
	o.n[to] += seats
	return nil
}

// Count returns the seats currently assigned to a bucket.
func (o Occupancy) Count(bucket Bucket) uint16 {
	if bucket >= numBuckets {
		return 0
	}

	return o.n[bucket]
}

// Total returns the widened sum of every occupancy bucket.
func (o Occupancy) Total() uint32 {
	var total uint32
	for _, seats := range o.n {
		total += uint32(seats)
	}

	return total
}

// Free returns the seats currently eligible for placement.
func (o Occupancy) Free() uint16 {
	return o.Count(Free)
}

// String returns the bucket's stable external name.
func (b Bucket) String() string {
	names := [...]string{
		Free:             "free",
		Reserved:         "reserved",
		Occupied:         "occupied",
		HeldForReconnect: "held-for-reconnect",
		Draining:         "draining",
	}
	if b >= numBuckets {
		return fmt.Sprintf("Bucket(%d)", uint8(b))
	}

	return names[b]
}
