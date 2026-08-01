package core

import "testing"

func TestReservationExpiresAtExactDeadlineIntoDraining(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 4})
	state = mustApply(t, state, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2,
		Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 5,
	})
	state = mustApply(t, state, Drain{Pod: 0, Deadline: 9})

	beforeDeadline, _, effect, err := state.Apply(Tick{Now: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(effect.Reclaimed) != 0 || len(beforeDeadline.sessions) != 1 || beforeDeadline.pods[0].Occ.Count(Reserved) != 2 {
		t.Fatalf("early tick changed lease: effect=%#v state=%#v", effect, beforeDeadline)
	}

	expired, _, effect, err := beforeDeadline.Apply(Tick{Now: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(expired.sessions) != 0 {
		t.Fatalf("expired sessions = %v, want none", expired.sessions)
	}
	if expired.pods[0].Occ.Count(Reserved) != 0 || expired.pods[0].Occ.Count(Draining) != 4 {
		t.Fatalf("post-expiry occupancy = %#v", expired.pods[0].Occ)
	}
	if len(effect.Reclaimed) != 1 || effect.Reclaimed[0].From != Reserved || effect.Reclaimed[0].To != Draining || effect.Reclaimed[0].Seats != 2 {
		t.Fatalf("reclamation = %#v", effect.Reclaimed)
	}
	if len(effect.Terminate) != 1 || effect.Terminate[0].PodID() != 0 {
		t.Fatalf("termination capabilities = %#v", effect.Terminate)
	}
}

func TestReconnectHoldExpiresAtExactDeadlineAndLeavesTombstone(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	state = mustApply(t, state, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2,
		Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 10,
	})
	state = mustApply(t, state, Confirm{Session: 0})
	state = mustApply(t, state, Disconnect{Session: 0, Player: 0, Deadline: 5})
	state = mustApply(t, state, Drain{Pod: 0, Deadline: 9})

	expired, _, effect, err := state.Apply(Tick{Now: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(effect.Reclaimed) != 1 || !effect.Reclaimed[0].HasPlayer || effect.Reclaimed[0].Player != 0 || effect.Reclaimed[0].To != Draining {
		t.Fatalf("hold reclamation = %#v", effect.Reclaimed)
	}
	if len(expired.holds) != 1 || expired.holds[0].Open {
		t.Fatalf("hold tombstone = %#v", expired.holds)
	}
	if expired.sessions[0].ActiveSeats != 1 || expired.sessions[0].ClaimedSeats != 1 {
		t.Fatalf("session accounting = %#v", expired.sessions[0])
	}
	if expired.pods[0].Occ.Count(Occupied) != 1 || expired.pods[0].Occ.Count(HeldForReconnect) != 0 || expired.pods[0].Occ.Count(Draining) != 1 {
		t.Fatalf("occupancy = %#v", expired.pods[0].Occ)
	}

	rejected, _, _, err := expired.Apply(Reconnect{Session: 0, Player: 0})
	if rejected != expired || rejectionReason(err) != ReconnectWindowClosed {
		t.Fatalf("late reconnect = state:%p error:%v", rejected, err)
	}
	released, _, releaseEffect, err := expired.Apply(Release{Session: 0})
	if err != nil {
		t.Fatal(err)
	}
	if released.pods[0].Occ.Count(Draining) != 2 || len(releaseEffect.Terminate) != 1 {
		t.Fatalf("release after expiry = occupancy:%#v effect:%#v", released.pods[0].Occ, releaseEffect)
	}
}

func TestCrashReplacesInSessionOrderAndRecoversDisplacedSession(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 4, Node: 0})
	state = mustApply(t, state, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2,
		Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 20,
	})
	state = mustApply(t, state, Confirm{Session: 0})
	state = mustApply(t, state, Allocate{
		Key: keyFor(2), Session: 1, SessionName: "room-one", Fleet: 0, Seats: 2,
		Players: []PlayerID{2, 3}, PlayerNames: []string{"player-two", "player-three"}, Deadline: 20,
	})
	state = mustApply(t, state, Confirm{Session: 1})
	state = mustApply(t, state, PodAdd{Pod: 1, PodName: "pod-one", Fleet: 0, FleetName: "fleet-zero", Capacity: 2, Node: 1})
	state = mustApply(t, state, Drain{Pod: 0, Deadline: 10})

	crashed, outcome, effect, err := state.Apply(PodCrash{Pod: 0})
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Epoch != 2 || crashed.pods[0].Epoch != 2 || crashed.pods[0].HeartbeatDeadline != 0 {
		t.Fatalf("crash fencing = outcome:%#v pod:%#v", outcome, crashed.pods[0])
	}
	if len(effect.Placed) != 1 || effect.Placed[0].Session != 0 || effect.Placed[0].Pod != 1 {
		t.Fatalf("placements = %#v, want session 0 on pod 1", effect.Placed)
	}
	if len(effect.Displaced) != 1 || effect.Displaced[0].Session != 1 || effect.Displaced[0].Seats != 2 {
		t.Fatalf("displacements = %#v, want session 1", effect.Displaced)
	}
	if !crashed.sessions[0].Placed || crashed.sessions[0].Pod != 1 || crashed.sessions[0].ClaimedSeats != 2 {
		t.Fatalf("session 0 = %#v", crashed.sessions[0])
	}
	if crashed.sessions[1].Placed || crashed.sessions[1].ClaimedSeats != 0 || crashed.sessions[1].ActiveSeats != 2 {
		t.Fatalf("session 1 = %#v", crashed.sessions[1])
	}
	if crashed.pods[0].Occ.Count(Draining) != 4 {
		t.Fatalf("crashed draining pod occupancy = %#v", crashed.pods[0].Occ)
	}

	recovered, _, recoveryEffect, err := crashed.Apply(PodAdd{Pod: 2, PodName: "pod-two", Fleet: 0, FleetName: "fleet-zero", Capacity: 2, Node: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(recoveryEffect.Placed) != 1 || recoveryEffect.Placed[0].Session != 1 || recoveryEffect.Placed[0].Pod != 2 {
		t.Fatalf("recovery placements = %#v", recoveryEffect.Placed)
	}
	if !recovered.sessions[1].Placed || recovered.sessions[1].ClaimedSeats != 2 {
		t.Fatalf("recovered session = %#v", recovered.sessions[1])
	}
}

func TestHeartbeatExpiryCrashesOnceAndFencesStaleEpoch(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 1})
	state = mustApply(t, state, Heartbeat{Pod: 0, Epoch: 1, Deadline: 5})
	crashed, _, _, err := state.Apply(Tick{Now: 5})
	if err != nil {
		t.Fatal(err)
	}
	if crashed.pods[0].Epoch != 2 || crashed.pods[0].HeartbeatDeadline != 0 {
		t.Fatalf("heartbeat crash pod = %#v", crashed.pods[0])
	}
	stable, _, _, err := crashed.Apply(Tick{Now: 6})
	if err != nil {
		t.Fatal(err)
	}
	if stable.pods[0].Epoch != 2 {
		t.Fatalf("unarmed heartbeat crashed again: epoch %s", stable.pods[0].Epoch)
	}
	rejected, _, _, err := stable.Apply(Heartbeat{Pod: 0, Epoch: 1, Deadline: 7})
	if rejected != stable || rejectionReason(err) != StaleEpoch {
		t.Fatalf("stale heartbeat = state:%p error:%v", rejected, err)
	}
}

func TestCrashEpochNeverWraps(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 1})
	state.pods[0].Epoch = LeaseEpoch(^uint32(0))
	next, _, _, err := state.Apply(PodCrash{Pod: 0})
	if next != state || rejectionReason(err) != InvalidTransition || state.pods[0].Epoch != LeaseEpoch(^uint32(0)) {
		t.Fatalf("max-epoch crash = state:%p error:%v epoch:%s", next, err, state.pods[0].Epoch)
	}
}

func TestOpenHoldSurvivesCrashAndExpiresWithoutDoubleReclamation(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	state = mustApply(t, state, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2,
		Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 20,
	})
	state = mustApply(t, state, Confirm{Session: 0})
	state = mustApply(t, state, Disconnect{Session: 0, Player: 0, Deadline: 5})
	state = mustApply(t, state, Drain{Pod: 0, Deadline: 10})
	crashed, _, effect, err := state.Apply(PodCrash{Pod: 0})
	if err != nil {
		t.Fatal(err)
	}
	if crashed.sessions[0].Placed || crashed.sessions[0].ClaimedSeats != 0 || len(crashed.holds) != 1 || !crashed.holds[0].Open {
		t.Fatalf("displaced hold state = session:%#v holds:%#v", crashed.sessions[0], crashed.holds)
	}
	if len(effect.Displaced) != 1 || crashed.pods[0].Occ.Count(Draining) != 2 {
		t.Fatalf("crash effect/occupancy = effect:%#v occupancy:%#v", effect, crashed.pods[0].Occ)
	}

	expired, _, tickEffect, err := crashed.Apply(Tick{Now: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(tickEffect.Reclaimed) != 1 || tickEffect.Reclaimed[0].Seats != 0 {
		t.Fatalf("displaced expiry reclamation = %#v, want zero moved seats", tickEffect.Reclaimed)
	}
	if expired.pods[0].Occ.Count(Draining) != 2 {
		t.Fatalf("expiry changed already-reclaimed pod occupancy: %#v", expired.pods[0].Occ)
	}
	if expired.sessions[0].ActiveSeats != 1 || expired.sessions[0].ClaimedSeats != 0 || expired.holds[0].Open {
		t.Fatalf("expired displaced entitlement = session:%#v hold:%#v", expired.sessions[0], expired.holds[0])
	}
}

func TestTickExpiresReservationBeforeRetryingDisplacedSessions(t *testing.T) {
	state := mustApply(t, &State{}, PodAdd{Pod: 0, PodName: "pod-zero", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	state = mustApply(t, state, Allocate{
		Key: keyFor(1), Session: 0, SessionName: "room-zero", Fleet: 0, Seats: 2,
		Players: []PlayerID{0, 1}, PlayerNames: []string{"player-zero", "player-one"}, Deadline: 20,
	})
	state = mustApply(t, state, Confirm{Session: 0})
	state = mustApply(t, state, PodAdd{Pod: 1, PodName: "pod-one", Fleet: 0, FleetName: "fleet-zero", Capacity: 2})
	state = mustApply(t, state, Allocate{
		Key: keyFor(2), Session: 1, SessionName: "room-one", Fleet: 0, Seats: 2,
		Players: []PlayerID{2, 3}, PlayerNames: []string{"player-two", "player-three"}, Deadline: 5,
	})
	state = mustApply(t, state, Drain{Pod: 0, Deadline: 10})
	state = mustApply(t, state, PodCrash{Pod: 0})
	if state.sessions[0].Placed {
		t.Fatal("session 0 should be displaced before the tick")
	}

	recovered, _, effect, err := state.Apply(Tick{Now: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(effect.Reclaimed) != 1 || effect.Reclaimed[0].Session != 1 || effect.Reclaimed[0].From != Reserved {
		t.Fatalf("tick reclamations = %#v", effect.Reclaimed)
	}
	if len(effect.Placed) != 1 || effect.Placed[0].Session != 0 || effect.Placed[0].Pod != 1 {
		t.Fatalf("tick placements = %#v", effect.Placed)
	}
	if len(recovered.sessions) != 1 || !recovered.sessions[0].Placed || recovered.sessions[0].Pod != 1 {
		t.Fatalf("post-tick sessions = %#v", recovered.sessions)
	}
}
