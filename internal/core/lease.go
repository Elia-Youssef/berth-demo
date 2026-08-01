package core

import "slices"

func (s *State) sweepLeases(now Instant) (*State, []Reclamation, error) {
	current := s
	if current == nil {
		current = &State{}
	}
	if now < current.now {
		return s, nil, &RejectionError{Reason: InvalidRequest}
	}

	reservationExpiry := false
	holdExpiry := false
	podsTouched := false
	for _, session := range current.sessions {
		if session.Phase == AwaitingConfirm && session.ReservationDeadline != 0 && now >= session.ReservationDeadline {
			reservationExpiry = true
			podsTouched = podsTouched || session.Placed
		}
	}
	for _, hold := range current.holds {
		if !hold.Open || hold.Deadline == 0 || now < hold.Deadline {
			continue
		}
		holdExpiry = true
		if sessionIndex, found := current.sessionIndex(hold.Session); found {
			podsTouched = podsTouched || current.sessions[sessionIndex].Placed
		}
	}

	next := current.shallowClone()
	next.now = now
	if !reservationExpiry && !holdExpiry {
		return next, nil, nil
	}
	if podsTouched {
		next.pods = slices.Clone(current.pods)
	}
	next.sessions = slices.Clone(current.sessions)
	next.holds = slices.Clone(current.holds)
	reclaimed := make([]Reclamation, 0)

	if reservationExpiry {
		retained := make([]Session, 0, len(next.sessions))
		for _, session := range next.sessions {
			if session.Phase != AwaitingConfirm || session.ReservationDeadline == 0 || now < session.ReservationDeadline {
				retained = append(retained, session)
				continue
			}
			to := Free
			seats := uint16(0)
			if session.Placed {
				podIndex, found := next.podIndex(session.Pod)
				if !found {
					return s, nil, transitionRejection(session.ID, session.Pod)
				}
				if next.pods[podIndex].Draining {
					to = Draining
				}
				seats = session.ClaimedSeats
				if err := next.pods[podIndex].Occ.transfer(Reserved, to, seats); err != nil {
					return s, nil, transitionRejection(session.ID, session.Pod)
				}
			}
			reclaimed = append(reclaimed, Reclamation{
				Session: session.ID,
				Pod:     session.Pod,
				Seats:   seats,
				From:    Reserved,
				To:      to,
			})
		}
		next.sessions = slices.Clip(retained)

		retainedHolds := make([]Hold, 0, len(next.holds))
		for _, hold := range next.holds {
			if _, found := next.sessionIndex(hold.Session); found {
				retainedHolds = append(retainedHolds, hold)
			}
		}
		next.holds = slices.Clip(retainedHolds)
	}

	if holdExpiry {
		for holdIndex := range next.holds {
			hold := next.holds[holdIndex]
			if !hold.Open || hold.Deadline == 0 || now < hold.Deadline {
				continue
			}
			sessionIndex, found := next.sessionIndex(hold.Session)
			if !found {
				return s, nil, &RejectionError{Reason: InvalidTransition, Session: hold.Session, Player: hold.Player}
			}
			session := &next.sessions[sessionIndex]
			if session.ActiveSeats == 0 {
				return s, nil, &RejectionError{Reason: InvalidTransition, Session: hold.Session, Player: hold.Player}
			}
			to := Free
			seats := uint16(0)
			if podIndex, podFound := next.podIndex(hold.Pod); podFound && next.pods[podIndex].Draining {
				to = Draining
			}
			if session.Placed {
				podIndex, podFound := next.podIndex(session.Pod)
				if !podFound {
					return s, nil, transitionRejection(session.ID, session.Pod)
				}
				if next.pods[podIndex].Draining {
					to = Draining
				}
				if err := next.pods[podIndex].Occ.transfer(HeldForReconnect, to, 1); err != nil {
					return s, nil, transitionRejection(session.ID, session.Pod)
				}
				session.ClaimedSeats--
				seats = 1
			}
			session.ActiveSeats--
			next.holds[holdIndex].Open = false
			next.holds[holdIndex].Pod = session.Pod
			reclaimed = append(reclaimed, Reclamation{
				Session:   hold.Session,
				Player:    hold.Player,
				HasPlayer: true,
				Pod:       hold.Pod,
				Seats:     seats,
				From:      HeldForReconnect,
				To:        to,
			})
		}
	}

	return next, slices.Clip(reclaimed), nil
}
