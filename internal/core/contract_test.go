package core

import (
	"reflect"
	"strings"
	"testing"
)

func TestKindDispatchContract(t *testing.T) {
	for kind := Kind(0); kind < numKinds; kind++ {
		command := kindDispatch[kind]
		if command == nil {
			t.Fatalf("kind %d has no command exemplar", kind)
		}
		if command.Kind() != kind {
			t.Errorf("kind %d dispatches to kind %d", kind, command.Kind())
		}
		_, _, _, err := (&State{}).Apply(command)
		if err != nil && strings.Contains(err.Error(), "concrete type") {
			t.Errorf("kind %d did not reach its concrete handler: %v", kind, err)
		}
	}
}

func TestApplyRejectsTypedNilCommand(t *testing.T) {
	var command Command = (*Allocate)(nil)
	state := &State{}
	next, outcome, effect, err := state.Apply(command)
	if next != state || outcome != (Outcome{}) || !reflect.DeepEqual(effect, Effect{}) || rejectionReason(err) != InvalidRequest {
		t.Fatalf("typed nil result = state:%p outcome:%#v effect:%#v error:%v", next, outcome, effect, err)
	}
}
