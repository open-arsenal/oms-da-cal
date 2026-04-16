package dacal

import (
	"testing"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport/natstransport"
	"github.com/nats-io/nats.go"
)

type testSender struct {
	send chan<- protocol.Operation
}

func (s *testSender) Send(op protocol.Operation) {
	s.send <- op
}

func setupState(t *testing.T) (*State, sender) {
	nc, err := natstransport.Connect(nats.DefaultURL)
	if err != nil {
		t.Fatal(err)
	}
	return newState(nc), &testSender{send: make(chan<- protocol.Operation)}
}

func TestState(t *testing.T) {
	startNatsServer(t)
	t.Run("Add Subscription", testAddSubscription)
	t.Run("Remove Subscription", testRemoveSubscription)
	t.Run("Subscription Failure", testSubscriptionFailure)
}

func testAddSubscription(t *testing.T) {
	state, sender := setupState(t)
	id1 := state.addClient(nil)
	state.removeClient(id1)
	if err := state.addSubscription(id1, "a", "mySub", nil, sender); !protocol.ErrInternalError.Is(err) {
		t.Error("Add subscription did not error")
	}
	id2 := state.addClient(nil)
	group := "group"
	if err := state.addSubscription(id2, "a", "mySub", &group, sender); err != nil {
		t.Error("Did not add subscription")
	}
	if err := state.addSubscription(id2, "a", "mySub", &group, sender); !protocol.ErrIllegalState.Is(err) {
		t.Error("Add subscription did not error")
	}
}

func testRemoveSubscription(t *testing.T) {
	state, sender := setupState(t)
	id := state.addClient(nil)
	subj := "subject"
	if err := state.addSubscription(id, "a", subj, nil, sender); err != nil {
		t.Error("Did not add sub", err)
	}
	if err := state.addSubscription(id, "b", subj, nil, sender); err != nil {
		t.Error("Did not add sub", err)
	}
	func() {
		state.mu.Lock()
		err := state.clients[id].Subscriptions["b"].Unsubscribe()
		state.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	}()
	if err := state.removeSubscription(id, "b"); !protocol.ErrInternalError.Is(err) {
		t.Error(err)
	}
	state.removeClient(id)
	if err := state.removeSubscription(id, "a"); !protocol.ErrInternalError.Is(err) {
		t.Error("Remove subscription did not error", err)
	}
}

func testSubscriptionFailure(t *testing.T) {
	state, sender := setupState(t)
	id := state.addClient(nil)
	if err := state.addSubscription(id, "a", "subId..", nil, sender); !protocol.ErrInternalError.Is(err) {
		t.Error("Add subscription did not error")
	}
}
