package dacal

import (
	"context"
	"sync"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport"
)

type State struct {
	mu      sync.RWMutex
	clients map[protocol.Uuid]clientState
	conns   uint32
	conn    transport.Conn
}

type clientState struct {
	Connector     *protocol.Connector
	Subscriptions map[string]transport.Sub
}

func newState(conn transport.Conn) *State {
	return &State{
		clients: map[protocol.Uuid]clientState{},
		conn:    conn,
	}
}

type sender interface {
	Send(protocol.Operation)
}

func (state *State) addSubscription(clientId protocol.Uuid, subId, topic string, group *string, s sender) *protocol.Error {
	state.mu.Lock()
	defer state.mu.Unlock()
	const errIntErrFmt = `An internal error occurred while trying to subscribe "%s"`
	client, ok := state.clients[clientId]
	if !ok {
		return protocol.ErrInternalError.FormatDetails(errIntErrFmt, subId).Ptr()
	}
	_, ok = client.Subscriptions[subId]
	if ok {
		return protocol.ErrIllegalState.FormatDetails("Subscription id \"%s\" is already in use", subId).Ptr()
	}
	handler := func(b []byte) {
		msgOp := protocol.Message{Payload: protocol.Payload{String: string(b)}, Id: subId}
		s.Send(msgOp)
	}
	var sub transport.Sub
	var err error
	if group != nil {
		sub, err = state.conn.GroupSubscribe(topic, *group, handler)
	} else {
		sub, err = state.conn.Subscribe(topic, handler)
	}
	if err != nil {
		return protocol.ErrInternalError.FormatDetails(errIntErrFmt+": %v", subId, err).Ptr()
	}
	client.Subscriptions[subId] = sub
	return nil
}

func (state *State) removeSubscription(clientId protocol.Uuid, subId string) *protocol.Error {
	const errIntErrFmt = `An internal error occurred while trying to unsubscribe "%s"`
	state.mu.Lock()
	defer state.mu.Unlock()
	client, ok := state.clients[clientId]
	if ok {
		sub := client.Subscriptions[subId]
		if sub != nil {
			err := sub.Unsubscribe()
			if err == nil {
				delete(client.Subscriptions, subId)
				return nil
			}
			return protocol.ErrInternalError.FormatDetails(errIntErrFmt+": %v", subId, err).Ptr()
		}
		return protocol.ErrIllegalState.FormatDetails(`Subscription id "%s" is not active`, subId).Ptr()
	}
	return protocol.ErrInternalError.FormatDetails(errIntErrFmt, subId).Ptr()
}

func (state *State) addClient(c *protocol.Connector) protocol.Uuid {
	state.mu.Lock()
	defer state.mu.Unlock()
	id := protocol.Uuid4()
	state.clients[id] = clientState{
		Connector:     c,
		Subscriptions: map[string]transport.Sub{},
	}
	return id
}

func (state *State) activeConnections() uint32 {
	state.mu.RLock()
	defer state.mu.RUnlock()
	return state.conns
}

func (state *State) removeConnection() {
	state.mu.Lock()
	defer state.mu.Unlock()
	state.conns--
}

func (state *State) removeClient(clientId protocol.Uuid) {
	state.mu.Lock()
	defer state.mu.Unlock()
	client := state.clients[clientId]
	for _, sub := range client.Subscriptions {
		sub.Unsubscribe()
	}
	delete(state.clients, clientId)
}

func (state *State) shutdown(ctx context.Context) {
	clients := []clientState{}
	state.mu.RLock()
	for len(state.clients) > 0 {
		var id protocol.Uuid
		var cli clientState
		for id, cli = range state.clients {
			break
		}
		state.mu.RUnlock()
		go cli.Connector.Send(protocol.CloseGoingAway)
		state.removeClient(id)
		clients = append(clients, cli)
		state.mu.RLock()
	}
	state.mu.RUnlock()
	for _, cli := range clients {
		select {
		case <-ctx.Done():
		case <-cli.Connector.Context().Done():
		}
	}
}
