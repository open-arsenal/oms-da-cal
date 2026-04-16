package dacal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport/natstransport"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

const (
	host       = "127.0.0.1"
	testSchema = "test"
	serviceId  = "Service 1"
	service2   = "Service 2"
	service3   = "Service 3"
	schText    = `{
		"$schema": "http://json-schema.org/draft-07/schema",
		"properties": {
			"a": {
				"type": "object"
			},
			"bad": {}
		}
	}`
)

var (
	hostUri      string
	websocketUri = "ws://0.0.0.0:9002"
	dialer       = websocket.Dialer{
		Subprotocols:     []string{protocol.Subprotocol},
		HandshakeTimeout: 5 * time.Second,
	}
	versions = []string{protocol.Version}
	nilUuid  = protocol.Uuid{}
	system   = protocol.Uuid5(protocol.NilUuid, "System 1")
	platform = Platform{
		System: defaultSystem,
		Services: map[string]Service{
			"": {
				Uuids: protocol.Identifiers{
					System:  nilUuid,
					Service: nilUuid,
				},
			},
			serviceId: {
				Uuids: protocol.Identifiers{
					System:  system,
					Service: protocol.Uuid5(protocol.NilUuid, serviceId),
					Capabilities: map[string]protocol.Uuid{
						"Capability 1": protocol.Uuid5(system, "Capability 1"),
						"Capability 2": protocol.Uuid5(system, "Capability 2"),
					},
					Components: map[string]protocol.Uuid{
						"Component 1": protocol.Uuid5(system, "Component 1"),
						"Component 2": protocol.Uuid5(system, "Component 2"),
					},
				},
			},
			service2: {
				Uuids: protocol.Identifiers{
					System:  system,
					Service: protocol.Uuid5(protocol.NilUuid, service2),
				},
				Topics: map[string]Topic{
					"a": {
						Topic:   "MyTopic",
						Message: "a",
					},
				},
			},
			service3: {
				Uuids: protocol.Identifiers{
					System:  system,
					Service: protocol.Uuid5(protocol.NilUuid, service3),
				},
				Topics: map[string]Topic{
					"b": {
						Topic:   "MyTopic",
						Message: "a",
					},
				},
			},
		},
		Topics: map[string]Topic{
			"MyTopic": {
				Topic:   "MyTopic",
				Message: "a",
			},
			"a": {
				Topic:   "a",
				Message: "a",
			},
			"b": {
				Topic:   "b",
				Message: "a",
			},
			"c": {
				Topic:   "c",
				Message: "a",
			},
			"d": {
				Topic:   "d",
				Message: "a",
			},
		},
	}
	topts = &Options{
		Host: host,
		Port: 15123,
		Platform: &Platform{
			System: defaultSystem,
			Services: map[string]Service{
				"": {
					Uuids: protocol.Identifiers{
						System:  nilUuid,
						Service: nilUuid,
					},
				},
			},
		},
		Jsons:  map[string]*jsonschema.Schema{testSchema: jsonschema.MustCompileString(testSchema, schText)},
		Dialer: natstransport.Connect,
	}
	emptyService = platform.Services[""]
	silent       = false
)

func serverSetup() {
	topts.Port++
	websocketUri = "ws://0.0.0.0:" + strconv.FormatUint(uint64(topts.Port), 10)
}

func asWebsocketUri(url url.URL) string {
	uri := ""
	if url.Scheme == "http" {
		uri += "ws://"
	}
	uri += url.Hostname()
	if url.Port() != "" {
		uri += ":" + url.Port()
	}
	uri += url.RequestURI()
	return uri
}

func waitForServer(t *testing.T, s *Server, d time.Duration) {
	stop := time.Now().Add(d)
	for time.Now().Before(stop) {
		conn, resp, err := dialer.Dial("ws://"+s.Addr(), nil)
		if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
			conn.Close()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("server did not start after", d)
}

func makePayload(t *testing.T, s string) protocol.Payload {
	t.Helper()
	p := protocol.Payload{String: s, Json: map[string]any{}}
	err := json.Unmarshal([]byte(s), &p.Json)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

type Receiver interface {
	Receive() <-chan protocol.Operation
}

func expect(t *testing.T, r Receiver, ops ...protocol.Operation) {
	t.Helper()
	if _, err := read(r, ops...); err != nil {
		t.Error(err)
	}
}

func read(r Receiver, ops ...protocol.Operation) (*protocol.Operation, error) {
	for len(ops) > 0 {
		select {
		case <-time.After(500 * time.Millisecond):
			b := strings.Builder{}
			b.WriteString("[ ")
			for _, op := range ops {
				b.WriteRune('"')
				b.Write(op.Bytes())
				b.WriteString("\" ")
			}
			b.WriteString("]")
			return nil, fmt.Errorf("timed out waiting for %s", &b)
		case m, ok := <-r.Receive():
			if !ok {
				return nil, nil
			}
			var found *protocol.Operation
			for i, op := range ops {
				err, ok := op.(protocol.Error)
				rerr, rok := m.(protocol.Error)
				if (ok && rok && err.Is(&rerr)) || bytes.Equal(op.Bytes(), m.Bytes()) {
					found = &op
					ops = append(ops[:i], ops[i+1:]...)
					break
				}
			}
			if found == nil {
				b := strings.Builder{}
				b.WriteString("[ ")
				for _, op := range ops {
					b.WriteRune('"')
					b.Write(op.Bytes())
					b.WriteString("\" ")
				}
				b.WriteString("]")
				return &m, fmt.Errorf("want %s, got %s (%v)", &b, m.Bytes(), m)
			}
		}
	}
	return nil, nil
}

func expectNormalClosure(t *testing.T, fn func(*protocol.Connector)) {
	t.Helper()
	expectClosure(t, protocol.StatusNormalClosure, fn, websocketUri)
}

func expectClosure(t *testing.T, status int, fn func(*protocol.Connector), url string) {
	t.Helper()
	conn, resp, err := dialer.Dial(url, nil)
	if err != nil {
		t.Error(err)
		if resp != nil {
			t.Errorf("handshake failed with status %d", resp.StatusCode)
		}
		t.Fail()
	}
	t.Cleanup(func() { conn.Close() })
	c := &protocol.Connector{Client: true}
	c.Start(protocol.WebSocket{Conn: conn})
	fn(c)
	if status == protocol.StatusNormalClosure {
		c.Send(protocol.CloseNormalClosure)
	}
	ctx, cancel := context.WithTimeout(c.Context(), 2*time.Second)
	t.Cleanup(cancel)
	<-ctx.Done()
	if err := c.Err(); !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	cls := c.CloseStatus()
	if cls == nil {
		t.Error("did not close")
	} else if cls.Code != status {
		t.Errorf("wrong close code; want %v, got %v", status, cls.Code)
	}
}

func startNatsServer(t *testing.T) {
	t.Helper()
	const retry = 3
	for i := 0; i < retry; i++ {
		const connectTimeout = 10 * time.Second
		opts := &server.Options{}
		ns, _ := server.NewServer(opts)
		go ns.Start()
		shutdown := func() {
			ns.Shutdown()
			ns.WaitForShutdown()
		}
		if ns.ReadyForConnections(connectTimeout) {
			t.Cleanup(shutdown)
			return
		}
		shutdown()
	}
	panic("nats server not ready")
}

func TestRejectMaxConnections(t *testing.T) {
	startNatsServer(t)
	testServer := NewServer(&Options{
		MaxConnections: 1,
		Port:           9003,
		Platform:       &platform,
		Jsons:          topts.Jsons,
		Dialer:         natstransport.Connect,
	})
	testServer.Start()
	t.Cleanup(testServer.Shutdown)
	waitForServer(t, testServer, 10*time.Second)
	time.Sleep(time.Second)
	url := "ws://" + testServer.Addr()
	conn, _, err := dialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if _, _, err := dialer.Dial(url, nil); !errors.Is(err, websocket.ErrBadHandshake) {
		t.Errorf("wrong handshake error; want %v, got %v", websocket.ErrBadHandshake, err)
	}
}

func TestDaCalServer(t *testing.T) {
	startNatsServer(t)
	testServer := NewServer(&Options{
		Port:     9002,
		Platform: &platform,
		Jsons:    topts.Jsons,
		Dialer:   natstransport.Connect,
	})
	testServer.Start()
	t.Cleanup(testServer.Shutdown)
	host := url.URL{
		Scheme: "http",
		Host:   testServer.Addr(),
	}
	hostUri = host.String()
	websocketUri = asWebsocketUri(host)
	waitForServer(t, testServer, 10*time.Second)
	t.Run("Bad Client Init", testBadClientInit(testServer))
	t.Run("Bad Client Topic", testBadClientTopic(testServer))
	t.Run("Protocol Negotiation", testProtocolNegotiation)
	t.Run("Protocol Negotiation Failure", testProtocolNegotiationFailure)
	t.Run("WebSocket Failure No Upgrade", testWebSocketFailureNoUpgrade)
	t.Run("WebSocket Failure Bad Upgrade", testWebSocketFailureBadUpgrade)
	t.Run("Client Unexpected Close", testClientUnexpectedClose(testServer))
	t.Run("Multi Client", testMultiClient(testServer))
	t.Run("Client Unsubscribe", testClientUnsubscribe(testServer))
	t.Run("Bad Operation", testBadOperation(testServer))
	t.Run("Illegal Topic", testIllegalTopic(testServer))
	t.Run("Illegal Operation", testIllegalOperation(testServer))
	t.Run("Binary Message", testBinaryMessage)
	t.Run("Client Init", testClientInit(testServer))
	t.Run("Client Init Identifiers", testClientInitIdentifiers(testServer))
	t.Run("Handle Publication", testHandlePublication(testServer))
	t.Run("Sub Validation", testSubValidation(testServer))
	t.Run("Fail Publish", testFailPublish(testServer))
	t.Run("Topic Mapping", testTopicMapping(testServer))
	t.Run("Liveness OK", testLiveness(http.StatusOK))
	testServer.Conn().Close()
	t.Run("Liveness Service Unavailable", testLiveness(http.StatusServiceUnavailable))
}

func testBadClientInit(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		t.Run("Bad Id", func(t *testing.T) {
			expectClosure(t, protocol.StatusPolicyViolation, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Id: "Bad service", Schema: testSchema})
				expect(t, c, protocol.ErrUnsupportedService)
			}, websocketUri)
		})
		t.Run("Bad Version", func(t *testing.T) {
			expectClosure(t, protocol.StatusPolicyViolation, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: []string{">=-]"}, Schema: testSchema})
				expect(t, c, protocol.ErrUnsupportedVersion)
			}, websocketUri)
		})
		t.Run("Bad Schema", func(t *testing.T) {
			expectClosure(t, protocol.StatusPolicyViolation, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: "0.0"})
				expect(t, c, protocol.ErrUnsupportedSchema)
			}, websocketUri)
		})
		t.Run("Wrong Operation", func(t *testing.T) {
			expectClosure(t, protocol.StatusPolicyViolation, func(c *protocol.Connector) {
				c.Send(protocol.Unsubscribe{Id: "1"})
				expect(t, c, protocol.ErrIllegalState)
			}, websocketUri)
		})
		t.Run("Initialize Twice", func(t *testing.T) {
			expectClosure(t, protocol.StatusPolicyViolation, func(c *protocol.Connector) {
				initialize := protocol.Initialize{Versions: versions, Schema: testSchema, Verbose: &silent}
				c.Send(initialize)
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel})
				c.Send(initialize)
				expect(t, c, protocol.ErrIllegalState)
			}, websocketUri)
		})
	}
}

func testBadClientTopic(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(protocol.Publication{Topic: "x?", Payload: makePayload(t, `{"client": "1", "message": "x"}`)})
			expect(t, c, protocol.ErrIllegalArgument)
			c.Send(protocol.Subscription{MessageName: "a", Topic: "x?", Id: "1"})
			expect(t, c, protocol.ErrIllegalArgument)
		})
	}
}

func testProtocolNegotiation(t *testing.T) {
	conn, resp, err := dialer.Dial(websocketUri, nil)
	if err == nil {
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Error("failed to negotiate protocol", err)
		}
		conn.Close()
	} else {
		t.Error("error during handshake", err)
	}
}

func testProtocolNegotiationFailure(t *testing.T) {
	d := websocket.DefaultDialer
	conn, resp, err := d.Dial(websocketUri, nil)
	if err == nil {
		if resp.StatusCode == http.StatusSwitchingProtocols {
			t.Error("completed handshake without protocol negotiation")
		}
		conn.Close()
	}
}

func testWebSocketFailureNoUpgrade(t *testing.T) {
	if resp, err := httpClient.Get(hostUri); err == nil {
		if resp.StatusCode != http.StatusUpgradeRequired {
			t.Error("completed request without websocket upgrade", resp.StatusCode)
		}
	} else {
		t.Error("error during handshake", err)
	}
}

func testWebSocketFailureBadUpgrade(t *testing.T) {
	var err error
	req, err := http.NewRequest("GET", hostUri, nil)
	if err == nil {
		req.Header.Add("Upgrade", "websocket")
		req.Header.Add("Connection", "Upgrade")
		req.Header.Add("Sec-WebSocket-Protocol", protocol.Subprotocol)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			if resp.StatusCode != http.StatusBadRequest {
				t.Error("completed request without proper WebSocket upgrade")
			}
		} else {
			t.Error("error during request", err)
		}
	} else {
		t.Error("error during request", err)
	}
}

func testClientUnexpectedClose(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		sw, cw := sync.WaitGroup{}, sync.WaitGroup{}
		sw.Add(1)
		cw.Add(2)
		go func() {
			conn, _, err := dialer.Dial(websocketUri, nil)
			if err != nil {
				t.Error("error during handshake", err)
				return
			}
			t.Cleanup(func() { conn.Close() })
			c := &protocol.Connector{Client: true}
			c.Start(protocol.WebSocket{Conn: conn})
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(protocol.Subscription{MessageName: "a", Topic: "a", Id: "1"})
			expect(t, c, okOp)
			if err := conn.Close(); err != nil {
				t.Error("failed to close WebSocket in an unexpected way", err)
			}
			ctx, cancel := context.WithTimeout(c.Context(), 2*time.Second)
			t.Cleanup(cancel)
			<-ctx.Done()
			cls := c.CloseStatus()
			if cls == nil {
				t.Error("did not close")
			} else if cls.Code != protocol.StatusAbnormalClosure {
				t.Error("wrong close code; want abnormal closure, got", cls.Code, cls.Text)
			}
			sw.Done()
			cw.Done()
		}()
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
				sw.Wait()
				c.Send(protocol.Publication{Topic: "a", Payload: makePayload(t, `{"a": {"client": "2","message": "1"}}`)})
				expect(t, c, okOp)
			})
			cw.Done()
		}()
		cw.Wait()
	}
}

func testMultiClient(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		sw, cw := sync.WaitGroup{}, sync.WaitGroup{}
		sw.Add(3)
		cw.Add(3)
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
				c.Send(protocol.Subscription{MessageName: "a", Topic: "a", Id: "1"})
				expect(t, c, okOp)
				sw.Done()
				sw.Wait()
				c.Send(protocol.Publication{Topic: "b", Payload: makePayload(t, `{"a": {"client": "1", "message": "1"}}`)})
				c.Send(protocol.Publication{Topic: "c", Payload: makePayload(t, `{"a": {"client": "1", "message": "2"}}`)})
				c.Send(protocol.Publication{Topic: "b", Payload: makePayload(t, `{"a": {"client": "1", "message": "3"}}`)})
				expect(t, c, okOp, okOp, okOp,
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "2", "message": "1"}}`), Id: "1"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "2", "message": "3"}}`), Id: "1"})
			})
			cw.Done()
		}()
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
				c.Send(protocol.Subscription{MessageName: "a", Topic: "b", Id: "2"})
				expect(t, c, okOp)
				sw.Done()
				sw.Wait()
				c.Send(protocol.Publication{Topic: "a", Payload: makePayload(t, `{"a": {"client": "2", "message": "1"}}`)})
				c.Send(protocol.Publication{Topic: "c", Payload: makePayload(t, `{"a": {"client": "2", "message": "2"}}`)})
				c.Send(protocol.Publication{Topic: "a", Payload: makePayload(t, `{"a": {"client": "2", "message": "3"}}`)})
				expect(t, c, okOp, okOp, okOp,
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "1", "message": "1"}}`), Id: "2"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "1", "message": "3"}}`), Id: "2"})
			})
			cw.Done()
		}()
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
				c.Send(protocol.Subscription{MessageName: "a", Topic: "a", Id: "3"})
				expect(t, c, okOp)
				c.Send(protocol.Subscription{MessageName: "a", Topic: "b", Id: "4"})
				expect(t, c, okOp)
				c.Send(protocol.Subscription{MessageName: "a", Topic: "c", Id: "5"})
				expect(t, c, okOp)
				sw.Done()
				sw.Wait()
				expect(t, c,
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "1", "message": "1"}}`), Id: "4"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "1", "message": "2"}}`), Id: "5"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "1", "message": "3"}}`), Id: "4"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "2", "message": "1"}}`), Id: "3"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "2", "message": "2"}}`), Id: "5"},
					protocol.Message{Payload: makePayload(t, `{"a": {"client": "2", "message": "3"}}`), Id: "3"})
			})
			cw.Done()
		}()
		cw.Wait()
	}
}

func testClientUnsubscribe(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		sub, pub, unsub, done := sync.WaitGroup{}, sync.WaitGroup{}, sync.WaitGroup{}, sync.WaitGroup{}
		sub.Add(1)
		pub.Add(1)
		done.Add(2)
		unsub.Add(1)
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
				sub.Wait()
				c.Send(protocol.Publication{Topic: "d", Payload: makePayload(t, `{"a": {"1": 1}}`)})
				expect(t, c, okOp)
				pub.Done()
				unsub.Wait()
				c.Send(protocol.Publication{Topic: "d", Payload: makePayload(t, `{"a": {"2": 2}}`)})
				expect(t, c, okOp)
			})
			done.Done()
		}()
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
				expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
				c.Send(protocol.Subscription{MessageName: "a", Topic: "d", Id: "1"})
				c.Send(protocol.Subscription{MessageName: "a", Topic: "d", Id: "2"})
				expect(t, c, okOp, okOp)
				sub.Done()
				pub.Wait()
				expect(t, c, protocol.Message{Payload: makePayload(t, `{"a": {"1": 1}}`), Id: "1"},
					protocol.Message{Payload: makePayload(t, `{"a": {"1": 1}}`), Id: "2"})
				c.Send(protocol.Unsubscribe{Id: "2"})
				expect(t, c, okOp)
				unsub.Done()
				expect(t, c, protocol.Message{Payload: makePayload(t, `{"a": {"2": 2}}`), Id: "1"})
				_, err := read(c, protocol.Message{Payload: makePayload(t, `{"a": {"2": 2}}`), Id: "2"})
				if err == nil {
					t.Error("received message after unsub")
				}
			})
			done.Done()
		}()
		done.Wait()
	}
}

type badOp struct {
	raw string
}

func (bad badOp) Bytes() []byte {
	return []byte(bad.raw)
}

func testBadOperation(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(badOp{raw: "PUB _"})
			expect(t, c, protocol.ErrIllegalArgument)
			c.Send(badOp{raw: "UNSUB 0"})
			expect(t, c, protocol.ErrIllegalState)
		})
	}
}

func testIllegalTopic(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(protocol.Subscription{Topic: "a", MessageName: "bad", Id: "0"})
			expect(t, c, protocol.ErrIllegalState)
		})
	}
}

func testIllegalOperation(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectClosure(t, protocol.StatusPolicyViolation, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(badOp{raw: ">=-]"})
			expect(t, c, protocol.ErrIllegalOperation)
		}, websocketUri)
	}
}

func testBinaryMessage(t *testing.T) {
	conn, _, err := dialer.Dial(websocketUri, nil)
	if err == nil {
		err := conn.WriteMessage(websocket.TextMessage, protocol.Initialize{Versions: versions, Schema: testSchema, Verbose: &silent}.Bytes())
		if err != nil {
			t.Error("error writing message", err)
		}
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Error(err)
		}
		err = conn.WriteMessage(websocket.BinaryMessage, []byte(">=-]"))
		if err != nil {
			t.Error("error writing message", err)
		}
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, _, err = conn.ReadMessage()
		if err == nil {
			t.Error("did not receive close error")
		} else if cerr, ok := err.(*websocket.CloseError); ok {
			if cerr.Code != protocol.StatusUnsupportedData {
				t.Errorf("wrong status code; want %v, got %v", protocol.StatusUnsupportedData, cerr.Code)
			}
		} else {
			t.Error("did not receive close error")
		}
		conn.Close()
	} else {
		t.Error("error during handshake", err)
	}
}

func testClientInit(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Verbose: &silent})
			op, err := read(c, okOp)
			if err == nil {
				t.Error("received +OK message for non-verbose connection")
			}
			if op == nil {
				t.Error("no operation received")
			} else if !reflect.DeepEqual(*op, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}) {
				t.Error("did not receive info", string((*op).Bytes()))
			}
		})
		expectNormalClosure(t, func(c *protocol.Connector) {
			ser := platform.Services[serviceId]
			idInfoOp := protocol.Information{Id: s.serverId.String(), Version: versions[0], Uuids: ser.Uuids, SystemLabel: ser.SystemLabel}
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Id: serviceId})
			expect(t, c, idInfoOp, okOp)
		})
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Verbose: &silent})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel})
		})
	}
}

func testClientInitIdentifiers(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			ser := platform.Services[serviceId]
			idInfoOp := protocol.Information{Id: s.serverId.String(), Version: versions[0], Uuids: ser.Uuids, SystemLabel: ser.SystemLabel}
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Id: serviceId})
			expect(t, c, idInfoOp, okOp)
			if c := "Capability 1"; idInfoOp.Uuids.Capabilities[c] != ser.Uuids.Capabilities[c] {
				t.Error("capability uuid does not match INFO uuid")
			}
			if c := "Component 1"; idInfoOp.Uuids.Components[c] != ser.Uuids.Components[c] {
				t.Error("component uuid does not match INFO uuid")
			}
		})
	}
}

func testHandlePublication(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			payload := makePayload(t, `{"a": ["a"]}`)
			c.Send(protocol.Publication{Topic: "b", Payload: payload})
			var dat map[string]any
			err := json.Unmarshal([]byte(payload.String), &dat)
			if err != nil {
				t.Fatal(err)
			}
			wantErr := protocol.ErrInvalidMessage
			expect(t, c, wantErr)
		})
	}
}

func testSubValidation(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(protocol.Subscription{MessageName: "z", Topic: "z", Id: "1"})
			expect(t, c, protocol.ErrIllegalArgument)
		})
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			c.Send(protocol.Subscription{MessageName: ".", Topic: "z", Id: "1"})
			expect(t, c, protocol.ErrIllegalArgument)
		})
	}
}

func testFailPublish(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		expectNormalClosure(t, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			expect(t, c, protocol.Information{Id: s.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
			conn := s.Conn()
			t.Cleanup(func() {
				s.connMu.Lock()
				s.conn = conn
				s.connMu.Unlock()
			})
			s.connMu.Lock()
			s.conn = natstransport.New(&nats.Conn{})
			s.connMu.Unlock()
			c.Send(protocol.Publication{Topic: "a", Payload: makePayload(t, `{"a": {"1": 1}}`)})
			expect(t, c, protocol.ErrInternalError)
		})
	}
}

func testTopicMapping(s *Server) func(*testing.T) {
	return func(t *testing.T) {
		sub, done := sync.WaitGroup{}, sync.WaitGroup{}
		sub.Add(3)
		done.Add(3)
		payload, err := protocol.NewPayload([]byte(`{"a": {"1": 1}}`))
		if err != nil {
			t.Error(err)
		}
		wantMsg := protocol.Message{Payload: payload, Id: "0"}
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Id: serviceId})
				ser := platform.Services[serviceId]
				expect(t, c, okOp, protocol.Information{Id: s.serverId.String(), Version: versions[0], Uuids: ser.Uuids, SystemLabel: ser.SystemLabel})
				c.Send(protocol.Subscription{MessageName: "a", Topic: "MyTopic", Id: "0"})
				expect(t, c, okOp)
				sub.Done()
				sub.Wait()
				c.Send(protocol.Publication{Topic: "MyTopic", Payload: payload})
				expect(t, c, okOp, wantMsg, wantMsg, wantMsg)
			})
			done.Done()
		}()
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Id: service2})
				ser := platform.Services[service2]
				expect(t, c, okOp, protocol.Information{Id: s.serverId.String(), Version: versions[0], Uuids: ser.Uuids, SystemLabel: ser.SystemLabel})
				c.Send(protocol.Subscription{MessageName: "a", Topic: "a", Id: "0"})
				expect(t, c, okOp)
				sub.Done()
				sub.Wait()
				c.Send(protocol.Publication{Topic: "a", Payload: payload})
				expect(t, c, okOp, wantMsg, wantMsg, wantMsg)
			})
			done.Done()
		}()
		go func() {
			expectNormalClosure(t, func(c *protocol.Connector) {
				c.Send(protocol.Initialize{Versions: versions, Schema: testSchema, Id: service3})
				ser := platform.Services[service3]
				expect(t, c, okOp, protocol.Information{Id: s.serverId.String(), Version: versions[0], Uuids: ser.Uuids, SystemLabel: ser.SystemLabel})
				c.Send(protocol.Subscription{MessageName: "a", Topic: "b", Id: "0"})
				expect(t, c, okOp)
				sub.Done()
				sub.Wait()
				c.Send(protocol.Publication{Topic: "b", Payload: payload})
				expect(t, c, okOp, wantMsg, wantMsg, wantMsg)
			})
			done.Done()
		}()
		done.Wait()
	}
}

func testLiveness(httpStatus int) func(*testing.T) {
	return func(t *testing.T) {
		resp, err := httpClient.Get(hostUri + "/livez")
		if err != nil {
			t.Fatal(err)
		} else if resp.StatusCode != httpStatus {
			t.Errorf("wrong status code; want %v, got %v", httpStatus, resp.StatusCode)
		} else {
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Error(err)
			} else if len(body) != 0 {
				t.Errorf("wrong body length; want 0, got %s (len %v)", body, len(body))
			}
		}
	}
}

func TestNotReadyForConnections(t *testing.T) {
	server := Server{}
	if server.ReadyForConnections(250 * time.Millisecond) {
		t.Error("want not ready for connections")
	}
}

func TestPublicationErrors(t *testing.T) {
	startNatsServer(t)
	serverSetup()
	server := NewServer(topts)
	server.Start()
	t.Cleanup(server.Shutdown)
	waitForServer(t, server, 10*time.Second)
	info := protocol.Information{Id: server.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}
	expectNormalClosure(t, func(c *protocol.Connector) {
		c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
		expect(t, c, info, okOp)
		c.Send(protocol.Publication{Topic: "b", Payload: makePayload(t, `{}`)})
		expect(t, c, protocol.ErrInvalidMessage)
	})
	expectNormalClosure(t, func(c *protocol.Connector) {
		c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
		expect(t, c, info, okOp)
		c.Send(protocol.Publication{Topic: "b", Payload: makePayload(t, `{ "A": {}, "B": {} }`)})
		expect(t, c, protocol.ErrInvalidMessage)
	})
}

func TestServerAddress(t *testing.T) {
	startNatsServer(t)
	serverSetup()
	testServer := NewServer(topts)
	want := host + ":" + strconv.FormatUint(uint64(topts.Port), 10)
	if testServer.Addr() != want {
		t.Errorf("want %v, got %v", want, testServer.Addr())
	}
}

func TestServerIds(t *testing.T) {
	startNatsServer(t)
	serverSetup()
	testServer1 := NewServer(topts)
	serverSetup()
	testServer2 := NewServer(topts)
	if id := testServer1.Id(); id == testServer2.Id() {
		t.Error("want servers to have different ids, got", id)
	}
}

func TestServerShutdown(t *testing.T) {
	startNatsServer(t)
	serverSetup()
	testServer := NewServer(topts)
	testServer.Start()
	t.Cleanup(testServer.Shutdown)
	waitForServer(t, testServer, 10*time.Second)
	expectClosure(t, protocol.StatusGoingAway, func(c *protocol.Connector) {
		c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
		expect(t, c, protocol.Information{Id: testServer.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}, okOp)
		testServer.Shutdown()
	}, websocketUri)
	if testServer.Context().Err() == nil {
		t.Error("server not done")
	}
}

func TestHttpClientErrors(t *testing.T) {
	if _, err := httpClient.Get("https://google.com"); err == nil {
		t.Error("http GET did not error")
	}
}

func TestEmbeddedServer(t *testing.T) {
	startNatsServer(t)
	serverSetup()
	testServer1 := NewServer(topts)
	testServer1.Start()
	t.Cleanup(testServer1.Shutdown)
	waitForServer(t, testServer1, 10*time.Second)
	serverSetup()
	testServer2 := NewServer(topts)
	testServer2.Start()
	t.Cleanup(testServer2.Shutdown)
	waitForServer(t, testServer2, 10*time.Second)
	sw, cw := sync.WaitGroup{}, sync.WaitGroup{}
	sw.Add(1)
	cw.Add(2)
	go func() {
		expectClosure(t, protocol.StatusNormalClosure, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			infoOp := protocol.Information{Id: testServer1.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}
			expect(t, c, infoOp, okOp)
			c.Send(protocol.Subscription{MessageName: "a", Topic: "a", Id: "1"})
			expect(t, c, okOp)
			sw.Done()
			want := protocol.Message{Payload: makePayload(t, `{"a": {"client": "1", "message": "1"}}`), Id: "1"}
			expect(t, c, want)
			_, err := read(c, want)
			if err == nil {
				t.Error("got duplicate message", want)
			}
		}, "ws://"+testServer1.Addr())
		cw.Done()
	}()
	go func() {
		expectClosure(t, protocol.StatusNormalClosure, func(c *protocol.Connector) {
			c.Send(protocol.Initialize{Versions: versions, Schema: testSchema})
			infoOp := protocol.Information{Id: testServer2.Id().String(), Version: versions[0], Uuids: emptyService.Uuids, SystemLabel: emptyService.SystemLabel}
			expect(t, c, infoOp, okOp)
			sw.Wait()
			c.Send(protocol.Publication{Topic: "a", Payload: makePayload(t, `{"a": {"client": "1", "message": "1"}}`)})
			expect(t, c, okOp)
		}, "ws://"+testServer2.Addr())
		cw.Done()
	}()
	cw.Wait()
}

func TestNatsUrlFlag(t *testing.T) {
	opts := &server.Options{
		Port: 50501,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	if !ns.ReadyForConnections(4 * time.Second) {
		t.Fatal("failed to ready nats server")
	}
	serverSetup()
	topts := *topts
	topts.Address = host + ":50501"
	s := NewServer(&topts)
	s.Start()
	t.Cleanup(s.Shutdown)
	waitForServer(t, s, 10*time.Second)
}

func TestInitNoServices(t *testing.T) {
	opts := Options{Jsons: topts.Jsons}
	opts.fill()
	if opts.Address == "" || opts.Platform == nil || opts.Platform.System != defaultSystem || opts.Platform.SystemLabel != "" {
		t.Error("options did not fill")
	}
	server := Server{options: &opts}
	got, perr := server.findService(protocol.Initialize{Versions: versions, Schema: testSchema, Id: serviceId})
	if perr != nil {
		t.Fatal(perr)
	}
	wantService := protocol.Uuid5(opts.Platform.System, serviceId)
	if got.Uuids.Service != wantService {
		t.Errorf("wrong service; want %v, got %v", wantService, got.Uuids.Service)
	}
	if got.Uuids.System != opts.Platform.System {
		t.Errorf("wrong system; want %v, got %v", opts.Platform.System, got.Uuids.System)
	}
}
