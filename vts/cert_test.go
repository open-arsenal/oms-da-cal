package vts

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport/natstransport"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

type VerboseType int

const (
	Verbose VerboseType = iota
	NotVerbose
	VerboseImplicit
)

const (
	Subprotocol  = "owp"
	Version      = "1.0"
	Schema       = "002.3"
	serviceId    = "LA-CAL VTS"
	natsPort     = 4441
	natsUrl      = "nats://localhost:4441"
	opTimeout    = 2 * time.Second
	host         = "localhost"
	dacalPort    = 9001
	dacalPortStr = "9001"
	address      = host + ":" + dacalPortStr
	wsUri        = "ws://" + address
	httpUrl      = "http://" + address
	schText      = `{
		"$schema": "http://json-schema.org/draft-07/schema",
		"properties": {
			"ServiceStatus": {
				"type": "object"
			}
		},
		"required": [ "ServiceStatus" ],
		"additionalProperties": false
	}`
)

var (
	dialer = websocket.Dialer{
		Subprotocols:     []string{Subprotocol},
		HandshakeTimeout: 5 * time.Second,
	}
	subsystem = protocol.Uuid5(protocol.NilUuid, "subsystem")
	topts     = dacal.Options{
		Port:    dacalPort,
		Address: natsUrl,
		Jsons:   map[string]*jsonschema.Schema{Schema: jsonschema.MustCompileString("", schText)},
		Platform: &dacal.Platform{
			Services: map[string]dacal.Service{
				serviceId: {
					Uuids: protocol.Identifiers{
						System:       protocol.Uuid5(protocol.NilUuid, "system"),
						Service:      protocol.Uuid5(protocol.NilUuid, "service"),
						Subsystem:    &subsystem,
						Capabilities: map[string]protocol.Uuid{"": protocol.Uuid5(protocol.NilUuid, "capabilities")},
						Components:   map[string]protocol.Uuid{"": protocol.Uuid5(protocol.NilUuid, "components")},
					},
				},
			},
			Topics: map[string]dacal.Topic{
				"ServiceStatus0":  {Topic: "ServiceStatus0", Message: "ServiceStatus"},
				"ServiceStatus1":  {Topic: "ServiceStatus1", Message: "ServiceStatus"},
				"ServiceStatus2":  {Topic: "ServiceStatus2", Message: "ServiceStatus"},
				"ServiceStatus3":  {Topic: "ServiceStatus3", Message: "ServiceStatus"},
				"ServiceStatus4":  {Topic: "ServiceStatus4", Message: "ServiceStatus"},
				"ServiceStatus5":  {Topic: "ServiceStatus5", Message: "ServiceStatus"},
				"ServiceStatus6":  {Topic: "ServiceStatus6", Message: "ServiceStatus"},
				"ServiceStatus7":  {Topic: "ServiceStatus7", Message: "ServiceStatus"},
				"ServiceStatus8":  {Topic: "ServiceStatus8", Message: "ServiceStatus"},
				"ServiceStatus9":  {Topic: "ServiceStatus9", Message: "ServiceStatus"},
				"ServiceStatus10": {Topic: "ServiceStatus10", Message: "ServiceStatus"},
				"ServiceStatus11": {Topic: "ServiceStatus11", Message: "ServiceStatus"},
				"ServiceStatus12": {Topic: "ServiceStatus12", Message: "ServiceStatus"},
				"ServiceStatus13": {Topic: "ServiceStatus13", Message: "ServiceStatus"},
				"ServiceStatus14": {Topic: "ServiceStatus14", Message: "ServiceStatus"},
				"az-AZ_0.91":      {Topic: "az-AZ_0.91", Message: "ServiceStatus"},
				"az-AZ_0.92":      {Topic: "az-AZ_0.92", Message: "ServiceStatus"},
				"az-AZ_0.93":      {Topic: "az-AZ_0.93", Message: "ServiceStatus"},
				"az-AZ_0.94":      {Topic: "az-AZ_0.94", Message: "ServiceStatus"},
				"az-AZ_0.95":      {Topic: "az-AZ_0.95", Message: "ServiceStatus"},
				"az-AZ_0.96":      {Topic: "az-AZ_0.96", Message: "ServiceStatus"},
				"az-AZ_0.97":      {Topic: "az-AZ_0.97", Message: "ServiceStatus"},
				"az-AZ_0.98":      {Topic: "az-AZ_0.98", Message: "ServiceStatus"},
				"az-AZ_0.99":      {Topic: "az-AZ_0.99", Message: "ServiceStatus"},
				"az-AZ_0.910":     {Topic: "az-AZ_0.910", Message: "ServiceStatus"},
				"az-AZ_0.911":     {Topic: "az-AZ_0.911", Message: "ServiceStatus"},
				"az-AZ_0.912":     {Topic: "az-AZ_0.912", Message: "ServiceStatus"},
				"az-AZ_0.913":     {Topic: "az-AZ_0.913", Message: "ServiceStatus"},
			},
		},
		Dialer: natstransport.Connect,
	}
	uuidPattern = regexp.MustCompile("^[A-Fa-f0-9]{8}(-[A-Fa-f0-9]{4}){3}-[A-Fa-f0-9]{12}$")
	// TODO: expand to full OMS Message Set
	msgFormat = `{"%s":{"SecurityInformation":{"Classification":"U","OwnerProducer":[{"GovernmentIdentifier":"USA"}]},"MessageHeader":{"SystemID":{"UUID":"39ffb5f5-5f86-5f60-8c3f-d219eca16460"},"Timestamp":"2023-05-01T18:39:58.0489508Z","SchemaVersion":"002.1","Mode":"SIMULATION","ServiceID":{"UUID":"c2ac737c-07b1-565f-9d16-6ad039cc8998","DescriptiveLabel":"statuscope"}},"MessageData":{"ServiceID":{"UUID":"c2ac737c-07b1-565f-9d16-6ad039cc8998"},"TimeUp":"PT30.20192100S","Status":"NORMAL"}}%s}`
	validMsg  = fmt.Sprintf(msgFormat, "ServiceStatus", "")
)

func startNatsServer(t *testing.T) {
	t.Helper()
	const retry = 3
	for i := 0; i < retry; i++ {
		const connectTimeout = 10 * time.Second
		nopts := &server.Options{Port: natsPort}
		ns, _ := server.NewServer(nopts)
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
	t.Fatal("nats server not ready")
}

func waitForServer(t *testing.T, d time.Duration) {
	t.Helper()
	stop := time.Now().Add(d)
	for time.Now().Before(stop) {
		conn, resp, err := dialer.Dial(wsUri, nil)
		if err == nil {
			conn.Close()
			if resp.StatusCode == http.StatusSwitchingProtocols {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("server failed to ready")
}

func doUpgradeRequest(t *testing.T, override map[string][]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest("GET", httpUrl, nil)
	if err != nil {
		t.Fatal(err)
	}
	u, ok := override["Upgrade"]
	if !ok {
		u = []string{"websocket"}
	}
	req.Header["Upgrade"] = u
	c, ok := override["Connection"]
	if !ok {
		c = []string{"Upgrade"}
	}
	req.Header["Connection"] = c
	k, ok := override["Sec-Websocket-Key"]
	if !ok {
		k = []string{"dGhlIHNhbXBsZSBub25jZQ=="}
	}
	req.Header["Sec-WebSocket-Key"] = k
	v, ok := override["Sec-Websocket-Version"]
	if !ok {
		v = []string{"13"}
	}
	req.Header["Sec-Websocket-Version"] = v
	s, ok := override["Sec-Websocket-Protocol"]
	if !ok {
		s = []string{Subprotocol}
	}
	req.Header["Sec-Websocket-Protocol"] = s
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func dial(t *testing.T) *websocket.Conn {
	t.Helper()
	conn, resp, err := dialer.Dial(wsUri, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err == nil && resp.StatusCode != http.StatusSwitchingProtocols {
		t.Errorf("wrong http status; want %v, got %v", http.StatusSwitchingProtocols, resp.StatusCode)
	}
	return conn
}

func connect(t *testing.T) *websocket.Conn {
	t.Helper()
	conn := dial(t)
	Init(t, conn, Version, Schema, VerboseImplicit, serviceId)
	info(t, conn, VerboseImplicit)
	return conn
}

func readMessage(t *testing.T, conn *websocket.Conn) string {
	t.Helper()
	err := conn.SetReadDeadline(time.Now().Add(opTimeout))
	if err != nil {
		t.Fatal(err)
	}
	typ, b, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	} else if typ != websocket.TextMessage {
		t.Errorf(`not a text message "%s"`, b)
	}
	return string(b)
}

func writeMessage(t *testing.T, conn *websocket.Conn, message string) {
	t.Helper()
	conn.SetWriteDeadline(time.Now().Add(opTimeout))
	err := conn.WriteMessage(websocket.TextMessage, []byte(message))
	if err != nil {
		t.Fatal(err)
	}
}

func Init(t *testing.T, conn *websocket.Conn, version, schema string, verbose VerboseType, id string) {
	t.Helper()
	var v string
	switch verbose {
	case NotVerbose:
		v = ` "verbose": false,`
	case Verbose:
		v = ` "verbose": true,`
	}
	writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s",%s "service_id": "%s" }`, version, schema, v, id))
}

func ok(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	for {
		op := readMessage(t, conn)
		if op == "+OK" {
			return
		} else if !strings.HasPrefix(op, "INFO") && !strings.HasPrefix(op, "MSG") {
			t.Error("want +OK operation, got", op)
			return
		}
	}
}

func err(t *testing.T, conn *websocket.Conn, errorMessage string) {
	t.Helper()
	op := readMessage(t, conn)
	if !strings.HasPrefix(op, "-ERR "+errorMessage) {
		t.Errorf("want -ERR operation with message %v, got %v", errorMessage, op)
	}
}

func info(t *testing.T, conn *websocket.Conn, verbose VerboseType) (m map[string]any) {
	t.Helper()
	if verbose != NotVerbose {
		op := readMessage(t, conn)
		if op != "+OK" {
			t.Error("want +OK operation, got", op)
		}
	}
	op := readMessage(t, conn)
	m = map[string]any{}
	if strings.HasPrefix(op, "INFO") {
		err := json.Unmarshal([]byte(op[5:]), &m)
		if err != nil {
			t.Error(err)
		}
	} else {
		t.Error("want INFO operation, got", op)
	}
	return
}

func msg(t *testing.T, conn *websocket.Conn, id string) string {
	t.Helper()
	for {
		op := readMessage(t, conn)
		if strings.HasPrefix(op, "MSG "+id) {
			return op[strings.IndexRune(op, '{'):]
		} else if !strings.HasPrefix(op, "INFO") {
			t.Error("unexpected message", op)
			return ""
		}
	}
}

func timeout(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	err := conn.SetReadDeadline(time.Now().Add(opTimeout))
	if err != nil {
		t.Fatal(err)
	}
	_, b, err := conn.ReadMessage()
	if os.IsTimeout(err) {
		return
	} else if err != nil {
		t.Error(err)
	} else {
		t.Error("want timeout, got", string(b))
	}
}

var topicId atomic.Int64

func uniqueTopic(s string) string {
	return s + strconv.FormatInt(topicId.Add(1), 10)
}

func closed(t *testing.T, conn *websocket.Conn) (status int) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Error("websocket connection not closed")
		}
		err := conn.WriteControl(websocket.PingMessage, []byte{}, deadline)
		if err != nil {
			if !errors.Is(err, websocket.ErrCloseSent) {
				t.Error(err)
			}
			break
		}
		conn.SetReadDeadline(deadline)
		_, _, err = conn.ReadMessage()
		if err != nil {
			if cerr, ok := err.(*websocket.CloseError); ok {
				return cerr.Code
			}
			break
		}
	}
	return 1006 // Abnormal Closure
}

func TestCerts(t *testing.T) {
	startNatsServer(t)
	testServer := dacal.NewServer(&topts)
	testServer.Start()
	t.Cleanup(testServer.Shutdown)
	waitForServer(t, 10*time.Second)
	t.Run("CERT LACAL-000001 [An LA-CAL shall implement at least one protocol in Table 5.0-1, Protocols.]", func(t *testing.T) {
		t.Run("CERT LACAL-000002 [An LA-CAL that supports the WebSocket Protocol shall implement the Server-Side Requirements as defined in RFC 6455.]", testCert000002)
		t.Run("CERT LACAL-000003 [An LA-CAL that supports the WebSocket Protocol shall set the Sec-WebSocket-Protocol header field to one of the subprotocols defined in Table 5.1-1, Subprotocols, when sending the server's opening handshake.]", testCert000003)
		t.Run(`CERT LACAL-000004 [An LA-CAL that supports the WebSocket Protocol shall stop processing the client's opening handshake and return an HTTP response with status "400 Bad Request" if the client's opening handshake does not set the Sec-WebSocket-Protocol]`, testCert000004)
		t.Run("CERT LACAL-000005 [An LA-CAL that supports the WebSocket Protocol shall implement at least one subprotocol in Table 5.1-1, Subprotocols.]", func(t *testing.T) {
			t.Run("CERT LACAL-000006 [An LA-CAL that supports the OMS WebSocket Protocol shall enforce that CAL Message Formats for OWP subprotocol operations conform to formats as defined in Table 5.1.1.1-1, OWP CAL Message Formats.]", testCert000006)
			t.Run("CERT LACAL-000007 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol INIT operation.]", testCert000007)
			t.Run("CERT LACAL-000008 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol PUB operation.]", testCert000008)
			t.Run("CERT LACAL-000009 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol SUB operation.]", testCert000009)
			t.Run("CERT LACAL-000010 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol UNSUB operation.]", testCert000010)
			t.Run("CERT LACAL-000011 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol INFO operation.]", testCert000011)
			t.Run("CERT LACAL-000012 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol MSG operation.]", testCert000012)
			t.Run("CERT LACAL-000013 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol +OK operation.]", testCert000013)
			t.Run("CERT LACAL-000014 [An LA-CAL that supports the OMS WebSocket Protocol shall implement the OWP subprotocol -ERR operation.]", testCert000014)
		})
	})
}

func testCert000002(t *testing.T) {
	t.Parallel()
	okRequest := func(resp *http.Response) {
		t.Helper()
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Error("did not upgrade request")
		}
	}
	badRequest := func(resp *http.Response) {
		t.Helper()
		if resp.StatusCode < http.StatusBadRequest || resp.StatusCode >= http.StatusInternalServerError {
			t.Error("did not stop processing the client's handshake and return an HTTP response with an appropriate error code (such as 400 Bad Request)", resp.StatusCode)
		}
	}
	t.Run("A CAL Server must require that the Sec-WebSocket-Protocol header field is present in the client's opening handshake", func(t *testing.T) {
		badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Protocol": nil}))
		okRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Protocol": {Subprotocol}}))
	})
	t.Run("Other header fields will be handled as described by the aforementioned section.", func(t *testing.T) {
		t.Run("4.2.1. Reading the Client's Opening Handshake", func(t *testing.T) {
			t.Run("A |Host| header field containing the server's authority.", func(t *testing.T) {
				sendHttp := func(t *testing.T, httpVer, host, upgrade, connection, wsVer, key, subprotocol string) string {
					t.Helper()
					conn, err := net.Dial("tcp", address)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { conn.Close() })
					if host != "" {
						host = "\r\nHost: " + host
					}
					if upgrade != "" {
						upgrade = "\r\nUpgrade: " + upgrade
					}
					if connection != "" {
						connection = "\r\nConnection: " + connection
					}
					if wsVer != "" {
						wsVer = "\r\nSec-WebSocket-Version: " + wsVer
					}
					if key != "" {
						key = "\r\nSec-WebSocket-Key: " + key
					}
					if subprotocol != "" {
						subprotocol = "\r\nSec-WebSocket-Protocol: " + subprotocol
					}
					fmt.Fprintf(conn, "GET / HTTP/%s%s%s%s%s%s%s\r\n\r\n", httpVer, host, upgrade, connection, wsVer, key, subprotocol)
					s, err := bufio.NewReader(conn).ReadString('\r')
					if err != nil {
						t.Fatal(err)
					}
					return strings.TrimSuffix(s, "\r")
				}
				okHttpRequest := func(host string) int {
					t.Helper()
					resp := sendHttp(t, "1.1", host, "websocket", "Upgrade", "13", "dGhlIHNhbXBsZSBub25jZQ==", Subprotocol)
					if ver := resp[:8]; ver != "HTTP/1.1" {
						t.Error("wrong http version; want `HTTP/1.1`, got", ver)
					}
					status, err := strconv.Atoi(resp[9:12])
					if err != nil {
						t.Error(err)
						return 0
					}
					return status
				}
				if status := okHttpRequest(""); status < http.StatusBadRequest || status >= http.StatusInternalServerError {
					t.Error("wrong status code; want 4xx, got", status)
				}
				if status := okHttpRequest("localhost:80"); status != http.StatusSwitchingProtocols {
					t.Error("wrong status code; want 101, got", status)
				}
			})
			t.Run(`An |Upgrade| header field containing the value "websocket", treated as an ASCII case-insensitive value.`, func(t *testing.T) {
				badRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": nil}))
				badRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": {"websocke"}}))
				badRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": {"Websockets"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": {"websocket"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": {"Websocket"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": {"WEBSOCKET"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Upgrade": {"wEbSoCkEt"}}))
			})
			t.Run(`A |Connection| header field that includes the token "Upgrade", treated as an ASCII case-insensitive value.`, func(t *testing.T) {
				badRequest(doUpgradeRequest(t, map[string][]string{"Connection": nil}))
				badRequest(doUpgradeRequest(t, map[string][]string{"Connection": {"upgrad"}}))
				badRequest(doUpgradeRequest(t, map[string][]string{"Connection": {"Upgrader"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Connection": {"upgrade"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Connection": {"Upgrade"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Connection": {"UPGRADE"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Connection": {"uPgRaDe"}}))
			})
			t.Run("A |Sec-WebSocket-Key| header field with a base64-encoded (see Section 4 of [RFC4648]) value that, when decoded, is 16 bytes in length.", func(t *testing.T) {
				badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Key": nil}))
				// TODO: Remove gorilla websocket package
				// TODO: badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Key": {base64.StdEncoding.EncodeToString([]byte{0x01, 0x02, 0x03, 0x04})}}))
				// TODO: badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Key": {base64.StdEncoding.EncodeToString([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11})}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Key": {base64.StdEncoding.EncodeToString([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10})}}))
			})
			t.Run("A |Sec-WebSocket-Version| header field, with a value of 13.", func(t *testing.T) {
				badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Version": nil}))
				badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Version": {"12"}}))
				badRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Version": {"131"}}))
				okRequest(doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Version": {"13"}}))
			})
		})
		t.Run("4.2.2. Sending the Server's Opening Handshake", func(t *testing.T) {
			resp := doUpgradeRequest(t, nil)
			t.Run("If the server chooses to accept the incoming connection, it MUST reply with a valid HTTP response indicating the following.", func(t *testing.T) {
				if resp.StatusCode < http.StatusBadRequest || resp.StatusCode >= http.StatusInternalServerError {
					t.Run(`A Status-Line with a 101 response code as per RFC 2616. Such a response could look like "HTTP/1.1 101 Switching Protocols".`, func(t *testing.T) {
						if resp.StatusCode != http.StatusSwitchingProtocols {
							t.Error("wrong status response code; want 101, got", resp.StatusCode)
						}
					})
					t.Run(`An |Upgrade| header field with value "websocket" as per RFC 2616.`, func(t *testing.T) {
						u, ok := resp.Header["Upgrade"]
						if !ok || len(u) != 1 || u[0] != "websocket" {
							t.Error("wrong upgrade header field; want `websocket`, got", u)
						}
					})
					t.Run(`A |Connection| header field with value "Upgrade".`, func(t *testing.T) {
						c, ok := resp.Header["Connection"]
						if !ok || len(c) != 1 || c[0] != "Upgrade" {
							t.Error("wrong connection header field; want `Upgrade`, got", c)
						}
					})
					t.Run("A |Sec-WebSocket-Accept| header field.", func(t *testing.T) {
						a, ok := resp.Header["Sec-Websocket-Accept"]
						want := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
						if !ok || len(a) != 1 || a[0] != want {
							t.Errorf("wrong Sec-WebSocket-Accept header field; want `%s`, got %v", want, a)
						}
					})
				}
			})
		})
	})
}

func testCert000003(t *testing.T) {
	t.Parallel()
	dial := func(subprotocols []string) {
		resp := doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Protocol": subprotocols})
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Errorf("wrong http status for subprotocols %v; want %v, got %v", subprotocols, http.StatusSwitchingProtocols, resp.StatusCode)
		}
		if u := resp.Header["Upgrade"]; len(u) != 1 || u[0] != "websocket" {
			t.Error("wrong Upgrade header; want websocket, got", u)
		}
		if c := resp.Header["Connection"]; len(c) != 1 || c[0] != "Upgrade" {
			t.Error("wrong Connection header; want Upgrade, got", c)
		}
		if a := resp.Header["Sec-Websocket-Accept"]; len(a) != 1 || a[0] != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
			t.Error("wrong Sec-WebSocket-Accept header; want s3pPLMBiTxaQ9kYGzzhZRbK+xOo=, got", a)
		}
		if p := resp.Header["Sec-Websocket-Protocol"]; len(p) != 1 || p[0] != Subprotocol {
			t.Errorf("wrong Sec-WebSocket-Protocol header; want %v, got %v", Subprotocol, p)
		}
	}
	dial([]string{Subprotocol})
	dial([]string{Subprotocol, "_"})
	dial([]string{"00", Subprotocol, "_"})
	dial([]string{"00", "_", Subprotocol})
}

func testCert000004(t *testing.T) {
	t.Parallel()
	dial := func(subprotocols []string) {
		resp := doUpgradeRequest(t, map[string][]string{"Sec-Websocket-Protocol": subprotocols})
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("wrong http status for subprotocols %v; want %v, got %v", subprotocols, http.StatusBadRequest, resp.StatusCode)
		}
	}
	dial([]string{})
	dial([]string{"OWP"})
	dial([]string{"OWP", "_owp_"})
}

func testCert000006(t *testing.T) {
	t.Parallel()
	conn := connect(t)
	writeError := func(message string) {
		writeMessage(t, conn, message)
		err(t, conn, "Invalid-Message")
	}
	t.Run("Invalid JSON", func(t *testing.T) {
		writeError(`PUB 0 { "hello": 1234.0`)
	})
	t.Run("JSON null", func(t *testing.T) {
		writeError(`PUB 0 null`)
	})
	t.Run("JSON true", func(t *testing.T) {
		writeError(`PUB 0 true`)
	})
	t.Run("JSON false", func(t *testing.T) {
		writeError(`PUB 0 false`)
	})
	t.Run("JSON string", func(t *testing.T) {
		writeError(`PUB 0 "hello"`)
	})
	t.Run("JSON number", func(t *testing.T) {
		writeError(`PUB 0 1.3e4`)
	})
	// TODO: expand to full OMS Message Set
	topic := uniqueTopic("ServiceStatus")
	writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
	ok(t, conn)
	writeMessage(t, conn, "PUB "+topic+" "+validMsg)
	ok(t, conn)
	msg(t, conn, "0")
	t.Run("It is an object with exactly one member.", func(t *testing.T) {
		writeError("PUB 0 {}")
		writeError("PUB 0 " + fmt.Sprintf(msgFormat, "ServiceStatus", `,"Another":"Key"`))
	})
	t.Run(`If {target namespace} is https://www.vdl.afrl.af.mil/programs/oam, then "{name}". Otherwise "{{target namespace}}{name}".`, func(t *testing.T) {
		writeError("PUB 0 " + fmt.Sprintf(msgFormat, "{https://www.vdl.afrl.af.mil/programs/oam}ServiceStatus", ""))
		writeError("PUB 0 " + fmt.Sprintf(msgFormat, "ServiceStatusMT", ""))
	})
	timeout(t, conn)
}

func testCert000007(t *testing.T) {
	t.Parallel()
	t.Run("Syntax", func(t *testing.T) {
		t.Run("Verbose Implicit", func(t *testing.T) {
			t.Parallel()
			conn := dial(t)
			Init(t, conn, Version, Schema, VerboseImplicit, serviceId)
			info(t, conn, VerboseImplicit)
		})
		t.Run("Verbose", func(t *testing.T) {
			t.Parallel()
			conn := dial(t)
			Init(t, conn, Version, Schema, Verbose, serviceId)
			info(t, conn, Verbose)
		})
		t.Run("Not Verbose", func(t *testing.T) {
			t.Parallel()
			conn := dial(t)
			Init(t, conn, Version, Schema, NotVerbose, serviceId)
			info(t, conn, NotVerbose)
		})
	})
	t.Run("Errors", func(t *testing.T) {
		initError := func(t *testing.T, errorMessage string, fn func(*websocket.Conn)) {
			t.Helper()
			t.Parallel()
			conn := dial(t)
			fn(conn)
			err(t, conn, errorMessage)
			closed(t, conn)
		}
		t.Run("Illegal-Argument: If the protocol operation contains the wrong number of fields", func(t *testing.T) {
			initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
				writeMessage(t, conn, "INIT")
			})
		})
		t.Run("Illegal-Argument: If the first field is not a valid JSON text", func(t *testing.T) {
			t.Run("JSON null", func(t *testing.T) {
				initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
					writeMessage(t, conn, "INIT null")
				})
			})
			t.Run("JSON number", func(t *testing.T) {
				initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
					writeMessage(t, conn, "INIT 0.0")
				})
			})
			t.Run("JSON array", func(t *testing.T) {
				initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
					writeMessage(t, conn, "INIT [{}]")
				})
			})
			t.Run("JSON true", func(t *testing.T) {
				initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
					writeMessage(t, conn, "INIT true")
				})
			})
			t.Run("JSON false", func(t *testing.T) {
				initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
					writeMessage(t, conn, "INIT false")
				})
			})
			t.Run("JSON object", func(t *testing.T) {
				t.Run("empty", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, "INIT {}")
					})
				})
				t.Run("no service_id", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s" }`, Version, Schema))
					})
				})
				t.Run("no versions", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "schema": "%s", "service_id": "%s" }`, Schema, serviceId))
					})
				})
				t.Run("no schema", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "service_id": "%s" }`, Version, serviceId))
					})
				})
				t.Run("versions not array of strings", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": [%s], "schema": "%s", "service_id": "%s" }`, Version, Schema, serviceId))
					})
				})
				t.Run("null verbose", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s", "verbose": null, "service_id": "%s" }`, Version, Schema, serviceId))
					})
				})
				t.Run("string verbose", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s", "verbose": "true", "service_id": "%s" }`, Version, Schema, serviceId))
					})
				})
				t.Run("number verbose", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s", "verbose": 0, "service_id": "%s" }`, Version, Schema, serviceId))
					})
				})
				t.Run("array verbose", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s", "verbose": [true], "service_id": "%s" }`, Version, Schema, serviceId))
					})
				})
				t.Run("object verbose", func(t *testing.T) {
					initError(t, "Illegal-Argument", func(conn *websocket.Conn) {
						writeMessage(t, conn, fmt.Sprintf(`INIT { "versions": ["%s"], "schema": "%s", "verbose": {}, "service_id": "%s" }`, Version, Schema, serviceId))
					})
				})
			})
		})
		t.Run("Illegal-State: If this operation is sent more than once or is not the first operation", func(t *testing.T) {
			t.Run("Send INIT more than once", func(t *testing.T) {
				initError(t, "Illegal-State", func(conn *websocket.Conn) {
					Init(t, conn, Version, Schema, VerboseImplicit, serviceId)
					info(t, conn, VerboseImplicit)
					Init(t, conn, Version, Schema, VerboseImplicit, serviceId)
				})
			})
			t.Run("Send PUB first", func(t *testing.T) {
				initError(t, "Illegal-State", func(conn *websocket.Conn) {
					writeMessage(t, conn, `PUB ServiceStatus {"ServiceStatus":{}}`)
				})
			})
			t.Run("Send SUB first", func(t *testing.T) {
				initError(t, "Illegal-State", func(conn *websocket.Conn) {
					writeMessage(t, conn, "SUB 0 ServiceStatus ServiceStatus")
				})
			})
			t.Run("Send UNSUB first", func(t *testing.T) {
				initError(t, "Illegal-State", func(conn *websocket.Conn) {
					writeMessage(t, conn, "UNSUB 0")
				})
			})
		})
		t.Run("Unsupported-Version: If none of the client requested subprotocol versions are supported by the server", func(t *testing.T) {
			initError(t, "Unsupported-Version", func(conn *websocket.Conn) {
				Init(t, conn, "Unsupported Version", Schema, VerboseImplicit, serviceId)
			})
		})
		t.Run("Unsupported-Schema: If the client requested schema version is not supported by the server", func(t *testing.T) {
			initError(t, "Unsupported-Schema", func(conn *websocket.Conn) {
				Init(t, conn, Version, "Unsupported Schema", VerboseImplicit, serviceId)
			})
		})
		t.Run("Unsupported-Service: If the client requested Service Identifier is not supported by the server", func(t *testing.T) {
			initError(t, "Unsupported-Service", func(conn *websocket.Conn) {
				Init(t, conn, Version, Schema, VerboseImplicit, "Unsupported Service")
			})
		})
	})
}

func testCert000008(t *testing.T) {
	t.Parallel()
	t.Run("Syntax", func(t *testing.T) {
		conn := connect(t)
		topic := uniqueTopic("az-AZ_0.9")
		writeMessage(t, conn, "PUB "+topic+" "+validMsg)
		ok(t, conn)
	})
	t.Run("A valid message is delivered to all clients subscribed to the topic, otherwise the publication is dropped.", func(t *testing.T) {
		t.Run("Message delivered", func(t *testing.T) {
			conn, client1, client2 := connect(t), connect(t), connect(t)
			topic := uniqueTopic("ServiceStatus")
			writeMessage(t, client1, "SUB c1 ServiceStatus "+topic)
			ok(t, client1)
			writeMessage(t, client2, "SUB c2 ServiceStatus "+topic)
			ok(t, client2)
			writeMessage(t, conn, "PUB "+topic+" "+validMsg)
			ok(t, conn)
			msg(t, client1, "c1")
			msg(t, client2, "c2")
		})
		t.Run("Message dropped", func(t *testing.T) {
			conn, client := connect(t), connect(t)
			topic := uniqueTopic("ServiceStatus")
			writeMessage(t, conn, "PUB "+topic+" "+validMsg)
			ok(t, conn)
			writeMessage(t, client, "SUB c1 ServiceStatus "+topic)
			ok(t, client)
			timeout(t, client)
		})
	})
	t.Run("Error", func(t *testing.T) {
		pubError := func(errorMessage string, op string) {
			t.Helper()
			conn := connect(t)
			writeMessage(t, conn, op)
			err(t, conn, errorMessage)
		}
		t.Run("Illegal-Argument: If the protocol operation contains the wrong number of fields", func(t *testing.T) {
			pubError("Illegal-Argument", `PUB az-AZ_0.9`)
		})
		t.Run("Illegal-Argument: If topic does not match the given regular expression", func(t *testing.T) {
			pubError("Illegal-Argument", "PUB @ "+validMsg)
		})
		t.Run("Illegal-State: If topic is not an allowed topic name", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "PUB BadTopic "+validMsg)
			resp := readMessage(t, conn)
			if !strings.HasPrefix(resp, "+OK") && !strings.HasPrefix(resp, "-ERR Illegal-State") {
				t.Errorf("want `+OK` or `-ERR Illegal-State`, got \"%s\"", resp)
			}
		})
		t.Run("Invalid-Message: If message does not conform to a format in Table 5.1.1.1-1, OWP CAL Message Formats", testCert000006)
	})
}

func testCert000009(t *testing.T) {
	t.Parallel()
	t.Run("Syntax", func(t *testing.T) {
		conn := connect(t)
		topic := uniqueTopic("az-AZ_0.9")
		writeMessage(t, conn, "SUB az-AZ_0.9 ServiceStatus "+topic+" az-AZ_0.9")
		ok(t, conn)
	})
	t.Run("Any published message matching those fields will be delivered.", func(t *testing.T) {
		conn := connect(t)
		topic := uniqueTopic("ServiceStatus")
		writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
		ok(t, conn)
		writeMessage(t, conn, "PUB "+topic+" "+validMsg)
		ok(t, conn)
		msg(t, conn, "0")
	})
	t.Run("When a subscription group is declared, messages are selectively delivered to exactly one group member.", func(t *testing.T) {
		count := atomic.Int64{}
		sub, pub, end := sync.WaitGroup{}, sync.WaitGroup{}, sync.WaitGroup{}
		pub.Add(1)
		sub.Add(2)
		end.Add(2)
		topic := uniqueTopic("ServiceStatus")
		go func() {
			conn := connect(t)
			writeMessage(t, conn, "SUB 0 ServiceStatus "+topic+" group")
			ok(t, conn)
			sub.Done()
			pub.Wait()
			conn.SetReadDeadline(time.Now().Add(opTimeout))
			typ, msg, err := conn.ReadMessage()
			if err == nil && typ == websocket.TextMessage && strings.HasPrefix(string(msg), "MSG 0") {
				count.Add(1)
			}
			end.Done()
		}()
		go func() {
			conn := connect(t)
			writeMessage(t, conn, "SUB 0 ServiceStatus "+topic+" group")
			ok(t, conn)
			sub.Done()
			pub.Wait()
			conn.SetReadDeadline(time.Now().Add(opTimeout))
			typ, msg, err := conn.ReadMessage()
			if err == nil && typ == websocket.TextMessage && strings.HasPrefix(string(msg), "MSG 0") {
				count.Add(1)
			}
			end.Done()
		}()
		sub.Wait()
		conn := connect(t)
		writeMessage(t, conn, "PUB "+topic+" "+validMsg)
		ok(t, conn)
		pub.Done()
		end.Wait()
		if count.Load() != 1 {
			t.Error("want 1 message received, got", count.Load())
		}
	})
	t.Run("Errors", func(t *testing.T) {
		subError := func(errorMessage string, op string) {
			t.Helper()
			conn := connect(t)
			writeMessage(t, conn, op)
			err(t, conn, errorMessage)
		}
		t.Run("Illegal-Argument: If subscription id does not match the given regular expression", func(t *testing.T) {
			subError("Illegal-Argument", "SUB @ ServiceStatus az-AZ_0.9 az-AZ_0.9")
		})
		t.Run("Illegal-Argument: If message name is not the {target namespace} and {name} of a global {element}", func(t *testing.T) {
			subError("Illegal-Argument", "SUB az-AZ_0.9 ServiceStatusMT az-AZ_0.9 az-AZ_0.9")
			subError("Illegal-Argument", "SUB az-AZ_0.9 {http://example.com}ServiceStatus az-AZ_0.9 az-AZ_0.9")
		})
		t.Run("Illegal-Argument: If topic does not match the given regular expression", func(t *testing.T) {
			subError("Illegal-Argument", "SUB az-AZ_0.9 ServiceStatus @ az-AZ_0.9")
		})
		t.Run("Illegal-Argument: If group does not match the given regular expression", func(t *testing.T) {
			subError("Illegal-Argument", "SUB az-AZ_0.9 ServiceStatus az-AZ_0.9 @")
		})
		t.Run("Illegal-State: If subscription id is already in use", func(t *testing.T) {
			conn := connect(t)
			topic := uniqueTopic("az-AZ_0.9")
			writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
			ok(t, conn)
			writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
			err(t, conn, "Illegal-State")
		})
		t.Run("Illegal-State: If topic is not an allowed topic name", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "SUB 0 ServiceStatus BadTopic")
			resp := readMessage(t, conn)
			if !strings.HasPrefix(resp, "+OK") && !strings.HasPrefix(resp, "-ERR Illegal-State") {
				t.Errorf("want `+OK` or `-ERR Illegal-State`, got \"%s\"", resp)
			}
		})
	})
}

func testCert000010(t *testing.T) {
	t.Parallel()
	t.Run("A client will no longer receive such messages unless a new subscription is made.", func(t *testing.T) {
		conn := connect(t)
		topic := uniqueTopic("ServiceStatus")
		writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
		ok(t, conn)
		want := `{"ServiceStatus": {}}`
		writeMessage(t, conn, "PUB "+topic+" "+want)
		ok(t, conn)
		got := msg(t, conn, "0")
		if want != got {
			t.Errorf("wrong message; want %v, got %v", want, got)
		}
		writeMessage(t, conn, "UNSUB 0")
		ok(t, conn)
		writeMessage(t, conn, "PUB "+topic+" "+want)
		ok(t, conn)
		timeout(t, conn)
	})
	t.Run("Syntax", func(t *testing.T) {
		conn := connect(t)
		topic := uniqueTopic("ServiceStatus")
		writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
		ok(t, conn)
		writeMessage(t, conn, "UNSUB 0")
		ok(t, conn)
	})
	t.Run("Errors", func(t *testing.T) {
		t.Run("Illegal-Argument: If the protocol operation contains the wrong number of fields", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "UNSUB")
			err(t, conn, "Illegal-Argument")
			writeMessage(t, conn, "UNSUB 0 1")
			err(t, conn, "Illegal-Argument")
		})
		t.Run("Illegal-Argument: If subscription id does not match the given regular expression", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "UNSUB @")
			err(t, conn, "Illegal-Argument")
		})
		t.Run("Illegal-State: If subscription id is not an active subscription", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "UNSUB 0")
			err(t, conn, "Illegal-State")
		})
	})
}

func testCert000011(t *testing.T) {
	t.Parallel()
	t.Run("The server responds to INIT with an INFO operation", func(t *testing.T) {
		conn := dial(t)
		Init(t, conn, Version, Schema, NotVerbose, serviceId)
		info(t, conn, NotVerbose)
	})
	t.Run("The chosen subprotocol version in the INFO operation is the version specified in Section 5.1.1.1, OMS WebSocket Protocol.", func(t *testing.T) {
		conn := dial(t)
		Init(t, conn, Version, Schema, NotVerbose, serviceId)
		i := info(t, conn, NotVerbose)
		ver, ok := i["version"]
		if !ok || ver != Version {
			t.Errorf("wrong version from INFO, want %v, got %v", Version, ver)
		}
	})
	t.Run("Syntax", func(t *testing.T) {
		t.Parallel()
		conn := dial(t)
		Init(t, conn, Version, Schema, NotVerbose, serviceId)
		i := info(t, conn, NotVerbose)
		t.Run("INFO Object", func(t *testing.T) {
			str := func(key string) {
				v, ok := i[key]
				if !ok {
					t.Errorf("missing required key `%s` in INFO Object", key)
				} else if s, ok := v.(string); !ok {
					t.Errorf("wrong value for required key `%s` in INFO Object; want %T, got %T", key, s, v)
				}
			}
			str("version")
			str("server_id")
			uuids, ok := i["uuids"]
			if ok {
				if u, ok := uuids.(map[string]any); ok {
					t.Run("Identifiers Object", func(t *testing.T) {
						uuid := func(key string, required bool, fn func(string, any)) {
							v, ok := u[key]
							if ok {
								fn(key, v)
							} else if required {
								t.Errorf("missing required key `%s` in Identifiers Object", key)
							}
						}
						uuidstr := func(key string, v any) {
							s, ok := v.(string)
							if ok && !uuidPattern.MatchString(s) {
								t.Errorf("wrong value for required key `%s` in Identifiers Object; %s does not conform to RFC 4122, Section 3", key, s)
							} else if !ok {
								t.Errorf("wrong value for required key `%s` in Identifiers Object; want %T, got %T", key, s, v)
							}
						}
						uuid("system", true, uuidstr)
						uuid("service", true, uuidstr)
						uuid("subsystem", false, uuidstr)
						uuidobj := func(key string, v any) {
							m, ok := v.(map[string]any)
							if ok {
								for _, v := range m {
									uuidstr(key, v)
								}
							} else {
								t.Errorf("wrong value for required key `%s` in Identifiers Object; want object where values are strings, got %T", key, v)
							}
						}
						uuid("capabilities", false, uuidobj)
						uuid("components", false, uuidobj)
					})
				} else {
					t.Errorf("wrong value for required key `uuids` in INFO Object; want Identifiers Object, got %T", uuids)
				}
			} else {
				t.Error("missing required key `uuids` in INFO Object")
			}
			str("system_label")
			urls, ok := i["connect_urls"]
			if ok {
				us, ok := urls.([]any)
				if ok {
					for _, u := range us {
						_, ok := u.(string)
						if !ok {
							t.Errorf("wrong value for optional key `connect_urls` in INFO Object; want array of strings, got array of %T", u)
						}
					}
				} else {
					t.Errorf("wrong value for optional key `connect_urls` in INFO Object; want array of strings, got %T", urls)
				}
			}
		})
	})
	t.Run("Errors", func(t *testing.T) {
		t.Run("If a protocol operation specified does not exist or is not a client protocol operation according to Table 5.1.1.1.3-1, Protocol Operations, then the CAL Server sends a -ERR protocol operation with the error message of Illegal-Operation.", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, `INFO { "version": "`+Version+`", "server_id": "1", "uuids": { "system": "00000000-0000-0000-0000-000000000000", "service": "00000000-0000-0000-0000-000000000000" }, "system_label": "" }`)
			err(t, conn, "Illegal-Operation")
		})
	})
}

func testCert000012(t *testing.T) {
	t.Parallel()
	t.Run("Syntax", func(t *testing.T) {
		t.Run("Subscription id: The unique subscription identifier from the corresponding SUB operation", func(t *testing.T) {
			conn := connect(t)
			topic := uniqueTopic("ServiceStatus")
			writeMessage(t, conn, "SUB 0 ServiceStatus "+topic)
			ok(t, conn)
			writeMessage(t, conn, "PUB "+topic+" "+validMsg)
			ok(t, conn)
			message := msg(t, conn, "0")
			t.Run("Message: A CAL Message that conforms to a format in Table 5.1.1.1-1, OWP CAL Message Formats", func(t *testing.T) {
				var want, got map[string]any
				err := json.Unmarshal([]byte(validMsg), &want)
				if err != nil {
					t.Fatal(err)
				}
				err = json.Unmarshal([]byte(message), &got)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(want, got) {
					w, _ := json.Marshal(want)
					g, _ := json.Marshal(got)
					t.Errorf("wrong message; want %s, got %s", w, g)
				}
			})
		})
	})
	t.Run("Errors", func(t *testing.T) {
		t.Run("If a protocol operation specified does not exist or is not a client protocol operation according to Table 5.1.1.1.3-1, Protocol Operations, then the CAL Server sends a -ERR protocol operation with the error message of Illegal-Operation.", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "MSG 1 "+validMsg)
			err(t, conn, "Illegal-Operation")
		})
	})
}

func testCert000013(t *testing.T) {
	t.Parallel()
	t.Run("The first +OK protocol operation is sent before the INFO protocol operation on verbose connections.", func(t *testing.T) {
		conn := dial(t)
		Init(t, conn, Version, Schema, Verbose, serviceId)
		info(t, conn, Verbose)
	})
	t.Run("Syntax", func(t *testing.T) {
		t.Run("A server positively acknowledges a successful client protocol operation with the +OK operation on a verbose connection.", func(t *testing.T) {
			sendOps := func(v VerboseType) {
				conn := dial(t)
				Init(t, conn, Version, Schema, v, serviceId)
				info(t, conn, v)
				topic := uniqueTopic("ServiceStatus")
				for _, op := range []string{"PUB " + topic + " " + validMsg, "SUB 0 ServiceStatus " + topic, "UNSUB 0"} {
					writeMessage(t, conn, op)
					if v != NotVerbose {
						ok(t, conn)
					}
				}
				if v != Verbose {
					timeout(t, conn)
				}
			}
			t.Run("Verbose connection", func(t *testing.T) {
				sendOps(Verbose)
			})
			t.Run("Non-verbose connection", func(t *testing.T) {
				sendOps(NotVerbose)
			})
		})
	})
	t.Run("Errors", func(t *testing.T) {
		t.Run("If a protocol operation specified does not exist or is not a client protocol operation according to Table 5.1.1.1.3-1, Protocol Operations, then the CAL Server sends a -ERR protocol operation with the error message of Illegal-Operation.", func(t *testing.T) {
			conn := connect(t)
			writeMessage(t, conn, "+OK")
			err(t, conn, "Illegal-Operation")
		})
	})
}

func testCert000014(t *testing.T) {
	t.Parallel()
	t.Run("Syntax", func(t *testing.T) {
		t.Run("A server negatively acknowledges a client protocol operation with the -ERR operation on both verbose and non-verbose connections.", func(t *testing.T) {
			sendOps := func(v VerboseType) {
				t.Helper()
				for _, op := range []string{"INIT", "PUB", "SUB", "UNSUB"} {
					t.Run(op, func(t *testing.T) {
						conn := dial(t)
						Init(t, conn, Version, Schema, v, serviceId)
						info(t, conn, v)
						writeMessage(t, conn, op)
						err(t, conn, "")
					})
				}
			}
			t.Run("Verbose connection", func(t *testing.T) {
				sendOps(Verbose)
			})
			t.Run("Non-verbose connection", func(t *testing.T) {
				sendOps(NotVerbose)
			})
		})
	})
	t.Run("Errors", func(t *testing.T) {
		t.Run("If a protocol operation specified does not exist or is not a client protocol operation according to Table 5.1.1.1.3-1, Protocol Operations, then the CAL Server sends a -ERR protocol operation with the error message of Illegal-Operation.", func(t *testing.T) {
			t.Run("Does not exist", func(t *testing.T) {
				conn := connect(t)
				writeMessage(t, conn, "FAKEOP")
				err(t, conn, "Illegal-Operation")
			})
			t.Run("Not a client protocol operation", func(t *testing.T) {
				conn := connect(t)
				writeMessage(t, conn, "-ERR")
				err(t, conn, "Illegal-Operation")
			})
		})
	})
}
