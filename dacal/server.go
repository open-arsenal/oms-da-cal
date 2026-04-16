package dacal

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal/logger"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

const (
	AppName               = "da-cal"
	DefaultHost           = "0.0.0.0"
	debugSubj             = logger.LogSubjectPrefix + "debug"
	infoSubj              = logger.LogSubjectPrefix + "info"
	defaultMaxConnections = 1000
)

var (
	defaultSystem = protocol.Uuid5(protocol.NilUuid, AppName)
	httpClient    = http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (c net.Conn, err error) {
				if c, err = net.DialTimeout(network, addr, 10*time.Second); err == nil {
					host, _, _ := net.SplitHostPort(c.RemoteAddr().String())
					if ip := net.ParseIP(host); !ip.IsLoopback() {
						err = fmt.Errorf("host %v is not allowed", host)
					}
				}
				return
			},
		},
		Timeout: 10 * time.Second,
	}
	upgrader = websocket.Upgrader{
		HandshakeTimeout: 3 * time.Second,
		Subprotocols:     []string{protocol.Subprotocol},
		CheckOrigin:      func(r *http.Request) bool { return true },
	}
	okOp = protocol.Okay{}
)

type Topic struct {
	Message, Topic string
}

type Service struct {
	Uuids       protocol.Identifiers
	SystemLabel string
	Topics      map[string]Topic
	Schema      string
	Jsons       *jsonschema.Schema
}

type Platform struct {
	System      protocol.Uuid
	SystemLabel string
	Services    map[string]Service
	Topics      map[string]Topic
}

type Server struct {
	ctx           context.Context
	cancel        context.CancelCauseFunc
	serverId      protocol.Uuid
	httpServer    *http.Server
	httpMu        sync.RWMutex
	conn          transport.Conn
	connMu        sync.RWMutex
	state         *State
	maxConns      uint32
	address       string
	logSubjSuffix string
	lumber        *logger.Lumber
	luMu          sync.RWMutex
	options       *Options
}

type Options struct {
	Host           string
	Port           uint
	Platform       *Platform
	Jsons          map[string]*jsonschema.Schema
	MaxConnections uint32
	Address        string
	Dialer         func(url string) (transport.Conn, error)
}

func (opts *Options) fill() {
	if opts.MaxConnections == 0 {
		opts.MaxConnections = defaultMaxConnections
	}
	if opts.Address == "" {
		opts.Address = nats.DefaultURL
	}
	if opts.Platform == nil {
		opts.Platform = &Platform{System: defaultSystem, Topics: map[string]Topic{}}
	}
	if opts.Host == "" {
		opts.Host = DefaultHost
	}
}

func escape(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(strings.ReplaceAll(s, ".", "-"), ">", "-"), "*", "-")
}

func topicMapper(msgName, topic string, topics map[string]Topic) (string, *protocol.Error) {
	t, ok := topics[topic]
	if ok && t.Message == msgName {
		return escape(t.Topic), nil
	}
	var err protocol.Error
	if ok {
		err = protocol.ErrIllegalState.FormatDetails(`Topic "%s" is not supported for message name "%s", configured message name for topic is "%s"`, topic, msgName, t.Message)
	} else {
		err = protocol.ErrIllegalState.FormatDetails(`Topic "%s" is not supported for message name "%s"`, topic, msgName)
	}
	return "", &err
}

func (server *Server) findService(init protocol.Initialize) (ser *Service, err *protocol.Error) {
	if err = func() *protocol.Error {
		for _, v := range init.Versions {
			if v == protocol.Version {
				return nil
			}
		}
		return protocol.ErrUnsupportedVersion.FormatDetails("OWP version `%s` not found in versions %v", protocol.Version, init.Versions).Ptr()
	}(); err == nil {
		pltf := server.options.Platform
		if services := pltf.Services; services != nil {
			s, ok := services[init.Id]
			if !ok {
				return nil, protocol.ErrUnsupportedService.FormatDetails(`Service "%s" is not supported`, init.Id).Ptr()
			}
			ser = &s
		} else {
			service := protocol.Uuid5(pltf.System, init.Id)
			ser = &Service{Uuids: protocol.Identifiers{System: pltf.System, Service: service}, SystemLabel: pltf.SystemLabel}
		}
		ser.Schema = init.Schema
		var ok bool
		if ser.Jsons, ok = server.options.Jsons[init.Schema]; !ok {
			return nil, protocol.ErrUnsupportedSchema.FormatDetails(`Schema "%s" is not supported`, init.Schema).Ptr()
		}
	}
	return
}

func (server *Server) handleClient(conn *websocket.Conn) {
	c := protocol.Connector{}
	c.Start(protocol.WebSocket{Conn: conn})
	var init, verbose bool
	var info protocol.Information
	var jsons *jsonschema.Schema
	var clientId protocol.Uuid
	topics := map[string]Topic{}
recv:
	for op := range c.Receive() {
		logger.Receivef("server ← %s", op.Bytes())
		i, ok := op.(protocol.Initialize)
		if init == ok {
			c.Send(protocol.ErrIllegalState.FormatDetails("INIT must be only the first operation"))
			c.Send(protocol.ClosePolicyViolation)
			break
		} else if !init {
			ser, err := server.findService(i)
			if err != nil {
				c.Send(*err)
				c.Send(protocol.ClosePolicyViolation)
				break recv
			}
			init = true
			clientId = server.state.addClient(&c)
			info = protocol.Information{
				Id:          server.serverId.String(),
				Version:     protocol.Version,
				Uuids:       ser.Uuids,
				SystemLabel: ser.SystemLabel,
			}
			jsons = ser.Jsons
			msgs := map[string]string{}
			for _, m := range []map[string]Topic{server.options.Platform.Topics, ser.Topics} {
				for k, v := range m {
					topics[k] = v
					msgs[v.Topic] = v.Message
				}
			}
			for name := range jsons.Properties {
				if _, ok := topics[name]; !ok {
					if msg, ok := msgs[name]; !ok || msg == name {
						topics[name] = Topic{Message: name, Topic: name}
					}
				}
			}
			verbose = i.Verbose == nil || *i.Verbose
			server.Lumber().Debugf(`service "%v" using schema "%v" owp "%v" init successful for client %v`, i.Id, i.Schema, info.Version, clientId)
		} else {
			switch op := op.(type) {
			case protocol.Publication:
				if err := jsons.Validate(op.Json); err != nil {
					c.Send(protocol.ErrInvalidMessage.FormatDetails("%v", err))
					continue
				} else if topic, err := topicMapper(op.MessageName(), op.Topic, topics); err != nil {
					c.Send(*err)
					continue
				} else if err := server.Conn().Publish(topic, []byte(op.String)); err != nil {
					c.Send(protocol.ErrInternalError.FormatDetails(`An internal error occurred while trying to publish "%s": %v`, op.MessageName(), err))
					continue
				}
			case protocol.Subscription:
				if _, ok := jsons.Properties[op.MessageName]; ok {
					if topic, err := topicMapper(op.MessageName, op.Topic, topics); err != nil {
						c.Send(*err)
						continue
					} else if err := server.state.addSubscription(clientId, op.Id, topic, op.Group, &c); err != nil {
						c.Send(*err)
						continue
					}
				} else {
					c.Send(protocol.ErrIllegalArgument.FormatDetails(`Message Name "%s" does not match the {target namespace} and {name} of a global {element}`, op.MessageName))
					continue
				}
			case protocol.Unsubscribe:
				if err := server.state.removeSubscription(clientId, op.Id); err != nil {
					c.Send(*err)
					continue
				}
			}
		}
		if verbose {
			c.Send(okOp)
		}
		if ok {
			c.Send(info)
		}
	}
	if init {
		server.state.removeClient(clientId)
	}
	<-c.Context().Done()
}

func (server *Server) addConnection() bool {
	server.state.mu.Lock()
	defer server.state.mu.Unlock()
	ok := server.state.conns < server.maxConns
	if ok {
		server.state.conns++
	}
	return ok
}

func (server *Server) handleHandshake(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		if server.state.activeConnections() >= server.maxConns {
			server.Lumber().Errorf("maximum number of connections %v exceeded, rejecting %s and all further websocket upgrades", server.maxConns, r.RemoteAddr)
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("maximum number of connections exceeded"))
		} else if func() bool {
			for _, s := range r.Header["Sec-Websocket-Protocol"] {
				if s == protocol.Subprotocol {
					return true
				}
			}
			return false
		}() {
			r.Header["Sec-Websocket-Protocol"] = upgrader.Subprotocols // TODO: Remove gorilla websocket package
			if conn, err := upgrader.Upgrade(w, r, nil); err != nil {
				server.Lumber().Debugf("upgrade %s: %v", r.RemoteAddr, err)
			} else {
				defer conn.Close()
				if server.addConnection() {
					defer server.state.removeConnection()
					server.Lumber().Debugln("websocket connected with remote peer", conn.RemoteAddr().String())
					server.handleClient(conn)
					server.Lumber().Debugln("closed websocket connection with remote peer", conn.RemoteAddr().String())
				}
			}
		} else {
			server.Lumber().Debugf("missing websocket subprotocol %s from %s", protocol.Subprotocol, r.RemoteAddr)
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte("must declare " + protocol.Subprotocol + " subprotocol"))
		}
	} else {
		server.Lumber().Debugln("no websocket request from", r.RemoteAddr)
		w.WriteHeader(http.StatusUpgradeRequired)
		w.Write([]byte("must request websocket upgrade"))
	}
}

func (server *Server) Start() {
	if server.ctx == nil {
		server.ctx, server.cancel = context.WithCancelCause(context.Background())
		go func() {
			conn, err := server.options.Dialer(server.options.Address)
			if err == nil {
				server.connMu.Lock()
				server.conn = conn
				server.connMu.Unlock()
				lumber := logger.NewLumber(conn, logger.LogSubjectPrefix, server.logSubjSuffix)
				server.luMu.Lock()
				server.lumber = lumber
				server.luMu.Unlock()
				server.lumber.Infoln("transport connected", server.options.Address)
				server.state = newState(conn)
				var lstn net.Listener
				if lstn, err = net.Listen("tcp", server.address); err == nil {
					mux := http.NewServeMux()
					mux.HandleFunc("/", server.handleHandshake)
					mux.HandleFunc("/livez", func(w http.ResponseWriter, r *http.Request) {
						if conn.IsConnected() {
							w.WriteHeader(http.StatusOK)
						} else {
							w.WriteHeader(http.StatusServiceUnavailable)
						}
					})
					server.httpMu.Lock()
					server.httpServer = &http.Server{
						Addr:        server.address,
						Handler:     mux,
						ReadTimeout: 10 * time.Second,
					}
					server.httpMu.Unlock()
					if err = server.httpServer.Serve(lstn); errors.Is(err, http.ErrServerClosed) {
						err = nil
					}
				}
			}
			server.cancel(err)
		}()
	}
}

func (server *Server) ReadyForConnections(d time.Duration) bool {
	end := time.Now().Add(d)
	for {
		if server.ctx != nil && func() (ok bool) {
			server.httpMu.RLock()
			defer server.httpMu.RUnlock()
			if server.httpServer != nil {
				resp, err := httpClient.Get("http://" + server.address + "/livez")
				ok = err == nil && resp.StatusCode == http.StatusOK
			}
			return
		}() {
			return true
		}
		rem := time.Until(end)
		if rem <= 0 {
			return false
		}
		ds := 50 * time.Millisecond
		if rem < ds {
			ds = rem
		}
		time.Sleep(ds)
	}
}

func (server *Server) Conn() transport.Conn {
	server.connMu.RLock()
	defer server.connMu.RUnlock()
	return server.conn
}

func (server *Server) Shutdown() {
	server.Lumber().Infoln(AppName, "shutting down...")
	if conn := server.Conn(); conn != nil {
		conn.Close()
	}
	if server.state != nil {
		server.state.shutdown(context.Background())
	}
	if server.httpServer != nil {
		server.httpServer.Shutdown(context.Background())
	}
}

func (server *Server) Id() protocol.Uuid {
	return server.serverId
}

func (server *Server) Addr() string {
	return server.address
}

func (server *Server) Context() context.Context {
	return server.ctx
}

func (server *Server) Lumber() *logger.Lumber {
	server.luMu.RLock()
	defer server.luMu.RUnlock()
	return server.lumber
}

func NewServer(opts *Options) *Server {
	const uuidPrettyLen = 8
	opts.fill()
	if len(opts.Jsons) == 0 {
		logger.Console.Panic().Panicln("must provide at least one schema")
	}
	id := protocol.Uuid4()
	return &Server{
		options:       opts,
		serverId:      id,
		maxConns:      opts.MaxConnections,
		address:       opts.Host + ":" + strconv.FormatUint(uint64(opts.Port), 10),
		logSubjSuffix: opts.Platform.System.String()[:uuidPrettyLen] + "." + id.String()[:uuidPrettyLen],
		lumber:        &logger.Console,
	}
}
