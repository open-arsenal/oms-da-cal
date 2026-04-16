package protocol

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal/logger"
	"github.com/gorilla/websocket"
)

const (
	StatusNormalClosure       = 1000
	StatusGoingAway           = 1001
	StatusUnsupportedData     = 1003
	StatusAbnormalClosure     = 1006
	StatusPolicyViolation     = 1008
	StatusInternalServerError = 1011
)

const (
	defaultBufSize = 8192
	duration       = 10 * time.Second
)

type Conn interface {
	Write([]byte) error
	Read() (int, []byte, error)
	HalfClose(Close)
}

type WebSocket struct {
	*websocket.Conn
}

func (ws WebSocket) Write(p []byte) error {
	ws.SetWriteDeadline(time.Now().Add(duration))
	return ws.WriteMessage(websocket.TextMessage, p)
}

func (ws WebSocket) Read() (typ int, p []byte, err error) {
	return ws.ReadMessage()
}

func (ws WebSocket) HalfClose(c Close) {
	ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(c.Code, c.Text))
}

type Connector struct {
	cls        atomic.Value
	recv, send chan Operation
	ctx        context.Context
	Client     bool
}

func (c *Connector) Context() context.Context {
	return c.ctx
}

func (c *Connector) Err() error {
	return context.Cause(c.ctx)
}

func (c *Connector) CloseStatus() *Close {
	cls, _ := c.cls.Load().(*Close)
	return cls
}

func (c *Connector) Receive() <-chan Operation {
	return c.recv
}

func (c *Connector) Send(op Operation) {
	c.send <- op
}

func (c *Connector) Start(conn Conn) {
	var cancel context.CancelCauseFunc
	c.ctx, cancel = context.WithCancelCause(context.Background())
	c.recv, c.send = make(chan Operation, defaultBufSize), make(chan Operation, defaultBufSize)
	cli := c.Client
	var name string
	if cli {
		name = "client"
	} else {
		name = "server"
	}
	go func() {
		for op := range c.send {
			var cls Close
			var ok bool
			var err error
			if cls, ok = op.(Close); ok {
				conn.HalfClose(cls)
				if err = cls.err; err != nil {
					if cerr, ok := err.(*websocket.CloseError); ok {
						cls = Close{Code: cerr.Code, Text: cerr.Text}
						err = nil
					}
				}
			} else {
				b := op.Bytes()
				if err = conn.Write(b); err != nil {
					cls = CloseAbnormalClosure
				} else {
					logger.Sendf("%s → %s", name, b)
					continue
				}
			}
			c.cls.CompareAndSwap(nil, &cls)
			cancel(err)
			break
		}
	}()
	go func() {
		for {
			if typ, message, err := conn.Read(); err != nil {
				var cls Close
				if _, ok := err.(net.Error); ok {
					cls = CloseAbnormalClosure
				} else if _, ok := err.(*websocket.CloseError); ok {
					cls = CloseNormalClosure
				} else {
					cls = CloseInternalServerError
				}
				cls.err = err
				c.Send(cls)
			} else if typ == websocket.BinaryMessage {
				c.Send(CloseUnsupportedData)
			} else if name, op := ParseOp(message); cli && !IsServerOperation(name) {
				c.Send(ClosePolicyViolation)
			} else if !cli && !IsClientOperation(name) {
				c.Send(ErrIllegalOperation.FormatDetails(`Operation "%s" is not a client operation`, name))
				c.Send(ClosePolicyViolation)
			} else {
				if _, ok := op.(Error); !cli && ok {
					c.Send(op)
				} else {
					c.recv <- op
				}
				continue
			}
			close(c.recv)
			break
		}
	}()
}
