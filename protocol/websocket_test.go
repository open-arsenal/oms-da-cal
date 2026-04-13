package protocol

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type testConn struct {
	write func([]byte) error
	read  func() (int, []byte, error)
}

func (c testConn) Write(p []byte) error                 { return c.write(p) }
func (c testConn) Read() (typ int, p []byte, err error) { return c.read() }
func (c testConn) HalfClose(Close)                      {}

func TestErrorOnWrite(t *testing.T) {
	c := Connector{}
	writeErr := errors.New("error while writing")
	readErr := atomic.Value{}
	c.Start(testConn{
		write: func(p []byte) error {
			return writeErr
		},
		read: func() (int, []byte, error) {
			err, _ := readErr.Load().(error)
			return websocket.TextMessage, Publication{Topic: "a", Payload: Payload{String: "_"}}.Bytes(), err
		},
	})
	c.Send(Okay{})
	ctx, cancel := context.WithTimeout(c.Context(), 100*time.Millisecond)
	t.Cleanup(cancel)
	<-ctx.Done()
	readErr.Store(errors.New("error while reading"))
	for range c.Receive() { // Receive channel will close upon error
	}
	if err := c.Err(); !errors.Is(err, writeErr) {
		t.Errorf("wrong error; want %v, got %v", writeErr, err)
	}
}

func TestErrorOnRead(t *testing.T) {
	c := Connector{}
	readErr := errors.New("error while reading")
	c.Start(testConn{
		write: func(b []byte) error {
			return nil
		},
		read: func() (int, []byte, error) {
			return -1, nil, readErr
		},
	})
	ctx, cancel := context.WithTimeout(c.Context(), 100*time.Millisecond)
	t.Cleanup(cancel)
	<-ctx.Done()
	if err := c.Err(); !errors.Is(err, readErr) {
		t.Errorf("wrong error; want %v, got %v", readErr, err)
	}
	cls := c.CloseStatus()
	if cls == nil {
		t.Error("did not close")
	} else if cls.Code != StatusInternalServerError {
		t.Errorf("wrong close code; want %v, got %v", StatusInternalServerError, cls.Code)
	}
}

func TestWrongServerOp(t *testing.T) {
	c := Connector{Client: true}
	c.Start(testConn{
		write: func(p []byte) error {
			return nil
		},
		read: func() (int, []byte, error) {
			return websocket.TextMessage, Publication{Topic: "a", Payload: Payload{String: "true"}}.Bytes(), nil
		},
	})
	ctx, cancel := context.WithTimeout(c.Context(), 250*time.Millisecond)
	t.Cleanup(cancel)
	<-ctx.Done()
	if err := c.Err(); !errors.Is(err, context.Canceled) {
		t.Errorf("wrong error; want %v, got %v", context.Canceled, err)
	}
	cls := c.CloseStatus()
	if cls == nil {
		t.Error("did not close")
	} else if cls.Code != StatusPolicyViolation {
		t.Error("wrong close status; want policy violation, got", cls.Code)
	}
}
