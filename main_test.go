package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nats-io/nats-server/v2/server"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
)

const schText = `{ "$schema": "http://json-schema.org/draft-07/schema", "type": "object" }`

var dialer = websocket.Dialer{
	Subprotocols:     []string{protocol.Subprotocol},
	HandshakeTimeout: 5 * time.Second,
}

func cmdPanic(t *testing.T, args []string) {
	t.Helper()
	resetFlags()
	ch := make(chan struct{})
	go func() {
		flag.CommandLine.Parse(args)
		defer func() {
			if recover() == nil {
				t.Error("main did not panic")
			}
			close(ch)
		}()
		main()
	}()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Error("timeout waiting for panic", args)
	}
	resetFlags()
}

func TestCmdConfPanics(t *testing.T) {
	cmdPanic(t, []string{"-conf=(hello!)"})
}

func startNatsServer(t *testing.T) {
	t.Helper()
	const retry = 3
	for i := 0; i < retry; i++ {
		const connectTimeout = 10 * time.Second
		opts := &server.Options{}
		ns, _ := server.NewServer(opts)
		ns.Start()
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

func TestCmdVersion(t *testing.T) {
	resetFlags()
	startNatsServer(t)
	flag.CommandLine.Parse([]string{"-version"})
	func() {
		defer func() {
			if recover() == nil {
				t.Error("version did not panic")
			}
		}()
		main()
	}()
	cmd.BuildVer = "v"
	main()
	resetFlags()
	cmd.BuildVer = cmd.UnknownVer
}

func resetFlags() {
	cmd.Version = false
	cmd.Host = "127.0.0.1"
	cmd.Port = 15123
	cmd.Conf = ""
}

func ready(s string, d time.Duration) bool {
	stop := time.Now().Add(d)
	for time.Now().Before(stop) {
		conn, resp, err := dialer.Dial("ws://"+s, nil)
		if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
			conn.Close()
			return true
		} else {
			fmt.Println(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

func TestFlagParse(t *testing.T) {
	startNatsServer(t)
	schFile, err := os.CreateTemp("", "test_schema.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(schFile.Name()) })
	_, err = schFile.WriteString(schText)
	if err != nil {
		t.Fatal(err)
	}
	resetFlags()
	flag.CommandLine.Parse([]string{"-version=false", "-port=" + strconv.FormatUint(uint64(cmd.Port), 10), "-conf=schema:\n  002.2: " + schFile.Name()})
	w := sync.WaitGroup{}
	w.Add(1)
	go func() {
		main()
		w.Done()
	}()
	if ready("localhost:"+strconv.FormatUint(uint64(cmd.Port), 10), 10*time.Second) {
		cmd.Interrupt <- os.Interrupt
	} else {
		t.Error("could not start main")
	}
	w.Wait()
}

func TestLoadHttp(t *testing.T) {
	startNatsServer(t)
	resetFlags()
	flag.CommandLine.Parse([]string{"-port=" + strconv.FormatUint(uint64(cmd.Port), 10), "-conf=schema:\n  extension: http://0.0.0.0:9003/extension.json"})
	mux := http.NewServeMux()
	mux.HandleFunc("/extension.json", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(schText)) })
	server := &http.Server{
		Addr:        ":9003",
		Handler:     mux,
		ReadTimeout: 10 * time.Second,
	}
	go func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()
	w := sync.WaitGroup{}
	w.Add(1)
	go func() {
		main()
		w.Done()
	}()
	if ready("localhost:"+strconv.FormatUint(uint64(cmd.Port), 10), 10*time.Second) {
		cmd.Interrupt <- os.Interrupt
	} else {
		t.Error("could not start main")
	}
	w.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	server.Shutdown(ctx)
}

func TestServerPanic(t *testing.T) {
	cmdPanic(t, []string{"-version=false", "-port=" + strconv.FormatUint(uint64(cmd.Port), 10), "-nats=error"})
}
