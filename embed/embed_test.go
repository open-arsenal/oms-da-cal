package main

import (
	"flag"
	"os"
	"strconv"
	"sync"
	"testing"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd"
)

const schText = `{ "$schema": "http://json-schema.org/draft-07/schema", "type": "object" }`

func resetFlags() {
	cmd.Version = false
	Nats = ":4626"
	cmd.Host = "127.0.0.1"
	cmd.Port = 15129
	cmd.Conf = ""
}

func startEmbedTest(t *testing.T) {
	schFile, err := os.CreateTemp("", "test_schema.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(schFile.Name()) })
	_, err = schFile.WriteString(schText)
	if err != nil {
		t.Fatal(err)
	}
	flag.CommandLine.Parse([]string{"-nats=" + Nats, "-port=" + strconv.FormatUint(uint64(cmd.Port), 10), "-conf=schema:\n  '002.2': " + schFile.Name()})
}

func TestEmbedConfig(t *testing.T) {
	f, err := os.CreateTemp("", "nats.conf")
	if err != nil {
		t.Fatal(err)
	} else if _, err = f.WriteString(`
port: 4224
http_port: 8228
websocket {
	port: 4333
	no_tls: true
}
jetstream: true`); err != nil {
		t.Fatal(err)
	}
	resetFlags()
	Nats = f.Name()
	startEmbedTest(t)
	w := sync.WaitGroup{}
	w.Add(1)
	go func() {
		main()
		w.Done()
	}()
	cmd.Interrupt <- os.Interrupt
	w.Wait()
}

func TestEmbedBadConfig(t *testing.T) {
	resetFlags()
	Nats = "bad.conf"
	startEmbedTest(t)
	defer func() {
		if recover() == nil {
			t.Error("bad nats config did not panic")
		}
	}()
	main()
}

func TestEmbedPort(t *testing.T) {
	resetFlags()
	startEmbedTest(t)
	w := sync.WaitGroup{}
	w.Add(1)
	go func() {
		main()
		w.Done()
	}()
	cmd.Interrupt <- os.Interrupt
	w.Wait()
}

func TestEmbedBadPort(t *testing.T) {
	resetFlags()
	Nats = ":123456"
	startEmbedTest(t)
	defer func() {
		if recover() == nil {
			t.Error("bad port did not panic")
		}
	}()
	main()
}
