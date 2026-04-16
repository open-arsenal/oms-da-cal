package cmd

import (
	"testing"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal/logger"
)

type testReady struct {
	ready bool
}

func (r *testReady) ReadyForConnections(time.Duration) bool {
	return r.ready
}

func TestWaitForReady(t *testing.T) {
	WaitForReady(&logger.Console, "test", &testReady{ready: true}, time.Duration(0))
}

func TestWaitForReadyPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("wait for ready did not panic")
		}
	}()
	WaitForReady(&logger.Console, "test", &testReady{}, time.Duration(0))
}
