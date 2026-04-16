package logger

import (
	"errors"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport/natstransport"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func replaceFile(t *testing.T, fn func(*os.File), d time.Duration) (string, bool) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err.Error())
	}
	n := 2048
	b := make([]byte, n)
	fn(w)
	errc := make(chan error)
	go func() {
		if n, err = r.Read(b); err != nil {
			errc <- err
		}
		close(errc)
	}()
	select {
	case err, ok := <-errc:
		if ok {
			t.Fatal(err.Error())
		}
	case <-time.After(d):
		return "", false
	}
	return string(b[:n]), true
}

func TestTraceMode(t *testing.T) {
	for i := 0; i < 2; i++ {
		msg := "Hello :)"
		for _, d := range []bool{false, true} {
			TraceMode = d
			got, ok := replaceFile(t, func(w *os.File) {
				switch i {
				case 0:
					oldSndLog := sendLog
					sendLog = log.New(w, Color.Send, lflags)
					t.Cleanup(func() { sendLog = oldSndLog })
					Sendf("%s", msg)
				case 1:
					oldRcvLog := recvLog
					recvLog = log.New(w, Color.Receive, lflags)
					t.Cleanup(func() { recvLog = oldRcvLog })
					Receivef("%s", msg)
				}
			}, time.Second)
			if d {
				var want string
				switch i {
				case 0:
					want = Color.Send + msg
				case 1:
					want = Color.Receive + msg
				}
				if !ok {
					t.Error("want trace log to reach os.Stdout")
				} else if len(got) < logDateTimeLen {
					t.Errorf("wrong message length, want at least %v, got %s (%v)", logDateTimeLen, got, len(got))
				} else {
					got = strings.TrimSuffix(got[logDateTimeLen:], "\n")
					if want != got {
						t.Errorf("want trace log to reach os.Stdout; want %v, got %v", want, got)
					}
				}
			} else if ok {
				t.Error("want trace log not to reach os.Stdout, got", got)
			}
		}
	}
}

func TestColorLabels(t *testing.T) {
	if !strings.Contains(Color.Send, "SND") {
		t.Error("wrong color send label", Color.Send)
	}
	if !strings.Contains(Color.Receive, "RCV") {
		t.Error("wrong color receive label", Color.Receive)
	}
	if !strings.Contains(Color.Debug, "DBG") {
		t.Error("wrong color debug label", Color.Debug)
	}
	if !strings.Contains(Color.Info, "INF") {
		t.Error("wrong color info label", Color.Info)
	}
	if !strings.Contains(Color.Error, "ERR") {
		t.Error("wrong color error label", Color.Error)
	}
	if !strings.Contains(Color.Panic, "PNC") {
		t.Error("wrong color panic label", Color.Panic)
	}
}

func TestPlainLabels(t *testing.T) {
	if Plain.Send != "[SND] " {
		t.Error("wrong plain send label", Plain.Send)
	}
	if Plain.Receive != "[RCV] " {
		t.Error("wrong plain receive label", Plain.Receive)
	}
	if Plain.Debug != "[DBG] " {
		t.Error("wrong plain debug label", Plain.Debug)
	}
	if Plain.Info != "[INF] " {
		t.Error("wrong plain info label", Plain.Info)
	}
	if Plain.Error != "[ERR] " {
		t.Error("wrong plain error label", Plain.Error)
	}
	if Plain.Panic != "[PNC] " {
		t.Error("wrong plain panic label", Plain.Panic)
	}
}

func TestDebugLog(t *testing.T) {
	lumber := Console
	msg := "Hello :)"
	oldDbgMode := DebugMode
	t.Cleanup(func() { DebugMode = oldDbgMode })
	for i := 0; i < 2; i++ {
		DebugMode = i == 1
		for j := 0; j < 2; j++ {
			fn := func(w *os.File) {
				oldDbg := lumber.dbg
				lumber.dbg = log.New(&lumberjack{Writer: w, conn: natstransport.New(&nats.Conn{}), label: []byte(Color.Debug)}, "", lflags)
				if j == 0 {
					lumber.Debugf("%s", msg)
				} else {
					lumber.Debugln(msg)
				}
				lumber.dbg = oldDbg
			}
			got, ok := replaceFile(t, fn, time.Second)
			if DebugMode {
				want := Color.Debug + msg
				if !ok {
					t.Error("want debug log to reach stdout")
				} else if len(got) < logDateTimeLen {
					t.Errorf("wrong message length, want at least %v, got %s (%v)", logDateTimeLen, got, len(got))
				} else {
					got = strings.TrimSuffix(got[logDateTimeLen:], "\n")
					if want != got {
						t.Errorf("wrong debug log; want %v, got %v", want, got)
					}
				}
			} else if ok {
				t.Error("want debug log to not reach stdout, got", got)
			}
		}
	}
}

func TestInfoLog(t *testing.T) {
	lumber := Console
	message := "E.D.D.G.E."
	for i := 0; i < 2; i++ {
		fn := func(w *os.File) {
			oldInf := lumber.inf
			lumber.inf = log.New(&lumberjack{Writer: w, conn: natstransport.New(&nats.Conn{}), label: []byte(Color.Info)}, "", lflags)
			if i == 0 {
				lumber.Infof("%s", message)
			} else {
				lumber.Infoln(message)
			}
			lumber.inf = oldInf
		}
		got, ok := replaceFile(t, fn, time.Second)
		want := Color.Info + message
		if !ok {
			t.Error("want info log to reach stdout")
		} else if len(got) < logDateTimeLen {
			t.Errorf("wrong message length, want at least %v, got %s (%v)", logDateTimeLen, got, len(got))
		} else {
			got = strings.TrimSuffix(got[logDateTimeLen:], "\n")
			if want != got {
				t.Errorf("wrong info log; want %v, got %v", want, got)
			}
		}
	}
}

func TestErrorLog(t *testing.T) {
	lumber := Console
	message := "You call this an error message? "
	for i := 0; i < 2; i++ {
		fn := func(w *os.File) {
			oldErr := lumber.err
			lumber.err = log.New(&lumberjack{Writer: w, conn: natstransport.New(&nats.Conn{}), label: []byte(Color.Error)}, "", lflags)
			if i == 0 {
				lumber.Errorf("%s", message)
			} else {
				lumber.Errorln(message)
			}
			lumber.err = oldErr
		}
		got, ok := replaceFile(t, fn, time.Second)
		want := Color.Error + message
		if !ok {
			t.Error("want error log to reach stderr")
		} else if len(got) < logDateTimeLen {
			t.Errorf("wrong message length, want at least %v, got %s (%v)", logDateTimeLen, got, len(got))
		} else {
			got = strings.TrimSuffix(got[logDateTimeLen:], "\n")
			if want != got {
				t.Errorf("wrong error log; want %v, got %v", want, got)
			}
		}
	}
}

func TestPanicLog(t *testing.T) {
	lumber := Console
	message := "Panic!!!"
	for i := 0; i < 2; i++ {
		fn := func(w *os.File) {
			oldPnc := lumber.pnc
			lumber.pnc = log.New(&lumberjack{Writer: w, conn: natstransport.New(&nats.Conn{}), label: []byte(Color.Panic)}, "", lflags)
			if i == 0 {
				lumber.Panic().Printf("%s", message)
			} else {
				lumber.Panic().Println(message)
			}
			lumber.pnc = oldPnc
		}
		got, ok := replaceFile(t, fn, time.Second)
		want := Color.Panic + message
		if !ok {
			t.Error("want panic log to reach stderr")
		} else if len(got) < logDateTimeLen {
			t.Errorf("wrong message length, want at least %v, got %s (%v)", logDateTimeLen, got, len(got))
		} else {
			got = strings.TrimSuffix(got[logDateTimeLen:], "\n")
			if want != got {
				t.Errorf("wrong panic log; want %v, got %v", want, got)
			}
		}
	}
}

func startNatsServer(t *testing.T) {
	t.Helper()
	const retry = 3
	for i := 0; i < retry; i++ {
		const connectTimeout = 10 * time.Second
		opts := &server.Options{Port: natsPort}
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

const (
	natsPort         = 4323
	natsUrl          = "nats://127.0.0.1:4323"
	logSubjectSuffix = "da-cal#abcd1234"
)

func TestNatsLogger(t *testing.T) {
	startNatsServer(t)
	t.Run("Error Log", func(t *testing.T) {
		conn, err := natstransport.Connect(natsUrl)
		if err != nil {
			t.Fatal(err)
		}
		nc := conn.Underlying().(*nats.Conn)
		t.Cleanup(nc.Close)
		lumber := NewLumber(conn, LogSubjectPrefix, logSubjectSuffix)
		sub, err := nc.SubscribeSync(LogSubjectPrefix + "error." + logSubjectSuffix)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		wantMsg := "This is an error message"
		lumber.Errorf("%s", wantMsg)
		msg, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			t.Fatal(err)
		} else if len(msg.Data) < logDateTimeLen {
			t.Errorf("wrong message length, want at least %v, got %s (%v)", logDateTimeLen, msg.Data, len(msg.Data))
		} else if got := string(msg.Data[logDateTimeLen:]); got != wantMsg {
			t.Errorf("wrong message received; want %s, got %s", wantMsg, got)
		}
	})
}

func TestNatsLoggerError(t *testing.T) {
	startNatsServer(t)
	conn, err := natstransport.Connect(natsUrl)
	if err != nil {
		t.Fatal(err)
	}
	nc := conn.Underlying().(*nats.Conn)
	t.Cleanup(nc.Close)
	lumber := NewLumber(conn, LogSubjectPrefix, logSubjectSuffix)
	fn := func(w *os.File) {
		oldStdErr := Console.err
		conn, err := natstransport.Connect(natsUrl)
		if err != nil {
			t.Fatal(err)
		}
		lumber.inf = log.New(&lumberjack{Writer: os.Stdout, conn: conn, label: []byte(Plain.Info)}, "", lflags)
		Console.err = log.New(w, Plain.Error, lflags)
		lumber.Infoln("hello world")
		Console.err = oldStdErr
	}
	got, ok := replaceFile(t, fn, 10*time.Second)
	want := Plain.Error + "logger publish " + nats.ErrBadSubject.Error()
	if !ok {
		t.Error("did not receive nats error")
	} else if len(got) < logDateTimeLen {
		t.Errorf("wrong message length; want %v, got %s (%v)", logDateTimeLen, got, len(got))
	} else {
		got = strings.TrimSuffix(got[logDateTimeLen:], "\n")
		if want != got {
			t.Errorf("wrong message received; want %s, got %s", want, got)
		}
	}
}

type badWriter struct{}

func (w *badWriter) Write(p []byte) (n int, err error) {
	return 0, errors.New("bad writer")
}

func TestLumberjackErrors(t *testing.T) {
	const label = "[LBL] "
	const msg = "1970/01/01 00:00:00.000000 My message\n"
	lj := lumberjack{Writer: &badWriter{}, conn: natstransport.New(&nats.Conn{}), label: []byte(label)}
	n, err := lj.Write([]byte(msg))
	if err == nil {
		t.Error("did not error")
	}
	if n != 0 {
		t.Error("wrong length; want 0, got", n)
	}
	lj = lumberjack{Writer: os.Stdout, conn: natstransport.New(&nats.Conn{}), label: []byte(label)}
	n, err = lj.Write([]byte(msg))
	if err != nil {
		t.Error(err)
	}
	if wantLen := len(msg) + len(label); n != wantLen {
		t.Errorf("wrong length; want %v, got %v", wantLen, n)
	}
}
