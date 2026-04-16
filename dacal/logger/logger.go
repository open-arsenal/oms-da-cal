package logger

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport"
)

const (
	lflags           = log.LstdFlags | log.LUTC | log.Lmsgprefix | log.Lmicroseconds
	logDateTimeLen   = len("1970/01/01 00:00:00.000000") + 1
	LogSubjectPrefix = "cal.log."
	panicSubject     = LogSubjectPrefix + "panic"
)

var Console = Lumber{
	dbg: log.New(os.Stdout, Color.Debug, lflags),
	inf: log.New(os.Stdout, Color.Info, lflags),
	err: log.New(os.Stdout, Color.Error, lflags),
	pnc: log.New(os.Stdout, Color.Panic, lflags),
}

type Labels struct {
	Send, Receive, Debug, Info, Error, Panic string
}

type lumberjack struct {
	io.Writer
	conn  transport.Conn
	label []byte
	subj  string
}

func (w *lumberjack) Write(p []byte) (n int, err error) {
	buf := bytes.Buffer{}
	buf.Write(p[:logDateTimeLen])
	buf.Write(w.label)
	buf.Write(p[logDateTimeLen:])
	if n, err = w.Writer.Write(buf.Bytes()); w.conn.IsConnected() {
		perr := w.conn.PublishString(w.subj, string(p[:len(p)-1])) // Trim newline inserted by log.Logger
		if perr != nil {
			Console.Errorln("logger publish", perr)
		}
	}
	return
}

type Lumber struct {
	dbg, inf, err, pnc *log.Logger
}

func NewLumber(conn transport.Conn, prefix, suffix string) *Lumber {
	return &Lumber{
		dbg: log.New(&lumberjack{Writer: os.Stdout, label: []byte(Color.Debug), conn: conn, subj: prefix + "debug." + suffix}, "", lflags),
		inf: log.New(&lumberjack{Writer: os.Stdout, label: []byte(Color.Info), conn: conn, subj: prefix + "info." + suffix}, "", lflags),
		err: log.New(&lumberjack{Writer: os.Stdout, label: []byte(Color.Error), conn: conn, subj: prefix + "error." + suffix}, "", lflags),
		pnc: log.New(&lumberjack{Writer: os.Stdout, label: []byte(Color.Panic), conn: conn, subj: prefix + "panic." + suffix}, "", lflags),
	}
}

func (l *Lumber) Debugf(format string, v ...any) {
	if DebugMode {
		l.dbg.Printf(format, v...)
	}
}

func (l *Lumber) Debugln(v ...any) {
	if DebugMode {
		l.dbg.Println(v...)
	}
}

func (l *Lumber) Infof(format string, v ...any) {
	l.inf.Printf(format, v...)
}

func (l *Lumber) Infoln(v ...any) {
	l.inf.Println(v...)
}

func (l *Lumber) Errorf(format string, v ...any) {
	l.err.Printf(format, v...)
}

func (l *Lumber) Errorln(v ...any) {
	l.err.Println(v...)
}

func (l *Lumber) Panic() *log.Logger {
	return l.pnc
}

func newLabels(color bool) Labels {
	if color {
		const format = "[\033[%sm%s\033[0m] "
		return Labels{
			Send:    fmt.Sprintf(format, "33", "SND"),
			Receive: fmt.Sprintf(format, "33", "RCV"),
			Debug:   fmt.Sprintf(format, "36", "DBG"),
			Info:    fmt.Sprintf(format, "32", "INF"),
			Error:   fmt.Sprintf(format, "31", "ERR"),
			Panic:   fmt.Sprintf(format, "91", "PNC"),
		}
	} else {
		return Labels{
			Send:    "[SND] ",
			Receive: "[RCV] ",
			Debug:   "[DBG] ",
			Info:    "[INF] ",
			Error:   "[ERR] ",
			Panic:   "[PNC] ",
		}
	}
}

var (
	TraceMode bool
	DebugMode bool
	Color     = newLabels(true)
	Plain     = newLabels(false)
	sendLog   = log.New(os.Stdout, Color.Send, lflags)
	recvLog   = log.New(os.Stdout, Color.Receive, lflags)
)

func Sendf(format string, v ...any) {
	if TraceMode {
		sendLog.Printf(format, v...)
	}
}

func Receivef(format string, v ...any) {
	if TraceMode {
		recvLog.Printf(format, v...)
	}
}
