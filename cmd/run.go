package cmd

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal/logger"
)

const (
	ConnectTimeout = 10 * time.Second
	UnknownVer     = "<unknown>"
)

var (
	BuildVer  string = UnknownVer
	BuildDate string
	Version   bool
	Host      string
	Port      uint
	Conf      string
	Interrupt = make(chan os.Signal, 1)
)

func init() {
	flag.BoolVar(&Version, "version", false, "prints the version and exits")
	flag.StringVar(&Host, "host", dacal.DefaultHost, "server host address")
	flag.UintVar(&Port, "port", 80, "websocket server port")
	flag.StringVar(&Conf, "conf", "", "config file or yaml text")
	flag.BoolVar(&logger.TraceMode, "trace", false, "enable trace logging")
	flag.BoolVar(&logger.DebugMode, "debug", false, "enable debug logging")
}

type Readier interface {
	ReadyForConnections(time.Duration) bool
}

func WaitForReady(lumber *logger.Lumber, name string, r Readier, timeout time.Duration) {
	if !r.ReadyForConnections(timeout) {
		lumber.Panic().Panicln(name, "not ready after", timeout)
	}
}

func Run(opts *dacal.Options) {
	if Version {
		if BuildVer == UnknownVer {
			logger.Console.Panic().Panicf("unknown version")
		}
		fmt.Println(dacal.AppName, "version", BuildVer[1:], "created", BuildDate)
		return
	} else if Conf != "" {
		if err := loadConfig(Conf, opts); err != nil {
			logger.Console.Panic().Panicln("load config", err)
		}
	}
	server := dacal.NewServer(opts)
	server.Start()
	WaitForReady(server.Lumber(), dacal.AppName, server, ConnectTimeout)
	server.Lumber().Infoln(dacal.AppName, "ready", "ws://"+server.Addr())
	logfn := server.Lumber().Panic().Panicln
	select {
	case <-server.Context().Done():
	case <-Interrupt:
		logfn = server.Lumber().Infoln
		server.Shutdown()
		<-server.Context().Done()
	}
	logfn(dacal.AppName, "done", context.Cause(server.Context()))
}
