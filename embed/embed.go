package main

import (
	"flag"
	"os"
	"os/signal"
	"strconv"
	"strings"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal/logger"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport/natstransport"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

var Nats string

func init() {
	flag.StringVar(&Nats, "nats", ":"+strconv.Itoa(nats.DefaultPort), "nats server url or embedded nats server config file or port")
	flag.StringVar(&natstransport.SubjectPrefix, "subject-prefix", natstransport.MessageSubjectPrefix, "nats subject prefix")
}

func main() {
	flag.Parse()
	signal.Notify(cmd.Interrupt, os.Interrupt)
	opts := &dacal.Options{
		Host:    cmd.Host,
		Port:    cmd.Port,
		Address: Nats,
		Dialer:  natstransport.Connect,
	}
	if !cmd.Version {
		nopts, port, err := &server.Options{}, int64(0), error(nil)
		if strings.HasPrefix(Nats, ":") {
			if port, err = strconv.ParseInt(Nats[1:], 10, 0); err == nil {
				nopts.Host = cmd.Host
				nopts.Port = int(port)
			}
		} else {
			nopts, err = server.ProcessConfigFile(Nats)
		}
		if err == nil {
			ns, err := server.NewServer(nopts)
			if err != nil {
				logger.Console.Panic().Panicln(err)
			}
			signal.Reset() // remove nats-server signal notifier which calls os.Exit(0)
			signal.Notify(cmd.Interrupt, os.Interrupt)
			ns.Start()
			opts.Address = ns.ClientURL()
			const name = "nats-server"
			defer func() {
				logger.Console.Infoln(name, "shutting down...")
				ns.Shutdown()
				ns.WaitForShutdown()
			}()
			cmd.WaitForReady(&logger.Console, name, ns, cmd.ConnectTimeout)
			logger.Console.Infoln(name, "ready", opts.Address)
		}
		if err != nil {
			logger.Console.Panic().Panicln(err)
		}
	}
	cmd.Run(opts)
}
