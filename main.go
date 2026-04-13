package main

import (
	"flag"
	"os"
	"os/signal"

	"github.com/da-cal/da-cal/cmd"
	"github.com/da-cal/da-cal/dacal"
	"github.com/da-cal/da-cal/transport/natstransport"
	"github.com/nats-io/nats.go"
)

var Nats string

func init() {
	flag.StringVar(&Nats, "nats", nats.DefaultURL, "nats server url")
	flag.StringVar(&natstransport.SubjectPrefix, "subject-prefix", natstransport.MessageSubjectPrefix, "nats subject prefix")
}

func main() {
	flag.Parse()
	signal.Notify(cmd.Interrupt, os.Interrupt)
	cmd.Run(&dacal.Options{
		Host:    cmd.Host,
		Port:    cmd.Port,
		Address: Nats,
		Dialer:  natstransport.Connect,
	})
}
