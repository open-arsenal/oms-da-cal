package natstransport

import (
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/transport"
	"github.com/nats-io/nats.go"
)

const MessageSubjectPrefix = "cal.message."

var SubjectPrefix string

type Conn struct {
	nc *nats.Conn
}

func New(nc *nats.Conn) *Conn {
	return &Conn{nc: nc}
}

func (n *Conn) Close() error {
	n.nc.Close()
	return nil
}

func (n *Conn) GroupSubscribe(topic string, group string, fn func([]byte)) (transport.Sub, error) {
	return n.nc.QueueSubscribe(topic, group, func(msg *nats.Msg) {
		fn(msg.Data)
	})
}

func (n *Conn) IsConnected() bool {
	return n.nc.IsConnected()
}

func (n *Conn) Publish(topic string, b []byte) error {
	return n.nc.Publish(topic, b)
}

func (n *Conn) PublishString(topic, data string) error {
	return n.nc.Publish(topic, []byte(data))
}

func (n *Conn) Subscribe(topic string, fn func([]byte)) (transport.Sub, error) {
	return n.nc.Subscribe(topic, func(msg *nats.Msg) {
		fn(msg.Data)
	})
}

func (n *Conn) Underlying() any {
	return n.nc
}

func Connect(url string) (conn transport.Conn, err error) {
	var nc *nats.Conn
	nc, err = nats.Connect(url)
	if err == nil {
		conn = &Conn{nc: nc}
	}
	return
}
