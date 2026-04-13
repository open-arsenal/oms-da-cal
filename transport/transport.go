package transport

type Conn interface {
	IsConnected() bool
	Publish(topic string, b []byte) error
	PublishString(topic, data string) error
	GroupSubscribe(topic, group string, fn func([]byte)) (Sub, error)
	Subscribe(topic string, fn func([]byte)) (Sub, error)
	Close() error
	Underlying() any
}

type Sub interface {
	Unsubscribe() error
}
