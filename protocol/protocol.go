package protocol

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal/logger"
)

const (
	Subprotocol = "owp"
	Version     = "1.0"
)

const (
	Init  = "INIT"
	Pub   = "PUB"
	Sub   = "SUB"
	Unsub = "UNSUB"
	Msg   = "MSG"
	Info  = "INFO"
	Err   = "-ERR"
	Ok    = "+OK"
)

var (
	ErrUnsupportedVersion = Error{Message: "Unsupported-Version"}
	ErrUnsupportedSchema  = Error{Message: "Unsupported-Schema"}
	ErrUnsupportedService = Error{Message: "Unsupported-Service"}
	ErrIllegalArgument    = Error{Message: "Illegal-Argument"}
	ErrIllegalOperation   = Error{Message: "Illegal-Operation"}
	ErrIllegalState       = Error{Message: "Illegal-State"}
	ErrInternalError      = Error{Message: "Internal-Error"}
	ErrInvalidMessage     = Error{Message: "Invalid-Message"}
)

var (
	ErrUuidLength  = errors.New("wrong length for uuid string")
	ErrUuidVariant = errors.New("disallowed uuid version")
	ErrUuidVersion = errors.New("disallowed uuid variant")
)

var (
	subIdPattern    = regexp.MustCompile(`^[A-Za-z0-9_\-.]+$`)
	subTopicPattern = subIdPattern
	subGroupPattern = subIdPattern
	pubTopicPattern = subIdPattern
)

type Operation interface {
	Bytes() []byte
}

type Payload struct {
	String string
	Json   map[string]any
}

type Publication struct {
	Topic string
	Payload
}

type AllSubscription struct {
	Id string
}

type Subscription struct {
	Id          string
	MessageName string
	Topic       string
	Group       *string
}

type Message struct {
	Payload
	Id string
}

type Okay struct{}

type Error struct {
	Message string
	Details string
}

func (e Error) Is(err *Error) bool {
	return err != nil && e.Message == err.Message
}

func (e Error) FormatDetails(format string, v ...any) Error {
	return Error{Message: e.Message, Details: fmt.Sprintf(format, v...)}
}

func (e Error) Ptr() *Error {
	return &e
}

type Unsubscribe struct {
	Id string
}

type Uuid [16]byte

type Initialize struct {
	Versions []string `json:"versions"`
	Schema   string   `json:"schema"`
	Verbose  *bool    `json:"verbose,omitempty"`
	Id       string   `json:"service_id"`
}

func (i *Initialize) UnmarshalJSON(data []byte) (err error) {
	m := make(map[string]any)
	if err = json.Unmarshal(data, &m); err == nil {
		if v, ok := m["versions"]; ok {
			if vs, ok := v.([]any); ok && len(vs) > 0 {
				versions := []string{}
				for _, v := range vs {
					version, vok := v.(string)
					if !vok {
						ok = false
						break
					}
					versions = append(versions, version)
				}
				if ok {
					if s, ok := m["schema"]; ok {
						if schema, ok := s.(string); ok {
							verbose := true
							if v, ok := m["verbose"]; ok {
								verbose, ok = v.(bool)
								if !ok {
									return errors.New("must provide bool value for optional key `verbose` in JSON text")
								}
							}
							if s, ok := m["service_id"]; ok {
								if id, ok := s.(string); ok {
									i.Versions = versions
									i.Schema = schema
									i.Verbose = &verbose
									i.Id = id
									return
								}
							}
							return errors.New("must provide string value for required key `service_id` in JSON text")
						}
					}
					return errors.New("must provide string value for required key `schema` in JSON text")
				}
			}
		}
		err = errors.New("must provide array of strings value for required key `versions` in JSON text")
	}
	return
}

type Information struct {
	Version     string      `json:"version"`
	Id          string      `json:"server_id"`
	Uuids       Identifiers `json:"uuids"`
	SystemLabel string      `json:"system_label"`
	ConnectUrls []*url.URL  `json:"connect_urls,omitempty"`
}

type Identifiers struct {
	System       Uuid            `json:"system"`
	Service      Uuid            `json:"service"`
	Subsystem    *Uuid           `json:"subsystem,omitempty"`
	Capabilities map[string]Uuid `json:"capabilities,omitempty"`
	Components   map[string]Uuid `json:"components,omitempty"`
}

// Not a protocol operation, but signals closure of the underlying connection
type Close struct {
	Code int
	Text string
	err  error
}

var (
	CloseNormalClosure       = Close{Code: StatusNormalClosure, Text: "Normal Closure"}
	CloseGoingAway           = Close{Code: StatusGoingAway, Text: "Going Away"}
	CloseUnsupportedData     = Close{Code: StatusUnsupportedData, Text: "Unsupported Data"}
	CloseAbnormalClosure     = Close{Code: StatusAbnormalClosure, Text: "Abnormal Closure"}
	ClosePolicyViolation     = Close{Code: StatusPolicyViolation, Text: "Policy Violation"}
	CloseInternalServerError = Close{Code: StatusInternalServerError, Text: "Internal Server Error"}
	NilUuid                  = Uuid{}
)

func Uuid4() Uuid {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return Uuid(*(*[16]byte)(b))
}

func Uuid5(nsId Uuid, name string) Uuid {
	h := sha1.New()
	h.Write(nsId[:])
	h.Write([]byte(name))
	b := h.Sum(nil)
	b[6] = (b[6] & 0x0f) | 0x50
	b[8] = (b[8] & 0x3f) | 0x80
	return Uuid(*(*[16]byte)(b[:16]))
}

func (u Uuid) str() string {
	s := hex.EncodeToString(u[:])
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:]
}

func (u Uuid) validate() (err error) {
	ver, variant := u.Version(), u[8]>>6
	if (ver < 1 || ver > 5 || variant != 2) && u != (Uuid{}) {
		switch variant {
		case 2:
			err = fmt.Errorf("%w %v of %s", ErrUuidVersion, ver, u.str())
		default:
			err = fmt.Errorf("%w %v of %s", ErrUuidVariant, variant, u.str())
		}
	}
	return
}

func ParseUuid(s string) (u Uuid, err error) {
	if len(s) == 36 {
		var b []byte
		if b, err = hex.DecodeString(s[:8] + s[9:13] + s[14:18] + s[19:23] + s[24:]); err == nil {
			u = Uuid(*(*[16]byte)(b))
			err = u.validate()
		}
	} else {
		err = fmt.Errorf("%w %v of %s", ErrUuidLength, len(s), s)
	}
	return
}

func (u Uuid) String() string {
	if err := u.validate(); err != nil {
		panic(err.Error())
	}
	return u.str()
}

func (u Uuid) MarshalText() ([]byte, error) {
	return []byte(u.String()), nil
}

func (u *Uuid) UnmarshalText(b []byte) error {
	uuid, err := ParseUuid(string(b))
	if err == nil {
		*u = uuid
	}
	return err
}

func (u Uuid) Version() uint8 {
	return u[6] >> 4
}

func NewPayload(b []byte) (p Payload, err error) {
	p = Payload{String: string(b), Json: map[string]any{}}
	if err = json.Unmarshal(b, &p.Json); err == nil && len(p.Json) != 1 {
		err = fmt.Errorf("want exactly one key, got %v", len(p.Json))
	}
	return
}

func (c Close) Bytes() []byte {
	return nil
}

func (p Publication) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Pub)
	buf.WriteRune(' ')
	buf.WriteString(p.Topic)
	buf.WriteRune(' ')
	buf.WriteString(p.String)
	return buf.Bytes()
}

func (s Subscription) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Sub)
	buf.WriteRune(' ')
	buf.WriteString(s.Id)
	buf.WriteRune(' ')
	buf.WriteString(s.MessageName)
	buf.WriteRune(' ')
	buf.WriteString(s.TopicString())
	if s.Group != nil {
		buf.WriteRune(' ')
		buf.WriteString(*s.Group)
	}
	return buf.Bytes()
}

func (m Message) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Msg)
	buf.WriteRune(' ')
	buf.WriteString(m.Id)
	buf.WriteRune(' ')
	buf.WriteString(m.String)
	return buf.Bytes()
}

func (o Okay) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Ok)
	return buf.Bytes()
}

func (e Error) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Err)
	buf.WriteRune(' ')
	buf.WriteString(e.Message)
	if e.Details != "" {
		buf.WriteRune(' ')
		buf.WriteString(e.Details)
	}
	return buf.Bytes()
}

func (u Unsubscribe) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Unsub)
	buf.WriteRune(' ')
	buf.WriteString(u.Id)
	return buf.Bytes()
}

func (c Initialize) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Init)
	buf.WriteRune(' ')
	b, _ := json.Marshal(c)
	buf.Write(b)
	return buf.Bytes()
}

func (i Information) Bytes() []byte {
	buf := bytes.Buffer{}
	buf.WriteString(Info)
	buf.WriteRune(' ')
	b, _ := json.Marshal(i)
	buf.Write(b)
	return buf.Bytes()
}

func (pub Publication) MessageName() string {
	m := pub.Json
	if mlen := len(m); mlen != 1 {
		logger.Console.Panic().Panicln("bad message name", pub.String)
	}
	var k string
	for k = range m {
		break
	}
	return k
}

func (sub Subscription) MatchesTopic(pub Publication) bool {
	return pub.Topic == sub.Topic && sub.MessageName == pub.MessageName()
}

func (sub Subscription) TopicString() string {
	return sub.Topic
}

func validSubTopic(topic string) bool {
	return subTopicPattern.Match([]byte(topic))
}

func validPubTopic(topic string) bool {
	return pubTopicPattern.Match([]byte(topic))
}

func splitN(bytes []byte, num int) (s [][]byte) {
	start := -1
	for i, x := range bytes {
		if len(s) >= num-1 && start != -1 {
			break
		}
		switch x {
		case ' ', '\t':
			if start != -1 {
				s = append(s, bytes[start:i])
				start = -1
			}
		default:
			if start == -1 {
				start = i
			}
		}
	}
	if start != -1 {
		s = append(s, bytes[start:])
	}
	return
}

func ParseOp(msgContent []byte) (string, Operation) {
	const errIllOpFmt = "Operation \"%s\" is not one of `INIT`, `PUB`, `SUB`, `UNSUB`"
	ops := splitN(msgContent, 2)
	if len(ops) == 0 {
		return "", ErrIllegalOperation.FormatDetails(errIllOpFmt, msgContent)
	}
	switch string(ops[0]) {
	case Info:
		if len(ops) > 1 {
			info := Information{}
			if err := json.Unmarshal(ops[1], &info); err != nil {
				return Info, ErrIllegalArgument.FormatDetails("JSON text \"%s\" is not valid: %v", ops[1], err)
			}
			return Info, info
		}
		return Info, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `INFO <JSON text>`", msgContent)
	case Pub:
		if len(ops) == 2 {
			if r := splitN(ops[1], 2); len(r) == 2 {
				topic := string(r[0])
				if !validPubTopic(topic) {
					return Pub, ErrIllegalArgument.FormatDetails("Topic \"%s\" must match `%s`", topic, pubTopicPattern)
				}
				p, err := NewPayload(r[1])
				if err != nil {
					return Pub, ErrInvalidMessage.FormatDetails("Message \"%s\" does not conform to the OMS JSON CAL Message Format: %v", r[1], err)
				}
				return Pub, Publication{Topic: topic, Payload: p}
			}
		}
		return Pub, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `PUB <topic> <message>`", msgContent)
	case Sub:
		const errIllArgFmt = "Operation \"%s\" does not match `SUB <subscription id> <message name> <topic> [group]`"
		if len(ops) > 1 {
			r := splitN(ops[1], 4)
			var q *string = nil
			if len(r) == 4 {
				s := string(r[3])
				if !subGroupPattern.MatchString(s) {
					return Sub, ErrIllegalArgument.FormatDetails("Group \"%s\" must match `%s`", s, subGroupPattern)
				}
				q = &s
			} else if len(r) != 3 {
				return Sub, ErrIllegalArgument.FormatDetails(errIllArgFmt, msgContent)
			}
			id := string(r[0])
			topic := string(r[2])
			if !validSubTopic(topic) {
				return Sub, ErrIllegalArgument.FormatDetails("Topic \"%s\" must match `%s`", topic, subTopicPattern)
			} else if !subIdPattern.MatchString(id) {
				return Sub, ErrIllegalArgument.FormatDetails("Subscription id \"%s\" must match `%s`", id, subIdPattern)
			}
			return Sub, Subscription{MessageName: string(r[1]), Topic: topic, Group: q, Id: id}
		}
		return Sub, ErrIllegalArgument.FormatDetails(errIllArgFmt, msgContent)
	case Unsub:
		if len(ops) == 2 {
			id := string(ops[1])
			if !subIdPattern.MatchString(id) {
				return Unsub, ErrIllegalArgument.FormatDetails("Subscription id \"%s\" must match `%s`", id, subIdPattern)
			}
			return Unsub, Unsubscribe{Id: string(id)}
		}
		return Unsub, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `UNSUB <subscription id>`", msgContent)
	case Msg:
		if len(ops) == 2 {
			if r := splitN(ops[1], 2); len(r) == 2 {
				p, err := NewPayload(r[1])
				if err != nil {
					return Msg, ErrInvalidMessage.FormatDetails("Message \"%s\" does not conform to the OMS JSON CAL Message Format: %v", r[1], err)
				}
				return Msg, Message{Payload: p, Id: string(r[0])}
			}
		}
		return Msg, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `MSG <subscription id> <message>`", msgContent)
	case Init:
		if len(ops) == 2 {
			init := Initialize{}
			if err := json.Unmarshal(ops[1], &init); err != nil {
				return Init, ErrIllegalArgument.FormatDetails(`JSON text "%s" is not valid: %v`, ops[1], err)
			}
			return Init, init
		}
		return Init, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `INIT <JSON text>`", msgContent)
	case Ok:
		if len(ops) == 1 {
			return Ok, Okay{}
		}
		return Ok, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `+OK`", msgContent)
	case Err:
		if len(ops) == 2 {
			r := splitN(ops[1], 2)
			err := Error{Message: string(r[0])}
			if len(r) == 2 {
				err.Details = string(r[1])
			}
			return Err, err
		}
		return Err, ErrIllegalArgument.FormatDetails("Operation \"%s\" does not match `-ERR <error message> [details]`", msgContent)
	default:
		return "", ErrIllegalOperation.FormatDetails(errIllOpFmt, ops[0])
	}
}

func IsServerOperation(name string) bool {
	switch name {
	case Info, Msg, Ok, Err:
		return true
	default:
		return false
	}
}

func IsClientOperation(name string) bool {
	switch name {
	case Init, Pub, Sub, Unsub:
		return true
	default:
		return false
	}
}
