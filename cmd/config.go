package cmd

import (
	_ "embed"
	"fmt"
	"io"
	"os"
	"strings"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"github.com/santhosh-tekuri/jsonschema/v5"
	_ "github.com/santhosh-tekuri/jsonschema/v5/httploader"
	"gopkg.in/yaml.v3"
)

type ConfigId struct {
	NsId, Uuid      *protocol.Uuid
	Namespace, Name string
}

func (id *ConfigId) UnmarshalYAML(unmarshal func(any) error) (err error) {
	m := map[string]any{}
	if err = unmarshal(&m); err == nil {
		if len(m) != 0 {
			ns, ok := m["namespace"].(string)
			var nsId *protocol.Uuid
			if ok {
				n := decode(protocol.NilUuid, ns)
				nsId = &n
			}
			name, _ := m["name"].(string)
			id.NsId, id.Namespace, id.Name = nsId, ns, name
		}
	} else {
		var s string
		if err = unmarshal(&s); err == nil {
			var uuid protocol.Uuid
			if uuid, err = protocol.ParseUuid(s); err == nil {
				id.Uuid = &uuid
			}
		}
	}
	return
}

type ConfigService struct {
	System       *ConfigId            `yaml:"system,omitempty"`
	Subsystem    *ConfigId            `yaml:"subsystem,omitempty"`
	Capabilities map[string]*ConfigId `yaml:"capabilities,omitempty"`
	Components   map[string]*ConfigId `yaml:"components,omitempty"`
	Topics       map[string]Topic     `yaml:"topics,omitempty"`
}

type ConfigPlatform struct {
	System   *ConfigId                `yaml:"system"`
	Services map[string]ConfigService `yaml:"services"`
	Topics   map[string]Topic         `yaml:"topics"`
}

type Config struct {
	MaxConnections uint32            `yaml:"max_connections"`
	Platform       *ConfigPlatform   `yaml:"platform,omitempty"`
	Schema         map[string]string `yaml:"schema,omitempty"`
}

type Topic struct {
	Message string `yaml:"message"`
	Topic   string `yaml:"topic"`
}

var (
	//go:embed config.json
	configSchema string
	configJsons  *jsonschema.Schema = func() *jsonschema.Schema {
		c := jsonschema.NewCompiler()
		c.LoadURL = func(s string) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(configSchema)), nil }
		return c.MustCompile("")
	}()
)

func decode(nsId protocol.Uuid, name string) protocol.Uuid {
	u, err := protocol.ParseUuid(name)
	if err != nil {
		u = protocol.Uuid5(nsId, name)
	}
	return u
}

func mapId(nsId protocol.Uuid, k *string, id ConfigId) protocol.Uuid {
	if id.Uuid != nil {
		return *id.Uuid
	} else if id.NsId != nil {
		nsId = *id.NsId
	}
	name := id.Name
	if name == "" && k != nil {
		name = *k
	}
	return decode(nsId, name)
}

func mapFn[K comparable, T any, U any](m map[K]T, fn func(K, T) U) map[K]U {
	x := make(map[K]U, len(m))
	for k, v := range m {
		x[k] = fn(k, v)
	}
	return x
}

func loadPlatform(c ConfigPlatform) (p *dacal.Platform, err error) {
	system := mapId(protocol.NilUuid, nil, *c.System)
	p = &dacal.Platform{
		System:      system,
		SystemLabel: c.System.Name,
		Services: mapFn(c.Services, func(k string, v ConfigService) dacal.Service {
			sysUuid, sysName := system, c.System.Name
			if v.System != nil {
				sysUuid, sysName = mapId(protocol.NilUuid, nil, *v.System), v.System.Name
			}
			var subsys *protocol.Uuid
			if v.Subsystem != nil {
				u := mapId(sysUuid, nil, *v.Subsystem)
				subsys = &u
			}
			topics := map[string]dacal.Topic{}
			for k, v := range v.Topics {
				topics[k] = dacal.Topic{
					Message: v.Message,
					Topic:   v.Topic,
				}
			}
			return dacal.Service{
				Uuids: protocol.Identifiers{
					System:       sysUuid,
					Service:      decode(system, k),
					Subsystem:    subsys,
					Capabilities: mapFn(v.Capabilities, func(k string, id *ConfigId) protocol.Uuid { return mapId(sysUuid, &k, *id) }),
					Components:   mapFn(v.Components, func(k string, id *ConfigId) protocol.Uuid { return mapId(sysUuid, &k, *id) }),
				},
				SystemLabel: sysName,
				Topics:      topics,
			}
		}),
		Topics: map[string]dacal.Topic{},
	}
	msgs := map[string]string{}
	for k, v := range c.Topics {
		p.Topics[k] = dacal.Topic{
			Message: v.Message,
			Topic:   v.Topic,
		}
		if msg, ok := msgs[v.Topic]; ok && msg != v.Message {
			err = fmt.Errorf(`inconsistent messages "%s" and "%s" of platform topic "%s→%s"`, msg, v.Message, k, v.Topic)
			return
		} else {
			msgs[v.Topic] = v.Message
		}
	}
	for name, s := range c.Services {
		for k, v := range s.Topics {
			if msg, ok := msgs[v.Topic]; ok && msg != v.Message {
				err = fmt.Errorf(`inconsistent messages "%s" and "%s" of service "%s" topic "%s→%s"`, msg, v.Message, name, k, v.Topic)
				return
			} else {
				msgs[v.Topic] = v.Message
			}
		}
	}
	return
}

func loadConfig(s string, opts *dacal.Options) (err error) {
	b, c := []byte(s), Config{}
	if err = yaml.Unmarshal(b, &c); err != nil {
		if b, err = os.ReadFile(s); err == nil {
			err = yaml.Unmarshal(b, &c)
		}
	}
	if err == nil {
		opts.MaxConnections = c.MaxConnections
		m := map[string]any{}
		if err = yaml.Unmarshal(b, &m); err == nil {
			if err = configJsons.Validate(m); err == nil {
				if c.Platform != nil {
					opts.Platform, err = loadPlatform(*c.Platform)
				}
				if err == nil {
					opts.Jsons = map[string]*jsonschema.Schema{}
					for name, url := range c.Schema {
						var sch *jsonschema.Schema
						if sch, err = jsonschema.Compile(url); err != nil {
							break
						}
						opts.Jsons[name] = sch
					}
				}
			}
		}
	}
	return
}
