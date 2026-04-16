package cmd

import (
	_ "embed"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"

	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/dacal"
	"gitlab.com/AirForceSoftwareDirectorate/DA-CAL/protocol"
	"github.com/santhosh-tekuri/jsonschema/v5"
	"gopkg.in/yaml.v3"
)

//go:embed example_conf.yaml
var exampleConfYaml []byte

func loadConfigPlatform(t *testing.T, s string) ConfigPlatform {
	t.Helper()
	c := ConfigPlatform{}
	err := yaml.Unmarshal([]byte(s), &c)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLoadConfigErrors(t *testing.T) {
	t.Run("Load YAML", func(t *testing.T) {
		if err := loadConfig("first: {}\n  second: {}   third: {}\n", &dacal.Options{}); err == nil {
			t.Error("did not error")
		}
	})
	t.Run("Load File", func(t *testing.T) {
		if err := loadConfig("notReal.yaml", &dacal.Options{}); err == nil {
			t.Error("did not error")
		}
		if err := loadConfig("schema:\n  '002.2': notReal.json\n", &dacal.Options{}); err == nil {
			t.Error("did not error")
		}
	})
}

func setupLoadURL(t *testing.T) {
	loadUrl := jsonschema.LoadURL
	t.Cleanup(func() { jsonschema.LoadURL = loadUrl })
	jsonschema.LoadURL = func(s string) (io.ReadCloser, error) {
		if strings.HasSuffix(s, "myschema.json") {
			const schText = `{ "$schema": "http://json-schema.org/draft-07/schema", "type": "object" }`
			return io.NopCloser(strings.NewReader(schText)), nil
		}
		return loadUrl(s)
	}
}

func TestLoadConfig(t *testing.T) {
	setupLoadURL(t)
	const confText = `
platform:
  system:
    namespace: https://www.example.com
    name: 123AB
  services:
    Service 1:
      topics:
        ServiceStatus:
          message: ServiceStatus
          topic: MyServiceStatus
        OtherMessage:
          message: OtherMessage
          topic: MyOtherMessage
schema:
  '002.2': myschema.json
`
	for i := 0; i < 2; i++ {
		opts := &dacal.Options{}
		var err error
		if i == 0 {
			err = loadConfig(confText, opts)
		} else {
			var confFile *os.File
			confFile, err = os.CreateTemp("", "test_config.yaml")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Remove(confFile.Name()) })
			_, err = confFile.WriteString(confText)
			if err != nil {
				t.Fatal(err)
			}
			err = loadConfig(confFile.Name(), opts)
		}
		if err != nil {
			t.Fatal(err)
		}
		if opts.Platform == nil {
			t.Error("want non-nil platform")
		} else {
			nsId := protocol.Uuid5(protocol.NilUuid, "https://www.example.com")
			wantLabel := "123AB"
			wantSys := protocol.Uuid5(nsId, wantLabel)
			if opts.Platform.System != wantSys {
				t.Errorf("wrong system; want %v, got %v", wantSys, opts.Platform.System)
			}
			if opts.Platform.SystemLabel != wantLabel {
				t.Errorf("wrong system label; want %v, got %v", wantLabel, opts.Platform.SystemLabel)
			}
			ser := opts.Platform.Services["Service 1"]
			if ser.SystemLabel != wantLabel {
				t.Errorf("wrong system label; want %v, got %v", wantLabel, ser.SystemLabel)
			}
			topics := ser.Topics
			if len(topics) != 2 {
				t.Error("wrong number of topics; want 2, got", len(topics))
			} else {
				wantTopic := "MyServiceStatus"
				if gotTopic := topics["ServiceStatus"]; gotTopic.Topic != wantTopic {
					t.Errorf("wrong topic for service status; want %v, got %v", wantTopic, gotTopic)
				}
				wantTopic = "MyOtherMessage"
				if gotTopic := topics["OtherMessage"]; gotTopic.Topic != wantTopic {
					t.Errorf("wrong topic for other message; want %v, got %v", wantTopic, gotTopic)
				}
			}
		}
		if len(opts.Jsons) != 1 {
			t.Error("want one json schema, got", len(opts.Jsons))
		} else {
			const ver = "002.2"
			_, ok := opts.Jsons[ver]
			if !ok {
				t.Error("no schema for version", ver)
			}
		}
	}
}

func TestLoadPlatform(t *testing.T) {
	nsId := protocol.Uuid5(protocol.NilUuid, "https://www.example.com")
	systemUuid := protocol.Uuid5(nsId, "123AB")
	uuidStr := "5d2faaa2-eb11-11eb-9a03-0242ac130003"
	wantUuid, err := protocol.ParseUuid(uuidStr)
	if err != nil {
		t.Fatal(err)
	}
	uuidStr = `"` + uuidStr + `"`
	t.Run("File", func(t *testing.T) {
		c := Config{}
		err = yaml.Unmarshal(exampleConfYaml, &c)
		if err != nil {
			t.Fatal(err)
		} else if c.Platform == nil {
			t.Fatal("want non-nil platform")
		}
		pltf, err := loadPlatform(*c.Platform)
		if err != nil {
			t.Fatal(err)
		}
		t.Run("Top-Level System", func(t *testing.T) {
			if pltf.System != systemUuid {
				t.Errorf("wrong top-level system uuid; want %v, got %v", systemUuid, pltf.System)
			}
			wantLabel := "123AB"
			if pltf.SystemLabel != wantLabel {
				t.Errorf("wrong top-level system label; want %v, got %v", wantLabel, pltf.SystemLabel)
			}
		})
		t.Run("Service 1", func(t *testing.T) {
			wantTopics := map[string]dacal.Topic{
				"ServiceStatus": {
					Message: "ServiceStatus",
					Topic:   "MyServiceStatus",
				},
				"OtherMessage": {
					Message: "OtherMessage",
					Topic:   "MyOtherMessage",
				},
			}
			service1 := pltf.Services["Service 1"]
			if !reflect.DeepEqual(service1.Topics, wantTopics) {
				t.Errorf("wrong topics; want %v, got %v", wantTopics, service1.Topics)
			}
			wantLabel := ""
			if service1.SystemLabel != wantLabel {
				t.Errorf("wrong system label; want %v, got %v", wantLabel, service1.SystemLabel)
			}
			if service1.Uuids.Subsystem != nil || len(service1.Uuids.Capabilities) != 0 || len(service1.Uuids.Components) != 0 {
				t.Error("wrong primary controller, subsystem, capabilities, or components")
			}
		})
		t.Run("Service 2", func(t *testing.T) {
			service2 := pltf.Services["Service 2"]
			wantLabel := "456CD"
			nsId := protocol.Uuid5(protocol.NilUuid, "https://www.example.com")
			wantSys := protocol.Uuid5(nsId, wantLabel)
			if service2.Uuids.System != wantSys {
				t.Errorf("wrong system; want %v, got %v", wantSys, service2.Uuids.System)
			}
			if service2.SystemLabel != wantLabel {
				t.Errorf("wrong system label; want %v, got %v", wantLabel, service2.SystemLabel)
			}
			wantSubsys := protocol.Uuid5(wantSys, "Subsystem 2")
			if wantSubsys != *service2.Uuids.Subsystem {
				t.Errorf("wrong subsystem; want %v, got %v", wantSubsys, *service2.Uuids.Subsystem)
			}
			if len(service2.Topics) != 0 || len(service2.Uuids.Capabilities) != 0 || len(service2.Uuids.Components) != 0 {
				t.Error("wrong topics, capabilities, or components")
			}
		})
		t.Run("Service 3", func(t *testing.T) {
			service3 := pltf.Services["Service 3"]
			sfId := protocol.Uuid5(protocol.NilUuid, "https://www.example.org")
			wantSubsys := protocol.Uuid5(sfId, "Subsystem 3")
			if wantSubsys != *service3.Uuids.Subsystem {
				t.Errorf("wrong subsystem; want %v, got %v", wantSubsys, *service3.Uuids.Subsystem)
			}
			if len(service3.Topics) != 0 || len(service3.Uuids.Capabilities) != 0 || len(service3.Uuids.Components) != 0 {
				t.Error("wrong topics, capabilities, or components")
			}
		})
		t.Run("Service 7", func(t *testing.T) {
			wantCaps := map[string]protocol.Uuid{"Capability 1": protocol.Uuid5(systemUuid, "Capability 1"),
				"Capability 2": protocol.Uuid5(systemUuid, "Capability 2")}
			service7 := pltf.Services["Service 7"]
			if !reflect.DeepEqual(service7.Uuids.Capabilities, wantCaps) {
				t.Errorf("wrong capabilities; want %v, got %v", wantCaps, service7.Uuids.Capabilities)
			}
			comp2NsId := protocol.Uuid5(protocol.NilUuid, "https://www.example.com/123AB")
			wantComps := map[string]protocol.Uuid{"Component 1": protocol.Uuid5(systemUuid, "Component 1"),
				"Component 2": protocol.Uuid5(comp2NsId, "Component 2")}
			if !reflect.DeepEqual(service7.Uuids.Components, wantComps) {
				t.Errorf("wrong components; want %v, got %v", wantComps, service7.Uuids.Components)
			}
			wantSubsys := protocol.Uuid5(systemUuid, "Subsystem 7")
			if wantSubsys != *service7.Uuids.Subsystem {
				t.Errorf("wrong subsystem; want %v, got %v", wantSubsys, *service7.Uuids.Subsystem)
			}
			if len(service7.Topics) != 0 {
				t.Error("wrong topics; want none, got", service7.Topics)
			}
		})
	})
	t.Run("Top-Level System", func(t *testing.T) {
		format := `{"system":%v,"services":{"a":{}}}`
		pltf, err := loadPlatform(loadConfigPlatform(t, fmt.Sprintf(format, uuidStr)))
		if err != nil {
			t.Fatal(err)
		}
		if wantUuid != pltf.System {
			t.Errorf("wrong system uuid; want %v, got %v", wantUuid, pltf.System)
		}
		wantLabel := ""
		if wantLabel != pltf.SystemLabel {
			t.Errorf("wrong system label; want %v, got %v", wantLabel, pltf.SystemLabel)
		}
	})
	t.Run("Service System", func(t *testing.T) {
		format := `{"system":{"namespace":"da-cal","name":"Test"},"services":{"Service":{"system":%v}}}`
		pltf, err := loadPlatform(loadConfigPlatform(t, fmt.Sprintf(format, uuidStr)))
		if err != nil {
			t.Fatal(err)
		}
		ser := pltf.Services["Service"]
		if wantUuid != ser.Uuids.System {
			t.Errorf("wrong system uuid; want %v, got %v", wantUuid, ser.Uuids.System)
		}
		wantLabel := ""
		if wantLabel != ser.SystemLabel {
			t.Errorf("wrong system label; want %v, got %v", wantLabel, ser.SystemLabel)
		}
	})
	t.Run("System UUIDs", func(t *testing.T) {
		format := `{"system":{"namespace":"da-cal","name":"Test"},"services":{"Service":{"system":{"namespace":"https://www.example.com","name":"System"}}}}`
		_, err = loadPlatform(loadConfigPlatform(t, format))
		if err != nil {
			t.Fatal("error loading system uuid from namespace and name", err)
		}
		format = `{"system":{"namespace":"da-cal","name":"Test"},"services":{"Service":{"system":%v}}}`
		c := ConfigPlatform{}
		err := yaml.Unmarshal([]byte(fmt.Sprintf(format, 1)), &c)
		if err == nil {
			t.Error("want error when loading invalid system")
		}
	})
	t.Run("Service Subsystem", func(t *testing.T) {
		format := `{"system":{"namespace":"da-cal","name":"Test"},"services":{"Service":{"subsystem":%v}}}`
		pltf, err := loadPlatform(loadConfigPlatform(t, fmt.Sprintf(format, uuidStr)))
		if err != nil {
			t.Fatal("error loading subsystem uuid", err)
		}
		ser := pltf.Services["Service"]
		if ser.Uuids.Subsystem == nil {
			t.Error("wrong subsystem; got nil")
		} else if wantUuid != *ser.Uuids.Subsystem {
			t.Errorf("wrong subsystem; want %v, got %v", wantUuid, *ser.Uuids.Subsystem)
		}
		c := ConfigPlatform{}
		err = yaml.Unmarshal([]byte(fmt.Sprintf(format, 1)), &c)
		if err == nil {
			t.Error("want error when loading invalid subsystem")
		}
	})
}

func TestLoadBadConfig(t *testing.T) {
	setupLoadURL(t)
	const badConfText = `
platform:
  system:
    namespace: https://www.example.com
    name: 123AB
  services:
    Service 1:
      topics:
        ServiceStatus:
          message: ServiceStatus
          topic: MyServiceStatus
        OtherMessage:
          message: OtherMessage
          topic: MyOtherMessage
        BadTopic:
          message: BadMessage
          topic: MyOtherMessage
  %s
schema:
  '002.2': myschema.json
`
	if err := loadConfig(fmt.Sprintf(badConfText, `topics:
    MyOtherMessage2:
      message: OtherMessage
      topic: MyOtherMessage
    BadMessage:
      message: BadMessage
      topic: MyOtherMessage
`), &dacal.Options{}); err == nil {
		t.Error("config with bad platform topics did not error")
	}
	if err := loadConfig(fmt.Sprintf(badConfText, `topics:
    BadTopic:
      message: BadMessage
      topic: MyOtherMessage
`), &dacal.Options{}); err == nil {
		t.Error("config with bad platform and service topics did not error")
	}
	if err := loadConfig(fmt.Sprintf(badConfText, ""), &dacal.Options{}); err == nil {
		t.Error("config with bad service topics did not error")
	}
}
