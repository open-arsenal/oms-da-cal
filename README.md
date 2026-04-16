# Description

`da-cal` is an implementation of the Language Agnostic Critical Abstraction Layer (LA-CAL) compliant to OWP version 1.0.

`da-cal` supports two transportation technologies, [NATS](https://nats.io).

## Contact

Please use the following email for any questions, support, or feedback: TODO

# Prerequisites

`da-cal` requires either a NATS server or ActiveMQ broker to use as its transport.

Port 80 is the default bind used by the `da-cal` WebSocket server. This value may be changed with the `-port` command line flag.

## NATS

`da-cal` includes an embedded NATS server which, by default, will start unless an external server is specified via the `-nats` command line option.

Port 4222 is the default bind used by the `da-cal` embedded NATS server. This value may be changed with the `-nats` command line flag.

For instance, `da-cal -nats :4223` will run the embedded NATS server on port 4223. Running `da-cal -nats nats://localhost:4222` will connect `da-cal` to an already running NATS server on port 4222.

### Command Line Flags Usage

Flag | Description
-- | --
`-conf` | config file or yaml text (required, string)
`-debug` | enable debug logging (optional, switch)
`-h`, `-help` | prints the usage and exits (optional, switch)
`-host` | server host address (optional, string, default "0.0.0.0")
`-nats` | nats server url or embedded nats server config file or port (optional, string, default ":4222" if embed otherwise "nats://127.0.0.1:4222")
`-port` | websocket server port (optional, uint, default 80)
`-subject-prefix` | nats subject prefix (optional, string, default "cal.message.")
`-trace` | enable trace logging (optional, switch)
`-version` | prints the version and exits (optional, switch)

<div class="page-break"></div>

# Configuration

The configuration of `da-cal` must be provided via the `-conf` command line argument. You may provide either YAML text or a file path. As an example, the following represents the minimal configuration necessary to run `da-cal`, assuming that `/path/to/schema.json` represents a valid JSON schema file: <code style="white-space: pre">da-cal -conf "schema:\n  '&lt;schema version>': /path/to/schema.json"</code> (note the two spaces after `\n`). You may also configure via a YAML file: `da-cal -conf /path/to/conf.yaml`.

## YAML Format

The configuration file for `da-cal` contains the following fields:

```yaml
max_connections: The maximum number of concurrent websockets allowed (optional, int, default 1000)
platform: # The descriptor of the OMS Platform (optional)
  system: # The system ID containing the following fields, or a UUID string (optional)
    namespace: The namespace of the version 5 UUID (required)
    name: The name of the version 5 UUID (required)
  services: # The Services recognized (optional)
    system: # The System of this Service containing the following fields, or a UUID string (optional)
      namespace: The namespace of the namespace ID of the System (required, if not a UUID string)
      name: The name of the namespace ID of the System (required, if not a UUID string)
    subsystem: # The Subsystem of this Service containing the following fields, or a UUID string (optional)
      namespace: The namespace of the version 5 UUID (optional)
      name: The name of the version 5 UUID (required, if not a UUID string)
    capabilities: # A map of the Capabilities of this Service (optional)
      '<capability name>': # The UUID of this Capability containing the following fields, or a UUID string (required)
        namespace: The namespace of the version 5 UUID (required, if not a UUID string)
    components: # A map of the Components of this Service (optional)
      '<component name>': # The UUID of this Component containing the following fields, or a UUID string (required)
        namespace: The namespace of the version 5 UUID (required, if not a UUID string)
    topics: # The mapped topics of this Service; topics not mapped by this object or a Platform topic must match the message name of the element (optional)
      '<client topic>': # A client topic of this Service (required)
        message: The message name that this topic accepts (required)
        topic: The internal topic name (required)
  topics: # The mapped topics of all Services of this Platform; topics not mapped by this object or a Service topic must match the message name of the element (optional)
    '<client topic>': # A client topic of all Services of this Platform (required)
      message: The message name that this topic accepts (required)
      topic: The internal topic name (required)
schema: # A map of OMS Schema versions to file paths, must have at least one schema (required)
  '<schema version>': The JSON schema file path (required)
```

<div class="page-break"></div>

## Example Configuration

```yaml
max_connections: 100
platform:
  system:
    namespace: https://www.example.com
    name: 123AB
  services:
    Service 1:
      system: 5d2faaa2-eb11-11eb-9a03-0242ac130003
      topics:
        ServiceStatus:
          message: ServiceStatus
          topic: MyServiceStatus
        OtherMessage:
          message: OtherMessage
          topic: MyOtherMessage
    Service 2:
      system:
        namespace: https://www.example.com
        name: 456CD
      subsystem:
        name: Subsystem 2
    Service 3:
      subsystem:
        namespace: https://www.example.org
        name: Subsystem 3
    Service 4:
      capabilities:
        Capability 1: {}
        Capability 2: {}
        Capability 3: fd48cfd4-7cf0-4d07-99dc-7293c0144b11
      components:
        Component 1: {}
        Component 2:
          namespace: https://www.example.com/123AB
    Service 5: {}
  topics:
    Entity:
      message: Entity
      topic: MyEntity
schema:
  '002.2': myschema.json
```

# Building

## Application

### Bash

```bash
go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`"
```

```bash
env GOOS=linux GOARCH=amd64 go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" -o ./release/da-cal-`git describe --tag`.linux-amd64
env GOOS=linux GOARCH=arm64 go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" -o ./release/da-cal-`git describe --tag`.linux-arm64
env GOOS=windows GOARCH=amd64 go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" -o ./release/da-cal-`git describe --tag`.windows-amd64.exe
```

### PowerShell

```powershell
go build -ldflags "-X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())"
```

```powershell
$env:GOOS="windows"; $env:GOARCH="amd64"; go build -trimpath -ldflags "-s -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" -o "da-cal-$(if ((git describe --tag).Trim() -match '^v([0-9]+\.[0-9]+\.[0-9]+).*$') { $Matches[1] }).windows-amd64.exe"
$env:GOOS="linux"; $env:GOARCH="amd64"; go build -trimpath -ldflags "-s -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" -o "da-cal-$(if ((git describe --tag).Trim() -match '^v([0-9]+\.[0-9]+\.[0-9]+).*$') { $Matches[1] }).linux-amd64"
$env:GOOS="linux"; $env:GOARCH="arm64"; go build -trimpath -ldflags "-s -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" -o "da-cal-$(if ((git describe --tag).Trim() -match '^v([0-9]+\.[0-9]+\.[0-9]+).*$') { $Matches[1] }).linux-arm64"
```

## Embedded NATS

### Bash

```bash
go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" "embed/embed.go"
```

```bash
env GOOS=linux GOARCH=amd64 go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" -o ./release/da-cal-`git describe --tag`.linux-amd64 "embed/embed.go"
env GOOS=linux GOARCH=arm64 go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" -o ./release/da-cal-`git describe --tag`.linux-arm64 "embed/embed.go"
env GOOS=windows GOARCH=amd64 go build -ldflags "-extldflags '-static' -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=`git describe --tag` -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=`date -u +'%Y-%m-%dT%TZ'`" -o ./release/da-cal-`git describe --tag`.windows-amd64.exe "embed/embed.go"
```

### PowerShell

```powershell
go build -ldflags "-X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" "embed/embed.go"
```

```powershell
$env:GOOS="windows"; $env:GOARCH="amd64"; go build -trimpath -ldflags "-s -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" -o "da-cal-$(if ((git describe --tag).Trim() -match '^v([0-9]+\.[0-9]+\.[0-9]+).*$') { $Matches[1] }).windows-amd64.exe" "embed/embed.go"
$env:GOOS="linux"; $env:GOARCH="amd64"; go build -trimpath -ldflags "-s -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" -o "da-cal-$(if ((git describe --tag).Trim() -match '^v([0-9]+\.[0-9]+\.[0-9]+).*$') { $Matches[1] }).linux-amd64" "embed/embed.go"
$env:GOOS="linux"; $env:GOARCH="arm64"; go build -trimpath -ldflags "-s -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildDate=$((Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")) -X gitlab.com/AirForceSoftwareDirectorate/DA-CAL/cmd.BuildVer=$((git describe --tag).Trim())" -o "da-cal-$(if ((git describe --tag).Trim() -match '^v([0-9]+\.[0-9]+\.[0-9]+).*$') { $Matches[1] }).linux-arm64" "embed/embed.go"
```

## README

	$env:PUPPETEER_SKIP_DOWNLOAD=1
	npm i -g md-to-pdf
	md-to-pdf README.md --stylesheet pdf/pdf-print.css --config-file pdf/pdf-options.js
