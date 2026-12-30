# Microservice Framework
This is the shared framework used by the OpenAV device microservices. A device driver supplies the code that talks to one kind of device; the framework turns it into a web service any control system can use:

- Devices are registered once by id, so credentials never appear in a URL.
- The API is described by an OpenAPI document at `/openapi.json`.
- Values are cached and kept fresh by polling the device while it is in use.
- Clients can choose to wait for the real device value, or for a change to be confirmed.
- An optional WebSocket pushes changes as they happen.

This is a fork of [Dartmouth-OpenAV/microservice-framework](https://github.com/Dartmouth-OpenAV/microservice-framework). See [Changes from Dartmouth's OpenAV framework](docs/changes-from-dartmouth.md) for how it differs.

This repository should be added to microservices as a submodule to facilitate pulling changes.

## Using the API
It performs the following:

1. Register a device: `POST /devices` with `{"id": "projector1", "host": "10.0.0.20", "password": "secret"}`.
2. Read a setting: `GET /devices/projector1/power` returns `{"value": "on", "updated": "..."}`.
3. Change a setting: `PUT /devices/projector1/power` with the JSON value `"off"` returns `202 Accepted`.

The setting names and their arguments come from the driver, e.g. `GET /devices/switcher1/videoroute/2` for output 2. See the driver's README.

### Device fields
| Field | Meaning |
|---|---|
| `id` | Your name for the device, used in URLs |
| `host` | Hostname or IPv4 address |
| `port` | Defaults to the driver's port |
| `protocol` | `tcp`, `udp`, `ssh` or `telnet`; leave empty for the driver's default |
| `username`, `password` | Can't contain `\|`, `@` or `:` |
| `passwordEnv` | Environment variable holding the password, instead of `password` |
| `cacheMissWaitMs` | Default cache-miss wait for this device |

Devices can also be loaded at startup from a JSON array, in the file named by `DEVICES_FILE` or in `DEVICES_JSON`. The API never returns a password, and passwords are removed from logs and error messages.

`DEVICES_FILE` is checked for changes every 30 seconds. Devices added to the file are registered, changed ones are updated, and ones removed from the file are removed. Devices registered through the API are left alone.

### When a value isn't cached yet
The first read of a setting has no cached value. By default the GET answers `503` with `Retry-After`, and the device read is queued. To wait for the device instead, send `Prefer: wait=5` (seconds) or `?wait=5000` (milliseconds):

- `200` with the device's value
- `502` if the device read failed
- `504` if the device didn't answer in time; the read stays queued

### Devices that can't be reached
After 3 connection failures in a row, a device is marked offline:

- Reads answer `502` with `{"error": "device offline", "since": "..."}` at once, instead of waiting for a connection timeout.
- While clients keep asking for it, the device is retried in the background: first after 10 seconds, then less and less often, up to every 5 minutes.
- The first successful connection marks it online again.

`GET /devices/{id}` includes the device's `health`: `status` (`online`, `offline` or `unknown`), `lastSuccess` and `lastError`.

### Waiting for a change to be confirmed
A PUT answers `202` as soon as the change is queued. With `Prefer: wait` or `?wait`, it answers once the device has accepted (`200`) or rejected (`502`) the change, or `504` on timeout. When a device rejects a change, its cached value is dropped and read back from the device.

### Other endpoints
| Endpoint | Purpose |
|---|---|
| `GET /devices`, `GET /devices/{id}`, `DELETE /devices/{id}` | List, read and remove devices |
| `GET /devices/{id}/errors` | Read and clear a device's errors |
| `GET /errors` | Read and clear errors not tied to a device |
| `GET /healthz` | Liveness check, never needs the API key |
| `GET /status` | Device counts by status, queue depth, running calls |
| `GET /metrics` | Prometheus metrics: device calls and their duration, devices by status, queue depth, WebSocket clients |
| `GET /info` | Microservice name and framework version |
| `GET /openapi.json` | OpenAPI 3.1 document |

### WebSocket
Set `WEBSOCKET_ENABLED=true` to open `/ws`. Messages are JSON:

- `{"op": "subscribe", "device": "projector1", "endpoints": ["power", "volume/1"]}` sends each value now and whenever it changes. `"*"` subscribes to every cached endpoint of the device.
- `{"op": "get", ...}` and `{"op": "set", ...}` work like GET and PUT, including `"wait"`.
- Every request can carry an `"id"`, echoed in its `{"type": "result"}` reply.

Subscribed endpoints keep being polled while the connection is open. The messages are described in the AsyncAPI document at `/asyncapi.json`.

### Settings
Set these environment variables on the container. Drivers can also set the matching Go variable before calling `framework.Startup()`.

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | `80` | HTTP port |
| `API_KEY` | none | Require this key as `X-API-Key` or `Authorization: Bearer` (or `?token=` on `/ws`) |
| `CACHE_MISS_WAIT_MS` | `0` | Default GET wait on a cache miss |
| `SET_WAIT_MS` | `0` | Default PUT wait for confirmation |
| `CACHE_MISS_WAIT_MAX_MS` | `15000` | Longest wait a client can ask for |
| `DEVICES_FILE`, `DEVICES_JSON` | none | Devices to register at startup |
| `WEBSOCKET_ENABLED` | `false` | Open `/ws` |
| `WEBSOCKET_MAX_CLIENTS` | `50` | WebSocket connection limit |
| `WEBSOCKET_SEND_BUFFER` | `256` | Messages queued per client; a client that falls this far behind is disconnected |
| `WEBSOCKET_PING_S` | `30` | Keepalive ping interval |
| `WEBSOCKET_ALLOWED_ORIGINS` | none | Browser origins allowed to connect, e.g. `panel.example.edu` |
| `DEVICE_CONCURRENCY` | `serial` | `serial` runs one device call at a time across the microservice. `parallel` runs calls for different devices at the same time; only use it with drivers that support it. |
| `MAX_CONCURRENT_DEVICE_CALLS` | `128` | Most device calls running at once in `parallel` mode |
| `OFFLINE_AFTER_FAILURES` | `3` | Connection failures in a row before a device is offline |
| `OFFLINE_RETRY_MAX_S` | `300` | Longest wait between retries of an offline device |
| `DEVICES_FILE_CHECK_S` | `30` | How often `DEVICES_FILE` is checked for changes; `0` turns it off |
| `FUNCTION_STACK_FULL` | `50000` | Queue length that is reported as an error |
| `LOG_LEVEL` | `info` | `error`, `warn`, `info` or `debug` |
| `LOG_FORMAT` | `text` | `text` or `json` |
| `TZ` | `America/New_York` | Time zone of log timestamps |

In `serial` mode, a wait includes time spent behind other devices' calls.

### Logs
At `info`, the log shows startup, device registration, devices going offline and coming back, and errors. The same error for a device is logged at most once a minute, with a count of the repeats. `debug` adds every device call and HTTP request, naming the client from `X-Forwarded-For` when there is one.

## Describing Driver Endpoints
Drivers can describe their endpoints so they appear by name in `/openapi.json`. Endpoints that aren't described still work through the generic `/devices/{id}/{setting}/...` routes.
<pre>
framework.RegisterEndpoint(framework.EndpointSpec{
    Setting:     "videoroute",
    Args:        []string{"output"},
    Description: "Input routed to an output",
    Readable:    true,
    Writable:    true,
    ValueSchema: map[string]interface{}{"type": "string"},
})
</pre>

## File Updates
You can test changes to the framework locally if you are debugging and want to minimize commits to the primary framework file. However, before rolling out any changes to a microservice in production, this repository must be updated. All microservices must then pull the latest changes to the microservice-framework as soon as possible.

### Versions
Whenever a commit is made, please update the version comment at the top of the framework file and `FrameworkVersion` in `framework/openapi.go`.

##### Format: version X.Y.Z

For example: version 1.0.12

- X - Large version change. Only updated when the core structure of the framework is overhauled.
- Y - Medium version change. Updated when a new feature is added. For example, adding UDP or Telnet communications.
- Z - Small version change. Updated every time a commit is made. Fine for small bug fixes or log tweaks.

## Build Using a Local Copy of the Framework
To build locally, run 
<pre>
go mod edit -replace github.com/Dartmouth-OpenAV/microservice-framework=./source/microservice-framework 
</pre>
in the root folder of your project with the go.mod file so that Go references your local framework files.

## Build Using a Pull Request Version of the Framework
In the microservice repo you're testing, make sure you update the .gitmodule with the fork path
<pre>
[submodule "source/microservice-framework"]
    path = source/microservice-framework
    url = https://github.com/mefranklin6/microservice-framework.git
</pre>
Note: This is an actual pull request.  You'll need to specify the url of the one you're testing.

Then in the root of your repo, run:
<pre>
git submodule sync
git submodule update --remote --init
</pre>

## Testing
Run the tests with:
<pre>
bash scripts/test.sh
</pre>
The framework has no go.mod of its own, so the script copies it into a temporary module first. Add `-race` to run the race detector (it needs cgo).
