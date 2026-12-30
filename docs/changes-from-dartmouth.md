# Changes from Dartmouth's OpenAV framework

This fork of [Dartmouth-OpenAV/microservice-framework](https://github.com/Dartmouth-OpenAV/microservice-framework) lets any control system use Dartmouth's device drivers, and lets a whole campus run on one or a few servers instead of one computer per room. It is based on Dartmouth's `main` at commit `8b08399`.

The device drivers are Dartmouth's, unchanged. All 18 `microservice-<device>` drivers build against this fork with their own Dockerfiles. What changes is the HTTP API the drivers are reached through, and how the framework behaves under load.

| | Dartmouth | This fork |
|---|---|---|
| Addressing a device | Address and credentials in every URL: `/user:pass@10.0.0.20/power` | Register once, then `/devices/projector1/power` |
| API description | None | OpenAPI 3.1 at `/openapi.json`, AsyncAPI for the WebSocket |
| Value not cached yet | `204 No Content` | `503` with `Retry-After`, or wait for the device on request |
| Device calls | One at a time per microservice | Optionally in parallel across devices |
| Unreachable device | Each read waits out the connect timeout | Marked offline; reads answer at once |
| Deployment | One computer per room | One or more servers for a campus, with failover |

## The API

### Devices are registered by id

Dartmouth's API puts the device address, and any credentials, in every URL: `GET /admin:secret@10.0.0.20/power`. Those URLs end up in logs, browser history and proxy logs.

In this fork, a control system registers each device once:

1. `POST /devices` with `{"id": "projector1", "host": "10.0.0.20", "password": "secret"}`.
2. `GET /devices/projector1/power` returns `{"value": "on", "updated": "..."}`.
3. `PUT /devices/projector1/power` with the JSON value `"off"` returns `202 Accepted`.

Also:

- Devices can be loaded at startup from a file (`DEVICES_FILE`) or an environment variable (`DEVICES_JSON`). Passwords can come from environment variables (`passwordEnv`), so the file holds no secrets.
- The API never returns a password, and passwords are removed from logs and error messages.
- Dartmouth's address-in-URL routes are removed. Dartmouth's orchestrator and frontend use them, so they don't work with this fork; the drivers do.

### Documented and protected

- `/openapi.json` describes every endpoint, including the ones a driver registers by name (`framework.RegisterEndpoint`).
- `/asyncapi.json` describes the WebSocket messages.
- `API_KEY` requires a key on every request, as `X-API-Key` or `Authorization: Bearer`.

### Waiting for the real value

Dartmouth's framework answers from its cache, and `204` when it has nothing yet. The control system has to poll until a value appears.

In this fork, a client can ask to wait:

- **Reads:** `Prefer: wait=5` or `?wait=5000` waits for the device on a cache miss. It answers `200` with the value, `502` if the device read failed, or `504` if the device didn't answer in time.
- **Changes:** a PUT with a wait answers once the device has accepted (`200`) or rejected (`502`) the change.
- **Rejected changes:** the cached value is dropped and read back from the device, so the cache never shows a value the device refused.
- `CACHE_MISS_WAIT_MS` and `SET_WAIT_MS` set default waits, off unless set.

### WebSocket (optional)

`WEBSOCKET_ENABLED=true` opens `/ws`. A client subscribes to a device's endpoints and receives each value as it changes, and can also get and set through the same connection. Subscribed endpoints keep being polled while the connection is open.

## Running many devices per microservice

Dartmouth runs one computer per room, so each microservice talks to a handful of devices. These changes let one microservice serve thousands.

- **Parallel device calls.** With `DEVICE_CONCURRENCY=parallel`, calls for different devices run at the same time, up to `MAX_CONCURRENT_DEVICE_CALLS` (128). Calls for one device never overlap. The default, `serial`, keeps Dartmouth's one-call-at-a-time behavior for drivers that need it.
- **Per-device sockets.** Connecting, writing and reading lock only that device's connection, so a device that takes 5 seconds to time out doesn't hold up the others.
- **Offline devices.** After 3 connection failures in a row, a device is offline: reads answer `502 device offline` at once, and the device is retried with a growing interval, up to every 5 minutes. `GET /devices/{id}` shows each device's health.
- **Shared UDP port.** UDP devices share one listening socket, and each reply goes to the device it came from. Dartmouth's framework opens a socket per device on the same port, so UDP devices can only take turns.
- **Devices file reload.** `DEVICES_FILE` is checked every 30 seconds. Added, changed and removed devices take effect without a restart.
- **Bounded memory.** Stored errors are capped per device, and state for devices that are no longer used is removed.

Measured with one pjlink container and 2,000 simulated projectors, 100 of them unreachable:

- Every projector's values stayed fresh, about 120 device calls a second.
- Cached reads: 11,600 a second with 100 clients at once, 12 ms or less for 99% of them.
- Reads for unreachable projectors answered in about 0.1 s.
- Memory stayed around 32 MB.

## Logs and monitoring

- **Log levels.** `LOG_LEVEL` is `error`, `warn`, `info` (default) or `debug`. Dartmouth's framework logs every call; in this fork that detail is `debug`. At `info`, the log shows startup, devices registering, going offline and coming back, and errors.
- **JSON logs.** `LOG_FORMAT=json` writes one JSON object per line, naming the device.
- **Repeated errors** for a device are logged at most once a minute, with a count.
- **Time zone.** `TZ` sets the log time zone. It's loaded once instead of on every line.
- **`GET /metrics`** gives Prometheus metrics: device calls and their duration, devices online and offline, queue depth, WebSocket clients.
- **`GET /status`** summarizes the same as JSON.

## Fixes to Dartmouth's code

These are bugs in the upstream framework, fixed here:

- The request queue could remove the wrong entry when another request changed the queue at the same moment.
- The queue length was read without its lock.
- Two errors recorded in the same microsecond overwrote each other.
- After a driver panic, a shared global flag skipped the device call for other devices too. It's now passed as a parameter.
- A panic after the device lock was released could unlock it twice, which ends the process.
- The time zone was loaded from disk for every log line.

## Building and deploying

Container images are built by [mefranklin6/openav-builds](https://github.com/mefranklin6/openav-builds). It performs the following for each driver:

1. Checks out Dartmouth's driver repository.
2. Stops if the driver's own Dockerfile changed since it was last reviewed, so a new build step isn't missed.
3. Applies any patches waiting to be merged by Dartmouth.
4. Builds the driver against this fork, runs the driver's tests, and publishes `ghcr.io/mefranklin6/openav-<driver>`.

Images are distroless and run as a non-root user. `monitoring` uses Alpine, because it runs `ping`.

`openav-builds/deploy` runs a whole campus on one or more servers with Docker Compose:

- Each server runs several replicas of every driver, an HAProxy gateway and, with more than one server, keepalived holding a shared IP address.
- Each control processor always reaches the same replica, chosen by its IP address, so a device is normally polled by only one replica.
- When a replica or a whole server fails, its clients move to the others. The campus keeps running down to the last server.
- Updates replace one replica at a time.

## Not changed yet

- **Drivers with shared state.** Seven drivers keep state that isn't safe to share between devices at the same time, so they run `serial` with more replicas. [TODO.md](../TODO.md) lists what each needs; the fixes belong in pull requests to Dartmouth.
- **Dartmouth's orchestrator and frontend** use the address-in-URL API, which this fork removed.
