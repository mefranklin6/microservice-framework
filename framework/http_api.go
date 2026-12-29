package framework

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/labstack/echo"
)

// Settings for the HTTP API. Drivers can set these in main() before Startup(); the
// matching environment variables override them at startup.
var HTTPPort = 80            // PORT
var CacheMissWait = 0        // ms a GET waits for the device on a cache miss; 0 = answer 503 at once (CACHE_MISS_WAIT_MS)
var CacheMissWaitMax = 15000 // ms; upper limit for any wait a client asks for (CACHE_MISS_WAIT_MAX_MS)
var SetWait = 0              // ms a PUT waits for the device to confirm; 0 = answer 202 at once (SET_WAIT_MS)
var serviceAPIKey = ""       // API_KEY; when set, every route except /healthz requires it

func applyEnvOverrides() {
	envInt := func(name string, target *int) {
		if v := os.Getenv(name); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n >= 0 {
				*target = n
			} else {
				AddToErrors("all", "applyEnvOverrides - ignoring "+name+": not a non-negative integer")
			}
		}
	}
	envInt("PORT", &HTTPPort)
	envInt("CACHE_MISS_WAIT_MS", &CacheMissWait)
	envInt("CACHE_MISS_WAIT_MAX_MS", &CacheMissWaitMax)
	envInt("SET_WAIT_MS", &SetWait)
	envInt("WEBSOCKET_MAX_CLIENTS", &WebSocketMaxClients)
	envInt("WEBSOCKET_SEND_BUFFER", &WebSocketSendBuffer)
	envInt("WEBSOCKET_PING_S", &WebSocketPingInterval)
	if v := os.Getenv("WEBSOCKET_ENABLED"); v != "" {
		EnableWebSocket = v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
	}
	if v := os.Getenv("WEBSOCKET_ALLOWED_ORIGINS"); v != "" {
		webSocketAllowedOrigins = strings.Split(v, ",")
	}
	serviceAPIKey = os.Getenv("API_KEY")

	envInt("MAX_CONCURRENT_DEVICE_CALLS", &MaxConcurrentDeviceCalls)
	envInt("FUNCTION_STACK_FULL", &FunctionStackFull)
	envInt("OFFLINE_AFTER_FAILURES", &OfflineAfterFailures)
	envInt("OFFLINE_RETRY_MAX_S", &OfflineRetryMax)
	envInt("DEVICES_FILE_CHECK_S", &DevicesFileCheckEvery)
	if v := strings.ToLower(strings.TrimSpace(os.Getenv("DEVICE_CONCURRENCY"))); v != "" {
		if v == "serial" || v == "parallel" {
			DeviceConcurrency = v
		} else {
			AddToErrors("all", "applyEnvOverrides - ignoring DEVICE_CONCURRENCY: must be serial or parallel")
		}
	}
}

func registerMicroserviceFunctions(router *echo.Echo) {
	router.Use(logRequests)
	router.Use(requireAPIKey)

	router.GET("/", getInfo)
	router.GET("/info", getInfo)
	router.GET("/healthz", getHealth)
	router.GET("/openapi.json", getOpenAPI)
	router.GET("/asyncapi.json", getAsyncAPI)
	router.GET("/errors", getServiceErrors)
	router.GET("/metrics", getMetrics)
	router.GET("/status", getStatus)

	router.GET("/devices", getDevices)
	router.POST("/devices", postDevice)
	router.GET("/devices/:id", getDeviceRecord)
	router.DELETE("/devices/:id", deleteDeviceRecord)
	router.GET("/devices/:id/errors", getDeviceErrors)

	for _, path := range []string{"/devices/:id/:setting", "/devices/:id/:setting/:arg1", "/devices/:id/:setting/:arg1/:arg2"} {
		router.GET(path, handleGet)
		router.PUT(path, handleUpdate)
	}

	if EnableWebSocket {
		startWebSocketHub()
		router.GET("/ws", handleWebSocket)
		LogInfo("WebSocket API enabled at /ws")
	}

	// make sure all functions meant to be stacked are listed here
	stubStorageOnce.Do(func() {
		stubStorage = map[string]interface{}{
			"endPointRefresh": endPointRefresh,
			"updateDoOnce":    updateDoOnce,
		}
	})
}

var stubStorageOnce sync.Once

// ---- middleware and helpers ----

// logRequests logs each request at debug level, naming the client. Behind the gateway the
// client is the first address in X-Forwarded-For.
func logRequests(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		if !logEnabled(levelDebug) {
			return next(c)
		}
		client := c.Request().RemoteAddr
		if fwd := c.Request().Header.Get("X-Forwarded-For"); fwd != "" {
			client = strings.TrimSpace(strings.SplitN(fwd, ",", 2)[0])
		}
		started := time.Now()
		err := next(c)
		logAt(levelDebug, "HTTP "+c.Request().Method+" "+redactSecrets(c.Request().URL.Path)+
			" from "+client+" -> "+strconv.Itoa(c.Response().Status)+" in "+time.Since(started).String(), "")
		return err
	}
}

func requireAPIKey(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		if serviceAPIKey == "" || c.Path() == "/healthz" {
			return next(c)
		}
		presented := c.Request().Header.Get("X-API-Key")
		if presented == "" {
			if auth := c.Request().Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
				presented = strings.TrimPrefix(auth, "Bearer ")
			}
		}
		if presented == "" && c.Path() == "/ws" {
			presented = c.QueryParam("token") // browsers can't set headers on a WebSocket
		}
		if subtle.ConstantTimeCompare([]byte(presented), []byte(serviceAPIKey)) != 1 {
			return c.JSON(http.StatusUnauthorized, errorBody("missing or invalid API key"))
		}
		return next(c)
	}
}

func errorBody(message string) map[string]string {
	return map[string]string{"error": redactSecrets(message)}
}

func deviceFromRequest(c echo.Context) (*Device, error) {
	d, ok := getDevice(c.Param("id"))
	if !ok {
		return nil, c.JSON(http.StatusNotFound, errorBody("no device registered with id "+c.Param("id")))
	}
	return d, nil
}

// requestedWait works out how long a request should wait: ?wait=<ms>, then the
// Prefer: wait=<seconds> header (RFC 7240), then the device's setting, then the default.
// The result is capped at CacheMissWaitMax.
func requestedWait(r *http.Request, deviceDefault *int, globalDefault int) time.Duration {
	ms := globalDefault
	if deviceDefault != nil {
		ms = *deviceDefault
	}
	if prefer := preferWaitSeconds(r.Header.Values("Prefer")); prefer >= 0 {
		ms = prefer * 1000
	}
	if q := r.URL.Query().Get("wait"); q != "" {
		if n, err := strconv.Atoi(q); err == nil && n >= 0 {
			ms = n
		}
	}
	if ms > CacheMissWaitMax {
		ms = CacheMissWaitMax
	}
	return time.Duration(ms) * time.Millisecond
}

func preferWaitSeconds(headers []string) int {
	for _, h := range headers {
		for _, pref := range strings.Split(h, ",") {
			pref = strings.TrimSpace(pref)
			if name, value, ok := strings.Cut(pref, "="); ok && strings.EqualFold(strings.TrimSpace(name), "wait") {
				if n, err := strconv.Atoi(strings.Trim(strings.TrimSpace(value), `"`)); err == nil && n >= 0 {
					return n
				}
			}
		}
	}
	return -1
}

// ---- service endpoints ----

func getInfo(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]interface{}{
		"name":             MicroserviceName,
		"frameworkVersion": FrameworkVersion,
		"websocket":        EnableWebSocket,
	})
}

func getHealth(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
}

func getServiceErrors(c echo.Context) error {
	return c.JSON(http.StatusOK, takeErrors("all"))
}

// takeErrors returns and clears the errors recorded for a socketKey, oldest first.
func takeErrors(socketKey string) []map[string]string {
	deviceErrorsMutex.Lock()
	errs := deviceErrors[socketKey]
	delete(deviceErrors, socketKey)
	deviceErrorsMutex.Unlock()
	list := make([]map[string]string, 0, len(errs))
	for t, m := range errs {
		list = append(list, map[string]string{"time": errorTime(t), "message": m, "key": t})
	}
	sort.Slice(list, func(i, j int) bool { return list[i]["key"] < list[j]["key"] })
	for _, e := range list {
		delete(e, "key")
	}
	return list
}

// ---- device registry ----

func getDevices(c echo.Context) error {
	list := listDevices()
	out := make([]map[string]interface{}, 0, len(list))
	for _, d := range list {
		out = append(out, d.publicView())
	}
	return c.JSON(http.StatusOK, out)
}

func postDevice(c echo.Context) error {
	var d Device
	body, err := io.ReadAll(io.LimitReader(c.Request().Body, 1<<16))
	if err == nil {
		err = json.Unmarshal(body, &d)
	}
	if err != nil {
		return c.JSON(http.StatusBadRequest, errorBody("body must be a JSON device object"))
	}
	replaced, err := putDevice(d, true)
	if err != nil {
		return c.JSON(http.StatusBadRequest, errorBody(err.Error()))
	}
	stored, _ := getDevice(d.ID)
	if replaced {
		return c.JSON(http.StatusOK, stored.publicView())
	}
	return c.JSON(http.StatusCreated, stored.publicView())
}

func getDeviceRecord(c echo.Context) error {
	d, err := deviceFromRequest(c)
	if d == nil {
		return err
	}
	v := d.publicView()
	v["health"] = deviceHealthView(d.socketKey)
	return c.JSON(http.StatusOK, v)
}

func deleteDeviceRecord(c echo.Context) error {
	if !deleteDevice(c.Param("id")) {
		return c.JSON(http.StatusNotFound, errorBody("no device registered with id "+c.Param("id")))
	}
	return c.NoContent(http.StatusNoContent)
}

func getDeviceErrors(c echo.Context) error {
	d, err := deviceFromRequest(c)
	if d == nil {
		return err
	}
	return c.JSON(http.StatusOK, takeErrors(d.socketKey))
}

// ---- device endpoints ----

type apiResult struct {
	status     int
	body       interface{}
	retryAfter bool
}

func handleGet(c echo.Context) error {
	d, err := deviceFromRequest(c)
	if d == nil {
		return err
	}
	wait := requestedWait(c.Request(), d.CacheMissWaitMs, CacheMissWait)
	res := readEndpoint(c.Request().Context(), d, c.Param("setting"), c.Param("arg1"), c.Param("arg2"), wait)
	return writeResult(c, res)
}

func handleUpdate(c echo.Context) error {
	d, err := deviceFromRequest(c)
	if d == nil {
		return err
	}
	body, err := io.ReadAll(io.LimitReader(c.Request().Body, 1<<20))
	if err != nil {
		return c.JSON(http.StatusBadRequest, errorBody("couldn't read the request body"))
	}
	wait := requestedWait(c.Request(), nil, SetWait)
	res := writeEndpoint(c.Request().Context(), d, c.Param("setting"), c.Param("arg1"), c.Param("arg2"), body, wait)
	return writeResult(c, res)
}

func writeResult(c echo.Context, res apiResult) error {
	if res.retryAfter {
		c.Response().Header().Set("Retry-After", "1")
	}
	return c.JSON(res.status, res.body)
}

// cachedValue returns an endpoint's cached JSON text. The "unknown" placeholder that
// endPointRefresh stores while it reads the device counts as a miss.
func cachedValue(socketKey, endPoint string) (string, bool) {
	deviceStatesMutex.Lock()
	defer deviceStatesMutex.Unlock()
	v, ok := deviceStates[socketKey][endPoint]
	if !ok || v == `"unknown"` {
		return "", false
	}
	return v, true
}

func valueBody(socketKey, endPoint string, value interface{}) map[string]interface{} {
	body := map[string]interface{}{"value": value}
	if t, ok := lastUpdated(socketKey, endPoint); ok {
		body["updated"] = t.UTC().Format(time.RFC3339Nano)
	}
	return body
}

// readEndpoint is shared by HTTP GET and the WebSocket "get" operation.
func readEndpoint(ctx context.Context, d *Device, setting, arg1, arg2 string, wait time.Duration) apiResult {
	function := "readEndpoint"
	socketKey := d.socketKey
	endPoint := setting + arg1 + arg2

	if KeepAlive && DisconnectAfterDoneRefreshing && !KeepAlivePolling {
		if !checkForDeviceInCache(socketKey) {
			Log(function + " - " + socketKey + " - device not in cache, assuming it closed the connection")
			CloseSocketConnection(socketKey)
		}
	}
	touchLastQueried(socketKey) // extends the refresh cycle

	// An offline device answers at once instead of tying the caller up for a connect
	// timeout. One background read per backoff interval checks whether it's back.
	if offline, since, probe := offlineStatus(socketKey); offline {
		if probe {
			queueRefresh(socketKey, setting, arg1, arg2, true)
		}
		return apiResult{status: http.StatusBadGateway, body: map[string]interface{}{
			"error": "device offline",
			"since": since.UTC().Format(time.RFC3339),
		}}
	}

	if value, ok := cachedValue(socketKey, endPoint); ok {
		var parsed interface{}
		if err := json.Unmarshal([]byte(value), &parsed); err != nil {
			msg := function + " - driver stored a value that isn't JSON for " + endPoint + ": " + value
			AddToErrors(socketKey, msg)
			deviceStatesMutex.Lock()
			delete(deviceStates[socketKey], endPoint) // give it a chance to recover
			deviceStatesMutex.Unlock()
			queueRefresh(socketKey, setting, arg1, arg2, true)
			return apiResult{status: http.StatusInternalServerError, body: errorBody(msg)}
		}
		queueRefresh(socketKey, setting, arg1, arg2, false) // keep it fresh
		return apiResult{status: http.StatusOK, body: valueBody(socketKey, endPoint, parsed)}
	}

	// Cache miss: make sure a device read is coming, then wait for it if asked to.
	var result <-chan waitResult
	if wait > 0 {
		var cancel func()
		result, cancel = registerWaiter(eventRefresh, socketKey, endPoint)
		defer cancel()
	}
	if !refreshInFlight(socketKey, endPoint) {
		queueRefresh(socketKey, setting, arg1, arg2, true)
	}
	if wait <= 0 {
		return apiResult{status: http.StatusServiceUnavailable, retryAfter: true,
			body: errorBody("no value for " + endPoint + " yet; a device read is queued")}
	}

	started := time.Now()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case r := <-result:
		Log(function + " - " + socketKey + " " + endPoint + " - waited " + time.Since(started).String() + " for the device")
		if r.err != nil {
			return apiResult{status: http.StatusBadGateway, body: errorBody("device read failed: " + r.err.Error())}
		}
		var parsed interface{}
		if err := json.Unmarshal([]byte(r.value), &parsed); err != nil {
			return apiResult{status: http.StatusInternalServerError, body: errorBody("driver returned a value that isn't JSON: " + r.value)}
		}
		return apiResult{status: http.StatusOK, body: valueBody(socketKey, endPoint, parsed)}
	case <-timer.C:
		return apiResult{status: http.StatusGatewayTimeout, retryAfter: true,
			body: errorBody("the device didn't answer within " + wait.String() + "; the read stays queued")}
	case <-ctx.Done():
		return apiResult{status: http.StatusGatewayTimeout, body: errorBody("request cancelled")}
	}
}

// writeEndpoint is shared by HTTP PUT and the WebSocket "set" operation.
func writeEndpoint(ctx context.Context, d *Device, setting, arg1, arg2 string, body []byte, wait time.Duration) apiResult {
	function := "writeEndpoint"
	socketKey := d.socketKey
	endPoint := setting + arg1 + arg2
	touchLastQueried(socketKey)

	var value interface{}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &value); err != nil {
			return apiResult{status: http.StatusBadRequest, body: errorBody("body must be JSON, e.g. \"on\" or 40")}
		}
	}
	newStateBytes, _ := json.Marshal(value)
	newState := string(newStateBytes)
	if !strings.Contains(newState, `"`) {
		// native JSON types are stored in the cache as quoted strings, which is what drivers expect
		newState = `"` + newState + `"`
	}

	deviceStatesMutex.Lock()
	if _, ok := deviceStates[socketKey]; !ok {
		deviceStates[socketKey] = make(map[string]string)
	}
	deviceStates[socketKey][endPoint] = newState
	doRelatedActions(socketKey, setting, arg1+arg2)
	deviceStatesMutex.Unlock()
	publishCacheEvent(cacheEvent{kind: eventWrite, socketKey: socketKey, endPoint: endPoint,
		setting: setting, arg1: arg1, arg2: arg2, value: newState})

	var result <-chan waitResult
	if wait > 0 {
		var cancel func()
		result, cancel = registerWaiter(eventSet, socketKey, endPoint)
		defer cancel()
	}

	// Queue the set ahead of polling but after other pending sets, so power-on ordering holds.
	const fn = "updateDoOnce"
	if checkFunctionAppend(fn, endPoint, socketKey) {
		entry := []string{fn, endPoint, socketKey, setting}
		if arg1 != "" {
			entry = append(entry, arg1)
		}
		if arg2 != "" {
			entry = append(entry, arg2)
		}
		functionStackInsertAfterUpdates(append(entry, newState))
	}
	Log(function + " - queued set " + endPoint + " " + socketKey + " to " + newState)

	if wait <= 0 {
		return apiResult{status: http.StatusAccepted, body: map[string]interface{}{"status": "accepted", "value": value}}
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case r := <-result:
		if r.err != nil {
			return apiResult{status: http.StatusBadGateway, body: errorBody("device rejected the change: " + r.err.Error())}
		}
		return apiResult{status: http.StatusOK, body: valueBody(socketKey, endPoint, value)}
	case <-timer.C:
		return apiResult{status: http.StatusGatewayTimeout,
			body: errorBody("the device didn't confirm within " + wait.String() + "; the change stays queued")}
	case <-ctx.Done():
		return apiResult{status: http.StatusGatewayTimeout, body: errorBody("request cancelled")}
	}
}
