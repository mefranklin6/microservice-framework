package framework

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/labstack/echo"
)

// ---- stub driver ----
// Each test registers its own device host, so tests don't share driver state.

type stubDevice struct {
	mu       sync.Mutex
	values   map[string]string // endpoint (setting+args) -> unquoted value
	delay    time.Duration
	failGet  bool
	failSet  bool
	panicGet bool
	getCalls int32
	setCalls int32
	lastSet  string
}

var stubs sync.Map // host -> *stubDevice

func newStub(t *testing.T, host string) *stubDevice {
	t.Helper()
	s := &stubDevice{values: map[string]string{}}
	stubs.Store(host, s)
	return s
}

func stubFor(socketKey string) *stubDevice {
	host := socketKey[strings.LastIndex(socketKey, "@")+1:]
	host = host[:strings.LastIndex(host, ":")]
	s, _ := stubs.Load(host)
	return s.(*stubDevice)
}

func stubGet(socketKey, setting, arg1, arg2 string) (string, error) {
	if p := activeProbe.Load(); p != nil {
		p.enter(socketKey)
		defer p.leave(socketKey)
	}
	s := stubFor(socketKey)
	atomic.AddInt32(&s.getCalls, 1)
	s.mu.Lock()
	delay, fail, panics := s.delay, s.failGet, s.panicGet
	s.mu.Unlock()
	time.Sleep(delay)
	if panics {
		panic("stub driver panic")
	}
	if fail {
		return "", errors.New("stub read failure")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.values[setting+arg1+arg2]
	if !ok {
		v = "default"
	}
	return `"` + v + `"`, nil
}

func stubSet(socketKey, setting, arg1, arg2, arg3 string) (string, error) {
	s := stubFor(socketKey)
	atomic.AddInt32(&s.setCalls, 1)
	args := []string{}
	for _, a := range []string{arg1, arg2, arg3} {
		if a != "" {
			args = append(args, a)
		}
	}
	value := strings.Trim(args[len(args)-1], `"`)
	key := setting + strings.Join(args[:len(args)-1], "")
	s.mu.Lock()
	delay, fail := s.delay, s.failSet
	s.mu.Unlock()
	time.Sleep(delay)
	if fail {
		return "", errors.New("stub set rejected")
	}
	s.mu.Lock()
	s.values[key] = value
	s.lastSet = value
	s.mu.Unlock()
	return "ok", nil
}

func (s *stubDevice) set(key, value string) {
	s.mu.Lock()
	s.values[key] = value
	s.mu.Unlock()
}

func (s *stubDevice) configure(f func(s *stubDevice)) {
	s.mu.Lock()
	f(s)
	s.mu.Unlock()
}

func TestMain(m *testing.M) {
	MicroserviceName = "stub-microservice"
	DefaultSocketPort = 23
	CheckFunctionAppendBehavior = "Remove older instance"
	RegisterMainGetFunc(stubGet)
	RegisterMainSetFunc(stubSet)
	WebSocketPingInterval = 1
	go functionStackProcessor()
	os.Exit(m.Run())
}

// ---- helpers ----

func newServer(t *testing.T, ws bool, key string) *httptest.Server {
	t.Helper()
	EnableWebSocket = ws
	serviceAPIKey = key
	router := echo.New()
	registerMicroserviceFunctions(router)
	srv := httptest.NewServer(router)
	t.Cleanup(func() {
		srv.Close()
		serviceAPIKey = ""
		EnableWebSocket = false
	})
	return srv
}

type response struct {
	status int
	header http.Header
	body   map[string]interface{}
	raw    string
}

func do(t *testing.T, method, url, body string, headers ...string) response {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	r := response{status: resp.StatusCode, header: resp.Header, raw: string(raw)}
	_ = json.Unmarshal(raw, &r.body)
	return r
}

func register(t *testing.T, srv *httptest.Server, id, host string, extra string) {
	t.Helper()
	body := `{"id":"` + id + `","host":"` + host + `","protocol":"tcp"` + extra + `}`
	// 200 when an earlier run (go test -count) already registered it
	if r := do(t, "POST", srv.URL+"/devices", body); r.status != http.StatusCreated && r.status != http.StatusOK {
		t.Fatalf("register %s: %d %s", id, r.status, r.raw)
	}
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

// ---- registry ----

func TestRegistryHidesPasswordAndRedactsLogs(t *testing.T) {
	srv := newServer(t, false, "")
	newStub(t, "reg-host")
	register(t, srv, "reg", "reg-host", `,"username":"admin","password":"s3cretPass"`)

	r := do(t, "GET", srv.URL+"/devices/reg", "")
	if r.status != 200 || r.body["password"] != "***" || strings.Contains(r.raw, "s3cretPass") {
		t.Fatalf("device record leaks the password: %s", r.raw)
	}
	if r.body["port"] != float64(23) {
		t.Fatalf("expected the driver's default port in the record, got %v", r.body["port"])
	}
	d, _ := getDevice("reg")
	if got := redactSecrets("connecting to " + d.socketKey); strings.Contains(got, "s3cretPass") {
		t.Fatalf("log line not redacted: %s", got)
	}
	if !strings.HasPrefix(d.socketKey, "tcp|admin:s3cretPass@reg-host:23") {
		t.Fatalf("unexpected socketKey format: %s", d.socketKey)
	}
}

func TestRegistryRejectsCharactersDriversCantParse(t *testing.T) {
	srv := newServer(t, false, "")
	r := do(t, "POST", srv.URL+"/devices", `{"id":"bad","host":"h","password":"p@ss"}`)
	if r.status != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d %s", r.status, r.raw)
	}
}

func TestUnknownDevice404(t *testing.T) {
	srv := newServer(t, false, "")
	if r := do(t, "GET", srv.URL+"/devices/nope/power", ""); r.status != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", r.status)
	}
}

func TestDeleteDevice(t *testing.T) {
	srv := newServer(t, false, "")
	newStub(t, "del-host")
	register(t, srv, "del", "del-host", "")
	if r := do(t, "DELETE", srv.URL+"/devices/del", ""); r.status != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", r.status)
	}
	if r := do(t, "GET", srv.URL+"/devices/del", ""); r.status != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", r.status)
	}
}

// ---- cache miss ----

func TestCacheMissWithoutWaitReturns503ThenValue(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "nowait-host")
	s.set("power", "on")
	register(t, srv, "nowait", "nowait-host", "")

	r := do(t, "GET", srv.URL+"/devices/nowait/power", "")
	if r.status != http.StatusServiceUnavailable || r.header.Get("Retry-After") == "" {
		t.Fatalf("expected 503 with Retry-After, got %d %v", r.status, r.header)
	}
	eventually(t, 3*time.Second, func() bool {
		r = do(t, "GET", srv.URL+"/devices/nowait/power", "")
		return r.status == 200
	})
	if r.body["value"] != "on" || r.body["updated"] == nil {
		t.Fatalf("unexpected body %s", r.raw)
	}
}

func TestCacheMissWaitReturnsDeviceValue(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "wait-host")
	s.set("volume1", "40")
	s.configure(func(s *stubDevice) { s.delay = 200 * time.Millisecond })
	register(t, srv, "wait", "wait-host", "")

	r := do(t, "GET", srv.URL+"/devices/wait/volume/1?wait=3000", "")
	if r.status != 200 || r.body["value"] != "40" {
		t.Fatalf("expected 200 with the device value, got %d %s", r.status, r.raw)
	}
}

func TestCacheMissWaitTimesOutThenServesCache(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "slow-host")
	s.configure(func(s *stubDevice) { s.delay = 1200 * time.Millisecond })
	register(t, srv, "slow", "slow-host", "")

	start := time.Now()
	r := do(t, "GET", srv.URL+"/devices/slow/power?wait=300", "")
	if r.status != http.StatusGatewayTimeout || time.Since(start) > time.Second {
		t.Fatalf("expected a quick 504, got %d after %v", r.status, time.Since(start))
	}
	eventually(t, 4*time.Second, func() bool {
		return do(t, "GET", srv.URL+"/devices/slow/power", "").status == 200
	})
}

func TestCacheMissDeviceErrorReturns502(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "fail-host")
	s.configure(func(s *stubDevice) { s.failGet = true })
	register(t, srv, "fail", "fail-host", "")

	if r := do(t, "GET", srv.URL+"/devices/fail/power?wait=3000", ""); r.status != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d %s", r.status, r.raw)
	}
}

func TestDriverPanicStillWakesWaiter(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "panic-host")
	s.configure(func(s *stubDevice) { s.panicGet = true })
	register(t, srv, "panic", "panic-host", "")

	start := time.Now()
	r := do(t, "GET", srv.URL+"/devices/panic/power?wait=5000", "")
	if r.status != http.StatusBadGateway || time.Since(start) > 3*time.Second {
		t.Fatalf("expected a prompt 502, got %d after %v", r.status, time.Since(start))
	}
}

func TestPreferWaitHeaderIsCapped(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "cap-host")
	s.configure(func(s *stubDevice) { s.delay = 3 * time.Second })
	register(t, srv, "cap", "cap-host", "")
	old := CacheMissWaitMax
	CacheMissWaitMax = 400
	defer func() { CacheMissWaitMax = old }()

	start := time.Now()
	r := do(t, "GET", srv.URL+"/devices/cap/power", "", "Prefer", "wait=10")
	elapsed := time.Since(start)
	if r.status != http.StatusGatewayTimeout || elapsed < 350*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("expected 504 after about 400ms, got %d after %v", r.status, elapsed)
	}
}

func TestPerDeviceWaitDefault(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "devwait-host")
	s.set("power", "off")
	s.configure(func(s *stubDevice) { s.delay = 100 * time.Millisecond })
	register(t, srv, "devwait", "devwait-host", `,"cacheMissWaitMs":3000`)

	if r := do(t, "GET", srv.URL+"/devices/devwait/power", ""); r.status != 200 || r.body["value"] != "off" {
		t.Fatalf("expected the device default wait to apply, got %d %s", r.status, r.raw)
	}
}

func TestConcurrentCacheMissesShareOneRead(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "shared-host")
	s.configure(func(s *stubDevice) { s.delay = 300 * time.Millisecond })
	register(t, srv, "shared", "shared-host", "")

	var wg sync.WaitGroup
	statuses := make([]int, 10)
	for i := range statuses {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			statuses[i] = do(t, "GET", srv.URL+"/devices/shared/input?wait=5000", "").status
		}(i)
	}
	wg.Wait()
	for i, st := range statuses {
		if st != 200 {
			t.Fatalf("request %d got %d", i, st)
		}
	}
	if n := atomic.LoadInt32(&s.getCalls); n != 1 {
		t.Fatalf("expected one device read, got %d", n)
	}
}

// ---- sets ----

func TestPutWithoutWaitIsAccepted(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "put-host")
	s.configure(func(s *stubDevice) { s.delay = 500 * time.Millisecond })
	register(t, srv, "put", "put-host", "")

	start := time.Now()
	r := do(t, "PUT", srv.URL+"/devices/put/power", `"on"`)
	if r.status != http.StatusAccepted || time.Since(start) > 300*time.Millisecond {
		t.Fatalf("expected an immediate 202, got %d after %v", r.status, time.Since(start))
	}
	eventually(t, 3*time.Second, func() bool { return atomic.LoadInt32(&s.setCalls) == 1 })
}

func TestPutWaitConfirmed(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "confirm-host")
	register(t, srv, "confirm", "confirm-host", "")

	r := do(t, "PUT", srv.URL+"/devices/confirm/volume/2", `35`, "Prefer", "wait=5")
	if r.status != 200 || r.body["value"] != float64(35) {
		t.Fatalf("expected 200 with the value, got %d %s", r.status, r.raw)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.values["volume2"] != "35" {
		t.Fatalf("driver didn't receive the set: %v", s.values)
	}
}

func TestPutWaitRejectedRestoresRealValue(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "reject-host")
	s.set("power", "off")
	s.configure(func(s *stubDevice) { s.failSet = true })
	register(t, srv, "reject", "reject-host", "")

	r := do(t, "PUT", srv.URL+"/devices/reject/power?wait=5000", `"on"`)
	if r.status != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d %s", r.status, r.raw)
	}
	r = do(t, "GET", srv.URL+"/devices/reject/power?wait=5000", "")
	if r.status != 200 || r.body["value"] != "off" {
		t.Fatalf("expected the device's real value after a rejected set, got %d %s", r.status, r.raw)
	}
}

func TestPutRejectsNonJSON(t *testing.T) {
	srv := newServer(t, false, "")
	newStub(t, "badjson-host")
	register(t, srv, "badjson", "badjson-host", "")
	if r := do(t, "PUT", srv.URL+"/devices/badjson/power", `on`); r.status != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", r.status)
	}
}

// ---- service ----

func TestAPIKey(t *testing.T) {
	srv := newServer(t, false, "k3y")
	if r := do(t, "GET", srv.URL+"/devices", ""); r.status != http.StatusUnauthorized {
		t.Fatalf("expected 401 without a key, got %d", r.status)
	}
	if r := do(t, "GET", srv.URL+"/devices", "", "X-API-Key", "k3y"); r.status != 200 {
		t.Fatalf("expected 200 with X-API-Key, got %d", r.status)
	}
	if r := do(t, "GET", srv.URL+"/devices", "", "Authorization", "Bearer k3y"); r.status != 200 {
		t.Fatalf("expected 200 with a bearer token, got %d", r.status)
	}
	if r := do(t, "GET", srv.URL+"/healthz", ""); r.status != 200 {
		t.Fatalf("expected /healthz to stay open, got %d", r.status)
	}
}

func TestOpenAPIDocument(t *testing.T) {
	RegisterEndpoint(EndpointSpec{Setting: "videoroute", Args: []string{"output"}, Readable: true, Writable: true,
		Description: "Input routed to an output", ValueSchema: map[string]interface{}{"type": "string"}})
	defer func() { endpointSpecs = nil }()
	srv := newServer(t, false, "")

	r := do(t, "GET", srv.URL+"/openapi.json", "")
	if r.status != 200 || r.body["openapi"] != "3.1.0" {
		t.Fatalf("bad document: %d", r.status)
	}
	paths := r.body["paths"].(map[string]interface{})
	for _, p := range []string{"/devices", "/devices/{id}/{setting}/{arg1}", "/devices/{id}/videoroute/{output}"} {
		if paths[p] == nil {
			t.Fatalf("missing path %s", p)
		}
	}
	if paths["/ws"] != nil {
		t.Fatal("/ws documented while WebSocket is disabled")
	}
	generic := paths["/devices/{id}/{setting}"].(map[string]interface{})
	if generic["get"].(map[string]interface{})["operationId"] != "readSetting" {
		t.Fatalf("generic GET not expanded: %v", generic)
	}
}

// ---- waiter registry ----

func TestWaitersAreWokenAndCleanedUp(t *testing.T) {
	a, cancelA := registerWaiter(eventRefresh, "k", "ep")
	b, cancelB := registerWaiter(eventRefresh, "k", "ep")
	notifyWaiters(eventRefresh, "k", "ep", waitResult{value: `"x"`})
	for _, ch := range []<-chan waitResult{a, b} {
		select {
		case r := <-ch:
			if r.value != `"x"` {
				t.Fatalf("got %q", r.value)
			}
		case <-time.After(time.Second):
			t.Fatal("waiter not woken")
		}
	}
	cancelA()
	cancelB()

	_, cancel := registerWaiter(eventSet, "k2", "ep")
	cancel()
	if n := waiterCount(); n != 0 {
		t.Fatalf("expected no waiters left, got %d", n)
	}
	notifyWaiters(eventRefresh, "nobody", "ep", waitResult{}) // must not block
}

// ---- WebSocket ----

func dialWS(t *testing.T, srv *httptest.Server, headers http.Header) (*websocket.Conn, func(v interface{}), func() map[string]interface{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", &websocket.DialOptions{HTTPHeader: headers})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close(websocket.StatusNormalClosure, "") })
	send := func(v interface{}) {
		data, _ := json.Marshal(v)
		if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	recv := func() map[string]interface{} {
		rctx, done := context.WithTimeout(ctx, 3*time.Second)
		defer done()
		_, data, err := conn.Read(rctx)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var m map[string]interface{}
		_ = json.Unmarshal(data, &m)
		return m
	}
	return conn, send, recv
}

// recvType reads messages until one of the given type arrives.
func recvType(t *testing.T, recv func() map[string]interface{}, typ string) map[string]interface{} {
	t.Helper()
	for i := 0; i < 20; i++ {
		if m := recv(); m["type"] == typ {
			return m
		}
	}
	t.Fatalf("no %s message", typ)
	return nil
}

func TestWebSocketSubscribeAndPush(t *testing.T) {
	srv := newServer(t, true, "")
	s := newStub(t, "ws-host")
	s.set("power", "off")
	register(t, srv, "ws", "ws-host", "")
	d, _ := getDevice("ws")
	_, send, recv := dialWS(t, srv, nil)

	send(map[string]interface{}{"op": "subscribe", "id": "1", "device": "ws", "endpoints": []string{"power"}})
	// the subscribe result and the current value arrive in either order
	// (the value comes first when it's cached, after a device read when it isn't)
	got := map[string]map[string]interface{}{}
	for len(got) < 2 {
		m := recv()
		got[m["type"].(string)] = m
	}
	if got["result"]["status"] != float64(200) {
		t.Fatalf("subscribe failed: %v", got["result"])
	}
	if got["value"]["value"] != "off" || got["value"]["endpoint"] != "power" {
		t.Fatalf("expected the current value, got %v", got["value"])
	}

	// an unchanged poll sends nothing; a changed one sends exactly one update
	queueRefresh(d.socketKey, "power", "", "", true)
	time.Sleep(300 * time.Millisecond)
	s.set("power", "on")
	queueRefresh(d.socketKey, "power", "", "", true)
	if m := recvType(t, recv, "value"); m["value"] != "on" {
		t.Fatalf("expected the changed value, got %v", m)
	}

	// a PUT over HTTP reaches the subscriber
	do(t, "PUT", srv.URL+"/devices/ws/power", `"standby"`)
	if m := recvType(t, recv, "value"); m["value"] != "standby" {
		t.Fatalf("expected the HTTP change to be pushed, got %v", m)
	}
}

func TestWebSocketGetAndSet(t *testing.T) {
	srv := newServer(t, true, "")
	s := newStub(t, "wsget-host")
	s.set("input", "hdmi1")
	register(t, srv, "wsget", "wsget-host", "")
	_, send, recv := dialWS(t, srv, nil)

	send(map[string]interface{}{"op": "get", "id": "g", "device": "wsget", "endpoint": "input", "wait": 3000})
	m := recvType(t, recv, "result")
	if m["id"] != "g" || m["status"] != float64(200) || m["body"].(map[string]interface{})["value"] != "hdmi1" {
		t.Fatalf("unexpected get result %v", m)
	}
	send(map[string]interface{}{"op": "set", "id": "s", "device": "wsget", "endpoint": "input", "value": "hdmi2", "wait": 3000})
	if m := recvType(t, recv, "result"); m["id"] != "s" || m["status"] != float64(200) {
		t.Fatalf("unexpected set result %v", m)
	}
	send(map[string]interface{}{"op": "get", "id": "x", "device": "missing", "endpoint": "input"})
	if m := recvType(t, recv, "result"); m["status"] != float64(404) {
		t.Fatalf("expected 404 for an unknown device, got %v", m)
	}
}

func TestWebSocketKeepsSubscriptionPolled(t *testing.T) {
	srv := newServer(t, true, "")
	s := newStub(t, "keep-host")
	s.set("power", "on")
	register(t, srv, "keep", "keep-host", "")
	d, _ := getDevice("keep")
	_, send, recv := dialWS(t, srv, nil)
	send(map[string]interface{}{"op": "subscribe", "device": "keep", "endpoints": []string{"power"}})
	recvType(t, recv, "value")

	lastQueriedMutex.Lock()
	lastQueried[d.socketKey] = time.Now().Add(-time.Hour)
	lastQueriedMutex.Unlock()
	eventually(t, 3*time.Second, func() bool {
		lastQueriedMutex.Lock()
		defer lastQueriedMutex.Unlock()
		return time.Since(lastQueried[d.socketKey]) < 5*time.Second
	})
}

func TestWebSocketDisabledAndAuth(t *testing.T) {
	srv := newServer(t, false, "")
	if r := do(t, "GET", srv.URL+"/ws", ""); r.status != http.StatusNotFound {
		t.Fatalf("expected 404 with WebSocket disabled, got %d", r.status)
	}
	srv2 := newServer(t, true, "k3y")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv2.URL, "http")+"/ws", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without a key, got %v %v", err, resp)
	}
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv2.URL, "http")+"/ws?token=k3y", nil)
	if err != nil {
		t.Fatalf("expected the token to be accepted: %v", err)
	}
	conn.Close(websocket.StatusNormalClosure, "")
}

func TestSlowWebSocketClientIsDropped(t *testing.T) {
	_, cancel := context.WithCancel(context.Background())
	cl := &wsClient{send: make(chan []byte, 1), cancel: cancel}
	hub.enqueueLocked(cl, []byte("a"))
	hub.enqueueLocked(cl, []byte("b"))
	if !cl.dropped {
		t.Fatal("a client with a full queue should be dropped")
	}
}
