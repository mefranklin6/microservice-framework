package framework

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- concurrency ----

// concurrencyProbe counts driver calls running at once, overall and per device.
type concurrencyProbe struct {
	running, maxRunning atomic.Int32
	mu                  sync.Mutex
	perDevice           map[string]int
	sameDeviceOverlap   atomic.Bool
}

func (p *concurrencyProbe) enter(socketKey string) {
	n := p.running.Add(1)
	for {
		m := p.maxRunning.Load()
		if n <= m || p.maxRunning.CompareAndSwap(m, n) {
			break
		}
	}
	p.mu.Lock()
	p.perDevice[socketKey]++
	if p.perDevice[socketKey] > 1 {
		p.sameDeviceOverlap.Store(true)
	}
	p.mu.Unlock()
}

func (p *concurrencyProbe) leave(socketKey string) {
	p.running.Add(-1)
	p.mu.Lock()
	p.perDevice[socketKey]--
	p.mu.Unlock()
}

var activeProbe atomic.Pointer[concurrencyProbe]

// withProbe makes the stub driver record concurrency, in the given mode.
func withProbe(t *testing.T, mode string) *concurrencyProbe {
	t.Helper()
	probe := &concurrencyProbe{perDevice: map[string]int{}}
	wasParallel := parallelDevices.Load()
	parallelDevices.Store(mode == "parallel")
	activeProbe.Store(probe)
	t.Cleanup(func() {
		activeProbe.Store(nil)
		parallelDevices.Store(wasParallel)
	})
	return probe
}

// readAll asks each device for each setting at once, waiting for the device, and returns
// how long it took.
func readAll(t *testing.T, base string, ids, settings []string) time.Duration {
	t.Helper()
	started := time.Now()
	var wg sync.WaitGroup
	for _, id := range ids {
		for _, setting := range settings {
			wg.Add(1)
			go func(id, setting string) {
				defer wg.Done()
				if r := do(t, "GET", base+"/devices/"+id+"/"+setting+"?wait=10000", ""); r.status != 200 {
					t.Errorf("%s/%s: %d %s", id, setting, r.status, r.raw)
				}
			}(id, setting)
		}
	}
	wg.Wait()
	return time.Since(started)
}

func TestParallelModeOverlapsDevicesButNotOneDevice(t *testing.T) {
	srv := newServer(t, false, "")
	probe := withProbe(t, "parallel")
	var ids []string
	for _, n := range []string{"a", "b", "c", "d"} {
		host := "par-" + n
		s := newStub(t, host)
		s.configure(func(s *stubDevice) { s.delay = 300 * time.Millisecond })
		register(t, srv, host, host, "")
		ids = append(ids, host)
	}
	took := readAll(t, srv.URL, ids, []string{"power", "input"})
	// serial would take 8 × 300 ms; parallel runs the 4 devices side by side
	if took > 1800*time.Millisecond {
		t.Fatalf("parallel reads took %v", took)
	}
	if probe.maxRunning.Load() < 2 {
		t.Fatalf("calls for different devices never overlapped")
	}
	if probe.sameDeviceOverlap.Load() {
		t.Fatalf("two calls for one device ran at the same time")
	}
}

func TestSerialModeRunsOneCallAtATime(t *testing.T) {
	srv := newServer(t, false, "")
	probe := withProbe(t, "serial")
	var ids []string
	for _, n := range []string{"a", "b", "c"} {
		host := "ser-" + n
		s := newStub(t, host)
		s.configure(func(s *stubDevice) { s.delay = 50 * time.Millisecond })
		register(t, srv, host, host, "")
		ids = append(ids, host)
	}
	readAll(t, srv.URL, ids, []string{"power"})
	if m := probe.maxRunning.Load(); m != 1 {
		t.Fatalf("serial mode ran %d calls at once", m)
	}
}

func TestConcurrentCallCap(t *testing.T) {
	srv := newServer(t, false, "")
	probe := withProbe(t, "parallel")
	limit := cap(callSlotPool())
	var ids []string
	for i := 0; i < limit+4; i++ {
		host := fmt.Sprintf("cap-%d", i)
		s := newStub(t, host)
		s.configure(func(s *stubDevice) { s.delay = 200 * time.Millisecond })
		register(t, srv, host, host, "")
		ids = append(ids, host)
	}
	readAll(t, srv.URL, ids, []string{"power"})
	if m := int(probe.maxRunning.Load()); m > limit {
		t.Fatalf("%d calls ran at once, cap is %d", m, limit)
	}
}

// ---- offline devices ----

func socketKeyOf(t *testing.T, id string) string {
	t.Helper()
	d, ok := getDevice(id)
	if !ok {
		t.Fatalf("device %s not registered", id)
	}
	return d.socketKey
}

func TestOfflineDeviceFailsFastAndRecovers(t *testing.T) {
	srv := newServer(t, false, "")
	s := newStub(t, "off-host")
	register(t, srv, "off", "off-host", "")
	key := socketKeyOf(t, "off")

	for i := 0; i < OfflineAfterFailures; i++ {
		recordTransportFailure(key, "connection refused")
	}
	started := time.Now()
	r := do(t, "GET", srv.URL+"/devices/off/power?wait=5000", "")
	if r.status != 502 || r.body["error"] != "device offline" || r.body["since"] == nil {
		t.Fatalf("expected 502 device offline, got %d %s", r.status, r.raw)
	}
	if time.Since(started) > time.Second {
		t.Fatalf("offline read wasn't fast: %v", time.Since(started))
	}
	rec := do(t, "GET", srv.URL+"/devices/off", "")
	if h, _ := rec.body["health"].(map[string]interface{}); h["status"] != "offline" {
		t.Fatalf("device record should say offline: %s", rec.raw)
	}

	// A second request inside the backoff interval doesn't queue another probe.
	do(t, "GET", srv.URL+"/devices/off/power", "")
	time.Sleep(300 * time.Millisecond)
	if n := atomic.LoadInt32(&s.getCalls); n > 1 {
		t.Fatalf("offline device was called %d times", n)
	}

	recordTransportSuccess(key)
	if r := do(t, "GET", srv.URL+"/devices/off/power?wait=3000", ""); r.status != 200 {
		t.Fatalf("expected the device back, got %d %s", r.status, r.raw)
	}
	rec = do(t, "GET", srv.URL+"/devices/off", "")
	if h, _ := rec.body["health"].(map[string]interface{}); h["status"] != "online" {
		t.Fatalf("device record should say online: %s", rec.raw)
	}
}

func TestOfflineBackoffGrowsAndIsCapped(t *testing.T) {
	key := "backoff-host:23"
	t.Cleanup(func() { forgetHealth(key) })
	for i := 0; i < OfflineAfterFailures+10; i++ {
		recordTransportFailure(key, "timeout")
	}
	healthMutex.Lock()
	backoff := healthByKey[key].backoff
	healthMutex.Unlock()
	if backoff != time.Duration(OfflineRetryMax)*time.Second {
		t.Fatalf("backoff should cap at %ds, got %v", OfflineRetryMax, backoff)
	}
	if allowDeviceRead(key) {
		t.Fatalf("polling should skip an offline device between probes")
	}
}

func TestFewFailuresDontMarkOffline(t *testing.T) {
	key := "flaky-host:23"
	t.Cleanup(func() { forgetHealth(key) })
	for i := 0; i < OfflineAfterFailures-1; i++ {
		recordTransportFailure(key, "timeout")
	}
	recordTransportSuccess(key)
	recordTransportFailure(key, "timeout")
	if offline, _, _ := offlineStatus(key); offline {
		t.Fatalf("a success should reset the failure count")
	}
}

// ---- logging ----

func captureLog(t *testing.T, level, format string) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	t.Setenv("LOG_LEVEL", level)
	t.Setenv("LOG_FORMAT", format)
	applyLogSettings()
	logWriteMutex.Lock()
	logOut = &syncWriter{buf: &buf}
	logWriteMutex.Unlock()
	t.Cleanup(func() {
		logWriteMutex.Lock()
		logOut = os.Stdout
		logWriteMutex.Unlock()
		LogLevel, LogFormat = "info", "text"
		os.Unsetenv("LOG_LEVEL")
		os.Unsetenv("LOG_FORMAT")
		applyLogSettings()
	})
	return &buf
}

// syncWriter is written under logWriteMutex; reads happen after the writes we care about.
type syncWriter struct{ buf *bytes.Buffer }

func (w *syncWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }

func logText(buf *bytes.Buffer) string {
	logWriteMutex.Lock()
	defer logWriteMutex.Unlock()
	return buf.String()
}

func TestLogLevelFilters(t *testing.T) {
	buf := captureLog(t, "warn", "text")
	LogDebug("debug-line-xyz")
	Log("chatter-line-xyz")
	LogInfo("info-line-xyz")
	LogWarn("warn-line-xyz")
	LogError("error-line-xyz")
	out := logText(buf)
	for _, hidden := range []string{"debug-line-xyz", "chatter-line-xyz", "info-line-xyz"} {
		if strings.Contains(out, hidden) {
			t.Errorf("%s should be filtered at warn", hidden)
		}
	}
	for _, shown := range []string{"warn-line-xyz", "error-line-xyz"} {
		if !strings.Contains(out, shown) {
			t.Errorf("%s missing at warn", shown)
		}
	}
}

func TestLogJSONFormat(t *testing.T) {
	buf := captureLog(t, "info", "json")
	LogInfo("json-line-xyz")
	var entry map[string]interface{}
	for _, line := range strings.Split(strings.TrimSpace(logText(buf)), "\n") {
		if strings.Contains(line, "json-line-xyz") {
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatalf("not JSON: %s", line)
			}
		}
	}
	if entry["level"] != "info" || entry["msg"] != "json-line-xyz" || entry["time"] == nil || entry["service"] == nil {
		t.Fatalf("unexpected entry %v", entry)
	}
}

func TestRepeatedErrorsAreThrottledInLog(t *testing.T) {
	buf := captureLog(t, "info", "text")
	for i := 0; i < 20; i++ {
		AddToErrors("throttle-host:23", "same failure xyz")
	}
	if n := strings.Count(logText(buf), "same failure xyz"); n != 1 {
		t.Fatalf("expected the repeated error logged once, got %d", n)
	}
	takeErrors("throttle-host:23")
}

// ---- bounded memory ----

func TestStoredErrorsAreCapped(t *testing.T) {
	key := "cap-errors-host:23"
	for i := 0; i < maxErrorsPerDevice+50; i++ {
		AddToErrors(key, "error "+string(rune('A'+i%26)))
	}
	errs := takeErrors(key)
	if len(errs) != maxErrorsPerDevice {
		t.Fatalf("expected %d stored errors, got %d", maxErrorsPerDevice, len(errs))
	}
	for i, e := range errs {
		if strings.Contains(e["time"], "#") {
			t.Fatalf("time should not carry the sequence suffix: %q", e["time"])
		}
		if i > 0 && errs[i-1]["time"] > e["time"] {
			t.Fatalf("errors out of order")
		}
	}

	takeErrors("all")
	for i := 0; i < maxErrorsShared+20; i++ {
		AddToErrors("all", "service error")
	}
	if n := len(takeErrors("all")); n != maxErrorsShared {
		t.Fatalf("expected %d service errors, got %d", maxErrorsShared, n)
	}
}

func TestDeleteDeviceForgetsBookkeeping(t *testing.T) {
	srv := newServer(t, false, "")
	newStub(t, "forget-host")
	register(t, srv, "forget", "forget-host", "")
	key := socketKeyOf(t, "forget")
	if r := do(t, "GET", srv.URL+"/devices/forget/power?wait=3000", ""); r.status != 200 {
		t.Fatalf("read: %d %s", r.status, r.raw)
	}
	recordTransportFailure(key, "x")
	do(t, "DELETE", srv.URL+"/devices/forget", "")

	updatedMutex.Lock()
	for k := range updatedAt {
		if strings.HasPrefix(k, key+"\x00") {
			t.Errorf("updatedAt kept %q", k)
		}
	}
	updatedMutex.Unlock()
	healthMutex.Lock()
	_, kept := healthByKey[key]
	healthMutex.Unlock()
	if kept {
		t.Errorf("health kept for deleted device")
	}
}

// ---- devices file ----

func TestDevicesFileReload(t *testing.T) {
	srv := newServer(t, false, "")
	for _, h := range []string{"file-a", "file-b", "file-c", "api-host"} {
		newStub(t, h)
	}
	register(t, srv, "api-dev", "api-host", "")
	path := filepath.Join(t.TempDir(), "devices.json")
	write := func(content string, mtime time.Time) {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	t0 := time.Now().Add(-time.Hour)
	write(`[{"id":"file-a","host":"file-a","protocol":"tcp"},{"id":"file-b","host":"file-b","protocol":"tcp"}]`, t0)
	t.Setenv("DEVICES_FILE", path)
	if err := loadDevicesFromEnvironment(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		devicesFileMutex.Lock()
		devicesFromFile = map[string]Device{}
		devicesFileMutex.Unlock()
		for _, id := range []string{"file-a", "file-b", "file-c", "api-dev"} {
			deleteDevice(id)
		}
	})
	for _, id := range []string{"file-a", "file-b"} {
		if _, ok := getDevice(id); !ok {
			t.Fatalf("%s not loaded", id)
		}
	}

	// unchanged modification time: nothing is re-read
	write(`[]`, t0)
	checkDevicesFile(path)
	if _, ok := getDevice("file-a"); !ok {
		t.Fatalf("file re-read although its modification time didn't change")
	}

	// file-b dropped, file-a changed, file-c added
	write(`[{"id":"file-a","host":"file-a","port":2323,"protocol":"tcp"},{"id":"file-c","host":"file-c","protocol":"tcp"}]`, t0.Add(time.Minute))
	checkDevicesFile(path)
	if _, ok := getDevice("file-b"); ok {
		t.Errorf("file-b should be removed")
	}
	if d, ok := getDevice("file-c"); !ok || d == nil {
		t.Errorf("file-c should be added")
	}
	if d, _ := getDevice("file-a"); d == nil || d.Port != 2323 {
		t.Errorf("file-a should be updated")
	}
	if _, ok := getDevice("api-dev"); !ok {
		t.Errorf("a device added through the API was removed")
	}

	// a half-written file changes nothing
	write(`[{"id":"file-a"`, t0.Add(2*time.Minute))
	checkDevicesFile(path)
	if _, ok := getDevice("file-c"); !ok {
		t.Errorf("a broken file removed devices")
	}
}

// ---- metrics and status ----

func TestMetricsAndStatus(t *testing.T) {
	srv := newServer(t, false, "secret")
	newStub(t, "metrics-host")
	r := do(t, "GET", srv.URL+"/metrics", "", "X-API-Key", "secret")
	if r.status != 200 {
		t.Fatalf("metrics: %d", r.status)
	}
	for _, name := range []string{"openav_device_calls_total", "openav_device_call_seconds_bucket", "openav_queue_depth", "openav_devices{status=\"offline\"}", "openav_websocket_clients"} {
		if !strings.Contains(r.raw, name) {
			t.Errorf("metrics missing %s", name)
		}
	}
	s := do(t, "GET", srv.URL+"/status", "", "X-API-Key", "secret")
	if s.status != 200 || s.body["devices"] == nil || s.body["queueDepth"] == nil {
		t.Fatalf("status: %d %s", s.status, s.raw)
	}
	if h := do(t, "GET", srv.URL+"/healthz", ""); h.status != 200 {
		t.Fatalf("healthz must not need the API key: %d", h.status)
	}
}

// ---- socket I/O ----

func TestSocketIOForOneDeviceDoesntWaitOnAnother(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\r')
					if err != nil {
						return
					}
					c.Write([]byte("echo " + line))
				}
			}(conn)
		}
	}()

	healthy := "tcp|:@" + ln.Addr().String() // the form the registry builds
	stuck := "tcp|:@192.0.2.1:23"            // TEST-NET-1; stands in for a device mid connect timeout
	defer CloseSocketConnection(healthy)
	t.Cleanup(func() { forgetHealth(stuck); takeErrors(stuck) })
	// Usually waits out ConnectTimeout; where the address is refused at once the test is
	// weaker but still valid.
	go WriteLineToSocket(stuck, "hello\r")
	time.Sleep(50 * time.Millisecond)

	done := make(chan string, 1)
	go func() {
		if !WriteLineToSocket(healthy, "hello\r") {
			done <- "write failed"
			return
		}
		done <- ReadLineFromSocket(healthy)
	}()
	select {
	case got := <-done:
		if got != "echo hello" {
			t.Fatalf("unexpected reply %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("I/O to one device waited on another device's socket lock")
	}
}
