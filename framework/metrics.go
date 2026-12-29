package framework

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/labstack/echo"
)

// Prometheus text-format metrics, without a client library.

type callMetrics struct {
	ok, failed, skipped atomic.Int64
	buckets             [len(durationBuckets) + 1]atomic.Int64 // last is +Inf
	sumMicros           atomic.Int64
}

var durationBuckets = [...]float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

var (
	readMetrics              callMetrics
	setMetrics               callMetrics
	metricDevicesWentOffline atomic.Int64
	startedAt                = time.Now()
)

func (m *callMetrics) observe(d time.Duration, err error) {
	if err != nil {
		m.failed.Add(1)
	} else {
		m.ok.Add(1)
	}
	secs := d.Seconds()
	i := 0
	for i < len(durationBuckets) && secs > durationBuckets[i] {
		i++
	}
	m.buckets[i].Add(1)
	m.sumMicros.Add(d.Microseconds())
}

func getMetrics(c echo.Context) error {
	var b strings.Builder
	write := func(format string, args ...interface{}) { fmt.Fprintf(&b, format, args...) }

	write("# HELP openav_device_calls_total Driver calls by kind and result.\n")
	write("# TYPE openav_device_calls_total counter\n")
	for _, k := range []struct {
		kind string
		m    *callMetrics
	}{{"read", &readMetrics}, {"set", &setMetrics}} {
		write("openav_device_calls_total{kind=%q,result=\"ok\"} %d\n", k.kind, k.m.ok.Load())
		write("openav_device_calls_total{kind=%q,result=\"error\"} %d\n", k.kind, k.m.failed.Load())
		write("openav_device_calls_total{kind=%q,result=\"skipped_offline\"} %d\n", k.kind, k.m.skipped.Load())
	}
	write("# HELP openav_device_call_seconds Driver call duration.\n")
	write("# TYPE openav_device_call_seconds histogram\n")
	for _, k := range []struct {
		kind string
		m    *callMetrics
	}{{"read", &readMetrics}, {"set", &setMetrics}} {
		var cumulative int64
		for i, le := range durationBuckets {
			cumulative += k.m.buckets[i].Load()
			write("openav_device_call_seconds_bucket{kind=%q,le=\"%g\"} %d\n", k.kind, le, cumulative)
		}
		cumulative += k.m.buckets[len(durationBuckets)].Load()
		write("openav_device_call_seconds_bucket{kind=%q,le=\"+Inf\"} %d\n", k.kind, cumulative)
		write("openav_device_call_seconds_sum{kind=%q} %g\n", k.kind, float64(k.m.sumMicros.Load())/1e6)
		write("openav_device_call_seconds_count{kind=%q} %d\n", k.kind, cumulative)
	}

	online, offline, unknown := healthCounts()
	write("# HELP openav_devices Registered devices by connection status.\n")
	write("# TYPE openav_devices gauge\n")
	write("openav_devices{status=\"online\"} %d\n", online)
	write("openav_devices{status=\"offline\"} %d\n", offline)
	write("openav_devices{status=\"unknown\"} %d\n", unknown)
	write("# HELP openav_devices_went_offline_total Times a device was marked offline.\n")
	write("# TYPE openav_devices_went_offline_total counter\n")
	write("openav_devices_went_offline_total %d\n", metricDevicesWentOffline.Load())

	write("# HELP openav_queue_depth Entries waiting on the function stack.\n")
	write("# TYPE openav_queue_depth gauge\n")
	write("openav_queue_depth %d\n", functionStackLen())
	write("# HELP openav_device_calls_running Driver calls running now.\n")
	write("# TYPE openav_device_calls_running gauge\n")
	write("openav_device_calls_running %d\n", callsRunning())
	write("# HELP openav_waiters Requests waiting for a device read or set.\n")
	write("# TYPE openav_waiters gauge\n")
	write("openav_waiters %d\n", waiterCount())
	write("# HELP openav_websocket_clients Connected WebSocket clients.\n")
	write("# TYPE openav_websocket_clients gauge\n")
	write("openav_websocket_clients %d\n", hub.clientCount())
	write("# HELP openav_uptime_seconds Seconds since the process started.\n")
	write("# TYPE openav_uptime_seconds gauge\n")
	write("openav_uptime_seconds %d\n", int64(time.Since(startedAt).Seconds()))

	return c.Blob(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", []byte(b.String()))
}

func getStatus(c echo.Context) error {
	online, offline, unknown := healthCounts()
	return c.JSON(http.StatusOK, map[string]interface{}{
		"name":              MicroserviceName,
		"frameworkVersion":  FrameworkVersion,
		"deviceConcurrency": DeviceConcurrency,
		"devices": map[string]int{
			"total": online + offline + unknown, "online": online, "offline": offline, "unknown": unknown,
		},
		"queueDepth":       functionStackLen(),
		"callsRunning":     callsRunning(),
		"websocketClients": hub.clientCount(),
		"uptimeSeconds":    int64(time.Since(startedAt).Seconds()),
	})
}
