package framework

import (
	"errors"
	"sync"
	"time"
)

// Device health tracks whether a device can be reached at all. Only transport results
// count (connecting, or an HTTP request getting a response): a driver error can just mean
// an unsupported setting. After OfflineAfterFailures consecutive connection failures a
// device is offline: polls and reads skip it instead of waiting out connect timeouts, and
// it is probed with exponential backoff until it answers again.

var OfflineAfterFailures = 3 // OFFLINE_AFTER_FAILURES
var OfflineRetryMax = 300    // seconds; OFFLINE_RETRY_MAX_S

const offlineRetryMin = 10 * time.Second

var errDeviceOffline = errors.New("device offline")

type deviceHealth struct {
	failures     int
	offline      bool
	since        time.Time // when it went offline
	lastSuccess  time.Time
	lastError    string
	lastErrorAt  time.Time
	backoff      time.Duration
	nextProbe    time.Time
	probePending bool // a request has queued a probe; let the next device call through
}

var (
	healthMutex sync.Mutex
	healthByKey = map[string]*deviceHealth{}
)

func healthFor(socketKey string) *deviceHealth {
	h, ok := healthByKey[socketKey]
	if !ok {
		h = &deviceHealth{}
		healthByKey[socketKey] = h
	}
	return h
}

func recordTransportFailure(socketKey, message string) {
	now := time.Now()
	healthMutex.Lock()
	h := healthFor(socketKey)
	h.failures++
	h.lastError = redactSecrets(message)
	h.lastErrorAt = now
	wentOffline := false
	if !h.offline && h.failures >= maxInt(OfflineAfterFailures, 1) {
		h.offline = true
		h.since = now
		h.backoff = offlineRetryMin
		wentOffline = true
	} else if h.offline {
		h.backoff *= 2
		if limit := time.Duration(maxInt(OfflineRetryMax, 10)) * time.Second; h.backoff > limit {
			h.backoff = limit
		}
	}
	if h.offline {
		h.nextProbe = now.Add(h.backoff)
	}
	healthMutex.Unlock()
	if wentOffline {
		metricDevicesWentOffline.Add(1)
		logAt(levelWarn, "device offline after repeated connection failures: "+socketKey+" - "+message, socketKey)
	}
}

func recordTransportSuccess(socketKey string) {
	healthMutex.Lock()
	h := healthFor(socketKey)
	wasOffline := h.offline
	h.failures = 0
	h.offline = false
	h.probePending = false
	h.lastSuccess = time.Now()
	healthMutex.Unlock()
	if wasOffline {
		logAt(levelInfo, "device back online: "+socketKey, socketKey)
	}
}

// allowDeviceRead reports whether a polling read may call the device now. Offline devices
// are only called for a probe: one queued by a request, or one due by the backoff schedule.
func allowDeviceRead(socketKey string) bool {
	healthMutex.Lock()
	defer healthMutex.Unlock()
	h, ok := healthByKey[socketKey]
	if !ok || !h.offline {
		return true
	}
	if h.probePending {
		h.probePending = false
		return true
	}
	if now := time.Now(); !now.Before(h.nextProbe) {
		h.nextProbe = now.Add(h.backoff)
		return true
	}
	return false
}

// offlineStatus is used by requests: whether the device is offline, since when, and whether
// this request should queue a probe (at most one per backoff interval).
func offlineStatus(socketKey string) (offline bool, since time.Time, probe bool) {
	healthMutex.Lock()
	defer healthMutex.Unlock()
	h, ok := healthByKey[socketKey]
	if !ok || !h.offline {
		return false, time.Time{}, false
	}
	now := time.Now()
	if !h.probePending && !now.Before(h.nextProbe) {
		h.probePending = true
		h.nextProbe = now.Add(h.backoff)
		probe = true
	}
	return true, h.since, probe
}

type healthView struct {
	Status       string `json:"status"` // online, offline or unknown
	OfflineSince string `json:"offlineSince,omitempty"`
	LastSuccess  string `json:"lastSuccess,omitempty"`
	LastError    string `json:"lastError,omitempty"`
	LastErrorAt  string `json:"lastErrorAt,omitempty"`
}

func deviceHealthView(socketKey string) healthView {
	healthMutex.Lock()
	defer healthMutex.Unlock()
	h, ok := healthByKey[socketKey]
	if !ok {
		return healthView{Status: "unknown"}
	}
	v := healthView{Status: "online", LastError: h.lastError}
	if h.offline {
		v.Status = "offline"
		v.OfflineSince = h.since.UTC().Format(time.RFC3339)
	} else if h.lastSuccess.IsZero() {
		v.Status = "unknown"
	}
	if !h.lastSuccess.IsZero() {
		v.LastSuccess = h.lastSuccess.UTC().Format(time.RFC3339)
	}
	if !h.lastErrorAt.IsZero() {
		v.LastErrorAt = h.lastErrorAt.UTC().Format(time.RFC3339)
	}
	return v
}

func forgetHealth(socketKey string) {
	healthMutex.Lock()
	delete(healthByKey, socketKey)
	healthMutex.Unlock()
}

// healthCounts returns how many registered devices are online, offline or unknown.
func healthCounts() (online, offline, unknown int) {
	for _, d := range listDevices() {
		switch deviceHealthView(d.socketKey).Status {
		case "online":
			online++
		case "offline":
			offline++
		default:
			unknown++
		}
	}
	return
}
