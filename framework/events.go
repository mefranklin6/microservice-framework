package framework

import (
	"sync"
	"time"
)

// Cache events tie the device-polling engine to the HTTP API and WebSocket hub without
// changing anything drivers see. The engine publishes an event whenever a device read
// finishes, a set finishes, or a value is written into the cache.

type eventKind int

const (
	eventRefresh eventKind = iota // endPointRefresh finished a device read (value or err)
	eventSet                      // updateDoOnce finished a device set (value or err)
	eventWrite                    // a value was written into the cache without a device call
)

type cacheEvent struct {
	kind      eventKind
	socketKey string
	endPoint  string // setting+arg1+arg2, the cache key
	setting   string
	arg1      string
	arg2      string
	value     string // JSON text as stored in the cache
	err       error
}

type waitResult struct {
	value string
	err   error
}

var (
	waitersMutex sync.Mutex
	waiters      = map[string][]chan waitResult{}

	updatedMutex sync.Mutex
	updatedAt    = map[string]time.Time{}

	inFlightMutex sync.Mutex
	inFlight      = map[string]int{}

	// set by the WebSocket hub when it's enabled
	cacheEventHook func(cacheEvent)
	errorEventHook func(socketKey string, message string)
)

func eventKey(socketKey, endPoint string) string {
	return socketKey + "\x00" + endPoint
}

func waiterKey(kind eventKind, socketKey, endPoint string) string {
	if kind == eventSet {
		return "set\x00" + eventKey(socketKey, endPoint)
	}
	return "get\x00" + eventKey(socketKey, endPoint)
}

// registerWaiter returns a channel that receives the result of the next device read
// (eventRefresh) or set (eventSet) for an endpoint, and a function that unregisters it.
// Register before queueing the work, so the result can't be missed.
func registerWaiter(kind eventKind, socketKey, endPoint string) (<-chan waitResult, func()) {
	ch := make(chan waitResult, 1)
	key := waiterKey(kind, socketKey, endPoint)
	waitersMutex.Lock()
	waiters[key] = append(waiters[key], ch)
	waitersMutex.Unlock()

	cancel := func() {
		waitersMutex.Lock()
		defer waitersMutex.Unlock()
		list := waiters[key]
		for i, c := range list {
			if c == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(waiters, key)
		} else {
			waiters[key] = list
		}
	}
	return ch, cancel
}

func notifyWaiters(kind eventKind, socketKey, endPoint string, result waitResult) {
	key := waiterKey(kind, socketKey, endPoint)
	waitersMutex.Lock()
	list := waiters[key]
	delete(waiters, key)
	waitersMutex.Unlock()
	for _, ch := range list {
		select { // buffered and signalled once, so this never blocks
		case ch <- result:
		default:
		}
	}
}

func waiterCount() int {
	waitersMutex.Lock()
	defer waitersMutex.Unlock()
	n := 0
	for _, list := range waiters {
		n += len(list)
	}
	return n
}

func publishCacheEvent(ev cacheEvent) {
	switch ev.kind {
	case eventRefresh, eventSet:
		notifyWaiters(ev.kind, ev.socketKey, ev.endPoint, waitResult{value: ev.value, err: ev.err})
	}
	if ev.err == nil && ev.kind != eventSet {
		updatedMutex.Lock()
		updatedAt[eventKey(ev.socketKey, ev.endPoint)] = time.Now()
		updatedMutex.Unlock()
	}
	if hook := cacheEventHook; hook != nil {
		hook(ev)
	}
}

func publishErrorEvent(socketKey, message string) {
	if hook := errorEventHook; hook != nil {
		hook(socketKey, message)
	}
}

func lastUpdated(socketKey, endPoint string) (time.Time, bool) {
	updatedMutex.Lock()
	t, ok := updatedAt[eventKey(socketKey, endPoint)]
	updatedMutex.Unlock()
	return t, ok
}

// In-flight tracking lets a cache-miss GET wait for a device read that is already running
// instead of queueing a second one.
func markRefreshInFlight(socketKey, endPoint string) {
	inFlightMutex.Lock()
	inFlight[eventKey(socketKey, endPoint)]++
	inFlightMutex.Unlock()
}

func clearRefreshInFlight(socketKey, endPoint string) {
	key := eventKey(socketKey, endPoint)
	inFlightMutex.Lock()
	if inFlight[key] <= 1 {
		delete(inFlight, key)
	} else {
		inFlight[key]--
	}
	inFlightMutex.Unlock()
}

func refreshInFlight(socketKey, endPoint string) bool {
	inFlightMutex.Lock()
	defer inFlightMutex.Unlock()
	return inFlight[eventKey(socketKey, endPoint)] > 0
}

// queueRefresh schedules a device read for an endpoint using the same function-stack
// entries the framework has always used. urgent puts it ahead of normal polling (after
// pending sets), replacing any slower copy already queued.
func queueRefresh(socketKey, setting, arg1, arg2 string, urgent bool) {
	const fn = "endPointRefresh"
	endPoint := setting + arg1 + arg2
	entry := []string{fn, endPoint, socketKey, setting, endPoint}
	if arg1 != "" {
		entry = append(entry, arg1)
	}
	if arg2 != "" {
		entry = append(entry, arg2)
	}
	if urgent {
		functionStackRemove(fn, endPoint, socketKey)
		functionStackInsertAfterUpdates(entry)
		return
	}
	if checkFunctionAppend(fn, endPoint, socketKey) {
		functionStackAppend(entry)
	}
}

// setFailed runs when a device rejects a set (or its driver panics). The value written into
// the cache when the PUT arrived was never confirmed, so it's dropped and the real value is
// read back from the device.
func setFailed(socketKey, setting string, endPointArgs []string, err error) {
	arg1, arg2 := "", ""
	if len(endPointArgs) > 0 {
		arg1 = endPointArgs[0]
	}
	if len(endPointArgs) > 1 {
		arg2 = endPointArgs[1]
	}
	endPoint := setting + arg1 + arg2
	deviceStatesMutex.Lock()
	if states, ok := deviceStates[socketKey]; ok {
		delete(states, endPoint)
	}
	deviceStatesMutex.Unlock()
	queueRefresh(socketKey, setting, arg1, arg2, true)
	publishCacheEvent(cacheEvent{kind: eventSet, socketKey: socketKey, endPoint: endPoint,
		setting: setting, arg1: arg1, arg2: arg2, err: err})
}

func touchLastQueried(socketKey string) {
	lastQueriedMutex.Lock()
	lastQueried[socketKey] = time.Now()
	lastQueriedMutex.Unlock()
}
