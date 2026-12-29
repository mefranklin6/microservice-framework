package framework

import (
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
)

// Stored errors are capped so a device nobody reads errors for can't grow memory forever.
const (
	maxErrorsPerDevice = 100
	maxErrorsShared    = 500 // "all" and other keys that aren't a device
)

var errorSequence atomic.Uint64

// errorKey is the key an error is stored under: the timestamp plus a sequence number, so
// two errors in the same microsecond don't overwrite each other and keys sort in order.
func errorKey() string {
	return fmt.Sprintf("%s#%06d", getTimeStamp(), errorSequence.Add(1)%1000000)
}

// errorTime strips the sequence suffix errorKey adds.
func errorTime(key string) string {
	if i := strings.LastIndexByte(key, '#'); i >= 0 {
		return key[:i]
	}
	return key
}

// trimErrorsLocked drops the oldest errors for socketKey beyond the cap.
// Must be called with deviceErrorsMutex held.
func trimErrorsLocked(socketKey string) {
	limit := maxErrorsPerDevice
	if socketKey == "all" || strings.ContainsRune(socketKey, ' ') {
		limit = maxErrorsShared
	}
	errs := deviceErrors[socketKey]
	if len(errs) <= limit {
		return
	}
	keys := make([]string, 0, len(errs))
	for k := range errs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys[:len(keys)-limit] {
		delete(errs, k)
	}
}

// forgetEndpointBookkeeping drops per-endpoint state once an endpoint stops being refreshed.
// Must be called with lastQueriedMutex held.
func forgetEndpointBookkeeping(socketKey, endPoint string, deviceDropped bool) {
	key := eventKey(socketKey, endPoint)
	updatedMutex.Lock()
	delete(updatedAt, key)
	updatedMutex.Unlock()
	if deviceDropped {
		delete(lastQueried, socketKey)
	}
}

// forgetEventBookkeeping drops the update times kept for every endpoint of socketKey.
func forgetEventBookkeeping(socketKey string) {
	prefix := socketKey + "\x00"
	updatedMutex.Lock()
	for k := range updatedAt {
		if strings.HasPrefix(k, prefix) {
			delete(updatedAt, k)
		}
	}
	updatedMutex.Unlock()
}
