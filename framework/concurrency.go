package framework

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/ssh"
)

// DeviceConcurrency controls whether driver calls for different devices may run at the same
// time (DEVICE_CONCURRENCY):
//   - "serial" (default): one driver call at a time across the whole microservice. Safe for
//     drivers that keep shared state without locking it.
//   - "parallel": calls for different devices run concurrently; calls for one device never do.
var DeviceConcurrency = "serial"

// MaxConcurrentDeviceCalls caps how many driver calls run at once in parallel mode
// (MAX_CONCURRENT_DEVICE_CALLS).
var MaxConcurrentDeviceCalls = 128

// parallelDevices is DeviceConcurrency as read at startup.
var parallelDevices atomic.Bool

func applyConcurrencySettings() {
	parallelDevices.Store(DeviceConcurrency == "parallel")
}

var (
	deviceLocks sync.Map // socketKey -> *sync.Mutex, serializes driver calls per device
	socketLocks sync.Map // socketKey -> *sync.Mutex, serializes socket I/O per device

	callSlotsOnce sync.Once
	callSlots     chan struct{}
)

func mutexFor(m *sync.Map, socketKey string) *sync.Mutex {
	l, _ := m.LoadOrStore(socketKey, &sync.Mutex{})
	return l.(*sync.Mutex)
}

// lockDevice takes the lock a driver call needs and returns the function that releases it.
// Calling that function more than once is harmless: the panic handlers in endPointRefresh
// and updateDoOnce may run after the lock was already released.
func lockDevice(socketKey string) func() {
	l := &deviceMutex
	if parallelDevices.Load() {
		l = mutexFor(&deviceLocks, socketKey)
	}
	l.Lock()
	var once sync.Once
	return func() { once.Do(l.Unlock) }
}

// lockSocket serializes connection set-up and I/O for one device. The connection maps
// themselves are guarded by connectionsMutex, which is only held for map access.
func lockSocket(socketKey string) func() {
	l := mutexFor(&socketLocks, socketKey)
	l.Lock()
	return l.Unlock
}

// acquireCallSlot blocks until fewer than MaxConcurrentDeviceCalls calls are running.
func acquireCallSlot() func() {
	slots := callSlotPool()
	slots <- struct{}{}
	return func() { <-slots }
}

// callsRunning is how many driver calls hold a slot right now.
func callsRunning() int {
	return len(callSlotPool())
}

func callSlotPool() chan struct{} {
	callSlotsOnce.Do(func() {
		n := MaxConcurrentDeviceCalls
		if n < 1 {
			n = 1
		}
		callSlots = make(chan struct{}, n)
	})
	return callSlots
}

// ---- connection map access (short holds of connectionsMutex) ----

func getTCPConn(socketKey string) *net.TCPConn {
	connectionsMutex.Lock()
	defer connectionsMutex.Unlock()
	return connectionsTCP[socketKey]
}

func getUDPConn(socketKey string) *net.UDPConn {
	connectionsMutex.Lock()
	defer connectionsMutex.Unlock()
	return connectionsUDP[socketKey]
}

func getSSHClient(socketKey string) *ssh.Client {
	connectionsMutex.Lock()
	defer connectionsMutex.Unlock()
	return connectionsSSH[socketKey]
}

func getReader(socketKey string) *bufio.Reader {
	connectionsMutex.Lock()
	defer connectionsMutex.Unlock()
	return global_reader[socketKey]
}

func setReader(socketKey string, r *bufio.Reader) {
	connectionsMutex.Lock()
	global_reader[socketKey] = r
	connectionsMutex.Unlock()
}

func deleteReader(socketKey string) {
	connectionsMutex.Lock()
	delete(global_reader, socketKey)
	connectionsMutex.Unlock()
}
