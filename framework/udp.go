package framework

import (
	"errors"
	"net"
	"strconv"
	"sync"
	"time"
)

// UDP devices share one listening socket per local port. Drivers send from DefaultSocketPort
// because some devices reply to that port, or reply from a different port than the one they
// were sent to. A socket per device would make every device after the first fail to bind.
//
// A reader goroutine per listener hands each packet to the device it came from: the device
// with that exact address, or else the only device with that IP address.

const udpQueueLength = 64 // packets kept per device until the driver reads them

type udpDevice struct {
	remote *net.UDPAddr
	queue  chan []byte
}

type udpListener struct {
	conn    *net.UDPConn
	port    int
	devices map[string]*udpDevice // socketKey -> device; guarded by udpMutex
}

var (
	udpMutex         sync.Mutex
	udpListeners     = map[int]*udpListener{}    // local port -> listener
	udpListenerOfKey = map[string]*udpListener{} // socketKey -> listener
)

// udpTimeout is returned by readUDP when nothing arrived in time. It is a net.Error with
// Timeout() true, so callers treat it like a socket read timeout.
type udpTimeout struct{}

func (udpTimeout) Error() string   { return "i/o timeout" }
func (udpTimeout) Timeout() bool   { return true }
func (udpTimeout) Temporary() bool { return true }

var errUDPNotOpen = errors.New("UDP device not open")

// openUDP registers socketKey with the shared listener for DefaultSocketPort, opening the
// listener if needed, and returns the listener's socket.
func openUDP(socketKey, socketAddress string) (*net.UDPConn, error) {
	remote, err := net.ResolveUDPAddr("udp", socketAddress)
	if err != nil {
		return nil, err
	}
	udpMutex.Lock()
	defer udpMutex.Unlock()
	port := DefaultSocketPort
	l, ok := udpListeners[port]
	if !ok {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
		if err != nil {
			return nil, err
		}
		l = &udpListener{conn: conn, port: port, devices: map[string]*udpDevice{}}
		udpListeners[port] = l
		go l.readLoop()
	}
	if d, ok := l.devices[socketKey]; ok {
		d.remote = remote
	} else {
		l.devices[socketKey] = &udpDevice{remote: remote, queue: make(chan []byte, udpQueueLength)}
	}
	udpListenerOfKey[socketKey] = l
	return l.conn, nil
}

// closeUDP unregisters socketKey, closing the listener when no device uses it any more.
func closeUDP(socketKey string) {
	udpMutex.Lock()
	defer udpMutex.Unlock()
	l, ok := udpListenerOfKey[socketKey]
	if !ok {
		return
	}
	delete(udpListenerOfKey, socketKey)
	delete(l.devices, socketKey)
	if len(l.devices) == 0 {
		delete(udpListeners, l.port)
		_ = l.conn.Close() // ends readLoop
	}
}

// udpRemote is the address packets for socketKey are sent to.
func udpRemote(socketKey string) *net.UDPAddr {
	udpMutex.Lock()
	defer udpMutex.Unlock()
	if l, ok := udpListenerOfKey[socketKey]; ok {
		if d, ok := l.devices[socketKey]; ok {
			return d.remote
		}
	}
	return nil
}

// readUDP waits up to timeout for the next packet from socketKey's device.
func readUDP(socketKey string, timeout time.Duration) ([]byte, error) {
	udpMutex.Lock()
	var d *udpDevice
	if l, ok := udpListenerOfKey[socketKey]; ok {
		d = l.devices[socketKey]
	}
	udpMutex.Unlock()
	if d == nil {
		return nil, errUDPNotOpen
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case p := <-d.queue:
		return p, nil
	case <-timer.C:
		return nil, udpTimeout{}
	}
}

func (l *udpListener) readLoop() {
	buf := make([]byte, 65535)
	for {
		n, from, err := l.conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			logErrorThrottled("all", "UDP listener on port "+strconv.Itoa(l.port)+": "+err.Error())
			time.Sleep(10 * time.Millisecond)
			continue
		}
		packet := append([]byte(nil), buf[:n]...)
		udpMutex.Lock()
		d := l.deviceFor(from)
		udpMutex.Unlock()
		if d == nil {
			Log("UDP listener on port " + strconv.Itoa(l.port) + " - dropped a packet from " + from.String() + ": no device with that address")
			continue
		}
		for { // queue it, dropping the oldest packet if the driver has fallen behind
			select {
			case d.queue <- packet:
			default:
				select {
				case <-d.queue:
				default:
				}
				continue
			}
			break
		}
	}
}

// deviceFor finds the device a packet came from. Must be called with udpMutex held.
func (l *udpListener) deviceFor(from *net.UDPAddr) *udpDevice {
	var sameIP *udpDevice
	matches := 0
	for _, d := range l.devices {
		if !d.remote.IP.Equal(from.IP) {
			continue
		}
		if d.remote.Port == from.Port {
			return d
		}
		sameIP = d
		matches++
	}
	if matches == 1 {
		return sameIP // a device replying from another port
	}
	return nil
}
