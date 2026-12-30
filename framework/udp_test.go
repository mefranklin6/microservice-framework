package framework

import (
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
)

// fakeUDPDevice answers "<name>:<message>" to every packet. With replyFromOtherPort it
// answers from a second socket, like devices that reply from a different port.
func fakeUDPDevice(t *testing.T, ip, name string, replyFromOtherPort bool) string {
	t.Helper()
	in, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP(ip)})
	if err != nil {
		t.Skipf("can't listen on %s: %v", ip, err)
	}
	out := in
	if replyFromOtherPort {
		if out, err = net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP(ip)}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { in.Close(); out.Close() })
	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := in.ReadFromUDP(buf)
			if err != nil {
				return
			}
			reply := name + ":" + strings.TrimSpace(string(buf[:n])) + "\r"
			out.WriteToUDP([]byte(reply), from)
		}
	}()
	return in.LocalAddr().String()
}

// useUDPPort points the shared listener at a free local port for the test.
func useUDPPort(t *testing.T) {
	t.Helper()
	probe, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	port := probe.LocalAddr().(*net.UDPAddr).Port
	probe.Close()
	old := DefaultSocketPort
	DefaultSocketPort = port
	t.Cleanup(func() { DefaultSocketPort = old })
}

func udpAsk(t *testing.T, socketKey, message string) string {
	t.Helper()
	if !WriteLineToSocket(socketKey, message+"\r") {
		return "write failed"
	}
	return strings.Trim(ReadLineFromSocket(socketKey), "\x00 \r\n")
}

func TestUDPDevicesShareOneListener(t *testing.T) {
	useUDPPort(t)
	a := "udp|:@" + fakeUDPDevice(t, "127.0.0.1", "A", false)
	b := "udp|:@" + fakeUDPDevice(t, "127.0.0.1", "B", false)
	defer CloseSocketConnection(a)
	defer CloseSocketConnection(b)

	// Both open at once: with a socket per device, the second couldn't bind the port.
	if got := udpAsk(t, a, "hello"); got != "A:hello" {
		t.Fatalf("device A: %q", got)
	}
	if got := udpAsk(t, b, "hello"); got != "B:hello" {
		t.Fatalf("device B: %q", got)
	}
	if getUDPConn(a) == nil || getUDPConn(a) != getUDPConn(b) {
		t.Fatalf("devices should share one socket")
	}

	// In parallel, each device gets only its own replies.
	var wg sync.WaitGroup
	errs := make(chan string, 100)
	for _, dev := range []struct{ key, name string }{{a, "A"}, {b, "B"}} {
		wg.Add(1)
		go func(key, name string) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				msg := fmt.Sprintf("m%d", i)
				if got := udpAsk(t, key, msg); got != name+":"+msg {
					errs <- fmt.Sprintf("%s asked %s, got %q", name, msg, got)
				}
			}
		}(dev.key, dev.name)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}

	// The listener stays open until the last device closes.
	CloseSocketConnection(a)
	if got := udpAsk(t, b, "still"); got != "B:still" {
		t.Fatalf("device B after A closed: %q", got)
	}
	CloseSocketConnection(b)
	udpMutex.Lock()
	open := len(udpListeners)
	udpMutex.Unlock()
	if open != 0 {
		t.Fatalf("listener should close with its last device")
	}
}

func TestUDPReplyFromAnotherPort(t *testing.T) {
	useUDPPort(t)
	c := "udp|:@" + fakeUDPDevice(t, "127.0.0.2", "C", true)
	defer CloseSocketConnection(c)
	if got := udpAsk(t, c, "hi"); got != "C:hi" {
		t.Fatalf("reply from another port should reach the only device with that IP: %q", got)
	}
}
