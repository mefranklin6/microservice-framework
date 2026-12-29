package framework

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Device is one device the microservice controls. Control systems register devices by id
// and then address them as /devices/{id}/..., so credentials never appear in a URL.
type Device struct {
	ID       string `json:"id"`
	Host     string `json:"host"`
	Port     int    `json:"port,omitempty"`
	Protocol string `json:"protocol,omitempty"` // "", "tcp", "udp", "ssh" or "telnet"
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	// PasswordEnv names an environment variable holding the password, so a devices file
	// doesn't have to contain secrets. Only read when Password is empty.
	PasswordEnv string `json:"passwordEnv,omitempty"`
	// CacheMissWaitMs overrides CacheMissWait for this device (slow devices, serial gateways).
	CacheMissWaitMs *int `json:"cacheMissWaitMs,omitempty"`

	socketKey     string
	effectivePort int // Port, or the driver's default when Port is 0
}

var (
	registryMutex   sync.RWMutex
	devicesByID     = map[string]*Device{}
	idsBySocketKey  = map[string][]string{}
	secretRedactor  atomic.Pointer[strings.Replacer]
	validDeviceID   = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,128}$`)
	validProtocols  = map[string]bool{"": true, "tcp": true, "udp": true, "ssh": true, "telnet": true}
	errDeviceExists = errors.New("device already exists")
)

// The socketKey ("protocol|user:password@host:port") is split on these characters by the
// framework's connection code and by several drivers, so they can't appear in its parts.
const socketKeyReserved = "|@:/ "

func validateDevice(d *Device) error {
	if !validDeviceID.MatchString(d.ID) {
		return errors.New("id must be 1-128 characters of letters, digits, '.', '_', '~' or '-'")
	}
	d.Protocol = strings.ToLower(d.Protocol)
	if !validProtocols[d.Protocol] {
		return fmt.Errorf("protocol %q is invalid; use tcp, udp, ssh, telnet or leave it empty", d.Protocol)
	}
	if d.Protocol != "" && (UseUDP || UseTelnet || UseSSH) {
		return errors.New("this driver always uses the same protocol; leave protocol empty")
	}
	if d.Host == "" {
		return errors.New("host is required")
	}
	if strings.ContainsAny(d.Host, socketKeyReserved) {
		return errors.New("host must be a hostname or IPv4 address without a port; use the port field")
	}
	if d.Port < 0 || d.Port > 65535 {
		return errors.New("port must be between 1 and 65535")
	}
	if d.Password == "" && d.PasswordEnv != "" {
		d.Password = os.Getenv(d.PasswordEnv)
	}
	if strings.ContainsAny(d.Username, socketKeyReserved) || strings.ContainsAny(d.Password, "|@:") {
		return errors.New("username and password can't contain '|', '@' or ':' (the device drivers can't parse them)")
	}
	if d.CacheMissWaitMs != nil && *d.CacheMissWaitMs < 0 {
		return errors.New("cacheMissWaitMs can't be negative")
	}
	return nil
}

// buildSocketKey produces the same socketKey format the drivers have always received.
func buildSocketKey(d *Device) string {
	port := d.Port
	if port == 0 {
		if d.Protocol == "ssh" {
			port = DefaultSSHPort
		} else {
			port = DefaultSocketPort
		}
	}
	d.effectivePort = port
	key := d.Username + ":" + d.Password + "@" + d.Host + ":" + strconv.Itoa(port)
	if d.Protocol != "" {
		key = d.Protocol + "|" + key
	}
	return key
}

// putDevice validates and stores a device. With replace false an existing id is an error.
// It returns true when an existing device was replaced.
func putDevice(d Device, replace bool) (bool, error) {
	if err := validateDevice(&d); err != nil {
		return false, err
	}
	d.socketKey = buildSocketKey(&d)

	registryMutex.Lock()
	old, existed := devicesByID[d.ID]
	if existed && !replace {
		registryMutex.Unlock()
		return false, errDeviceExists
	}
	if existed {
		removeIDFromSocketKeyLocked(old)
	}
	devicesByID[d.ID] = &d
	idsBySocketKey[d.socketKey] = append(idsBySocketKey[d.socketKey], d.ID)
	rebuildRedactorLocked()
	registryMutex.Unlock()

	if existed && old.socketKey != d.socketKey {
		forgetSocketKeyIfUnused(old.socketKey)
	}
	return existed, nil
}

func deleteDevice(id string) bool {
	registryMutex.Lock()
	d, ok := devicesByID[id]
	if ok {
		delete(devicesByID, id)
		removeIDFromSocketKeyLocked(d)
	}
	registryMutex.Unlock()
	if ok {
		forgetSocketKeyIfUnused(d.socketKey)
		registryMutex.Lock()
		rebuildRedactorLocked() // after forgetting, so log lines about the old key stay redacted
		registryMutex.Unlock()
	}
	return ok
}

func removeIDFromSocketKeyLocked(d *Device) {
	ids := idsBySocketKey[d.socketKey]
	for i, id := range ids {
		if id == d.ID {
			ids = append(ids[:i], ids[i+1:]...)
			break
		}
	}
	if len(ids) == 0 {
		delete(idsBySocketKey, d.socketKey)
	} else {
		idsBySocketKey[d.socketKey] = ids
	}
}

// forgetSocketKeyIfUnused closes the connection and drops cached state for a socketKey
// no registered device uses any more. Queued refreshes for it age out on their own.
func forgetSocketKeyIfUnused(socketKey string) {
	registryMutex.RLock()
	_, inUse := idsBySocketKey[socketKey]
	registryMutex.RUnlock()
	if inUse {
		return
	}
	CloseSocketConnection(socketKey)
	deviceStatesMutex.Lock()
	delete(deviceStates, socketKey)
	deviceStatesMutex.Unlock()
	deviceErrorsMutex.Lock()
	delete(deviceErrors, socketKey)
	deviceErrorsMutex.Unlock()
	lastQueriedMutex.Lock()
	delete(lastQueried, socketKey)
	lastQueriedMutex.Unlock()
	forgetEventBookkeeping(socketKey)
	forgetHealth(socketKey)
}

func getDevice(id string) (*Device, bool) {
	registryMutex.RLock()
	d, ok := devicesByID[id]
	registryMutex.RUnlock()
	return d, ok
}

func listDevices() []*Device {
	registryMutex.RLock()
	list := make([]*Device, 0, len(devicesByID))
	for _, d := range devicesByID {
		list = append(list, d)
	}
	registryMutex.RUnlock()
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

func deviceIDsForSocketKey(socketKey string) []string {
	registryMutex.RLock()
	ids := append([]string(nil), idsBySocketKey[socketKey]...)
	registryMutex.RUnlock()
	return ids
}

// publicView is what the API returns for a device: the password is never sent back.
func (d *Device) publicView() map[string]interface{} {
	v := map[string]interface{}{"id": d.ID, "host": d.Host, "port": d.effectivePort, "protocol": d.Protocol}
	if d.Username != "" {
		v["username"] = d.Username
	}
	if d.Password != "" {
		v["password"] = "***"
	}
	if d.PasswordEnv != "" {
		v["passwordEnv"] = d.PasswordEnv
	}
	if d.CacheMissWaitMs != nil {
		v["cacheMissWaitMs"] = *d.CacheMissWaitMs
	}
	return v
}

// rebuildRedactorLocked refreshes the replacer used to scrub passwords from logs and
// error messages. Passwords are matched in socketKey form (":password@"), and on their
// own when they are long enough that replacing them won't mangle unrelated text.
func rebuildRedactorLocked() {
	var pairs []string
	seen := map[string]bool{}
	for _, d := range devicesByID {
		if d.Password == "" || seen[d.Password] {
			continue
		}
		seen[d.Password] = true
		pairs = append(pairs, ":"+d.Password+"@", ":***@")
		if len(d.Password) >= 6 {
			pairs = append(pairs, d.Password, "***")
		}
	}
	if len(pairs) == 0 {
		secretRedactor.Store(nil)
		return
	}
	secretRedactor.Store(strings.NewReplacer(pairs...))
}

func redactSecrets(text string) string {
	if r := secretRedactor.Load(); r != nil {
		return r.Replace(text)
	}
	return text
}

// loadDevicesFromEnvironment registers devices listed in the file named by DEVICES_FILE
// and in DEVICES_JSON (both JSON arrays of Device). Called once at startup.
func loadDevicesFromEnvironment() error {
	if path := os.Getenv("DEVICES_FILE"); path != "" {
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("reading DEVICES_FILE: %w", err)
		}
		devicesFileMutex.Lock()
		devicesFileModTime = info.ModTime()
		devicesFileMutex.Unlock()
		if err := syncDevicesFile(path); err != nil {
			return err
		}
	}
	if inline := os.Getenv("DEVICES_JSON"); inline != "" {
		var list []Device
		if err := json.Unmarshal([]byte(inline), &list); err != nil {
			return fmt.Errorf("DEVICES_JSON must be a JSON array: %w", err)
		}
		for _, d := range list {
			if _, err := putDevice(d, true); err != nil {
				return fmt.Errorf("device %q: %w", d.ID, err)
			}
			LogInfo("Registered device " + d.ID)
		}
	}
	return nil
}

// DevicesFileCheckEvery is how often, in seconds, DEVICES_FILE is checked for changes.
var DevicesFileCheckEvery = 30

var (
	devicesFileMutex   sync.Mutex
	devicesFileModTime time.Time
	// devices registered from DEVICES_FILE, by id, with the record as last read
	devicesFromFile = map[string]Device{}
)

// syncDevicesFile makes the registry match the devices file: new and changed records are
// registered, and devices that came from the file but are no longer in it are removed.
// Devices added through the API are left alone. Nothing changes if the file doesn't parse.
func syncDevicesFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading DEVICES_FILE: %w", err)
	}
	var list []Device
	if err := json.Unmarshal(data, &list); err != nil {
		return fmt.Errorf("DEVICES_FILE must be a JSON array: %w", err)
	}
	devicesFileMutex.Lock()
	defer devicesFileMutex.Unlock()

	listed := make(map[string]bool, len(list))
	var firstErr error
	for _, d := range list {
		listed[d.ID] = true
		if old, ok := devicesFromFile[d.ID]; ok && reflect.DeepEqual(old, d) {
			continue
		}
		if _, err := putDevice(d, true); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("device %q: %w", d.ID, err)
			}
			AddToErrors("all", "DEVICES_FILE - device "+d.ID+": "+err.Error())
			continue
		}
		devicesFromFile[d.ID] = d
		LogInfo("Registered device " + d.ID)
	}
	for id := range devicesFromFile {
		if !listed[id] {
			delete(devicesFromFile, id)
			if deleteDevice(id) {
				LogInfo("Removed device " + id + " (no longer in DEVICES_FILE)")
			}
		}
	}
	return firstErr
}

// watchDevicesFile re-reads DEVICES_FILE when its modification time changes.
func watchDevicesFile() {
	path := os.Getenv("DEVICES_FILE")
	if path == "" || DevicesFileCheckEvery <= 0 {
		return
	}
	ticker := time.NewTicker(time.Duration(DevicesFileCheckEvery) * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		checkDevicesFile(path)
	}
}

func checkDevicesFile(path string) {
	info, err := os.Stat(path)
	if err != nil {
		logErrorThrottled("all", "DEVICES_FILE - "+err.Error())
		return
	}
	devicesFileMutex.Lock()
	changed := !info.ModTime().Equal(devicesFileModTime)
	devicesFileMutex.Unlock()
	if !changed {
		return
	}
	if err := syncDevicesFile(path); err != nil {
		LogWarn("DEVICES_FILE reload: " + err.Error())
		var syntaxErr *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &syntaxErr) || errors.As(err, &typeErr) {
			return // probably caught mid-write; try again next time
		}
	}
	devicesFileMutex.Lock()
	devicesFileModTime = info.ModTime()
	devicesFileMutex.Unlock()
	LogInfo("Reloaded DEVICES_FILE")
}
