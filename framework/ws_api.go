package framework

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/labstack/echo"
)

// Optional WebSocket interface: clients subscribe to device endpoints and get each change
// pushed to them, and can send gets and sets over the same connection.
var EnableWebSocket = false          // WEBSOCKET_ENABLED
var WebSocketMaxClients = 50         // WEBSOCKET_MAX_CLIENTS
var WebSocketSendBuffer = 256        // WEBSOCKET_SEND_BUFFER; a client whose queue fills is disconnected
var WebSocketPingInterval = 30       // seconds; WEBSOCKET_PING_S
var webSocketAllowedOrigins []string // WEBSOCKET_ALLOWED_ORIGINS; browser origins allowed besides the service's own

type wsClient struct {
	send   chan []byte
	cancel context.CancelFunc
	// deviceID -> cache key (setting+arg1+arg2) -> endpoint as the client wrote it ("volume/1").
	// The key "*" means every endpoint of the device.
	subs     map[string]map[string]string
	lastSent map[string]string // deviceID + "\x00" + cache key -> last value sent
	dropped  bool
}

type wsHub struct {
	mu      sync.Mutex
	clients map[*wsClient]struct{}
}

var hub = &wsHub{clients: map[*wsClient]struct{}{}}

func (h *wsHub) clientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

var hubOnce sync.Once

func startWebSocketHub() {
	hubOnce.Do(func() {
		cacheEventHook = hub.onCacheEvent
		errorEventHook = hub.onError
		go hub.keepSubscriptionsPolled()
		Log("WebSocket interface enabled at /ws")
	})
}

// ---- incoming and outgoing messages ----

type wsRequest struct {
	Op        string          `json:"op"`
	ID        string          `json:"id,omitempty"`
	Device    string          `json:"device"`
	Endpoint  string          `json:"endpoint,omitempty"`
	Endpoints []string        `json:"endpoints,omitempty"`
	Value     json.RawMessage `json:"value,omitempty"`
	Wait      *int            `json:"wait,omitempty"` // ms
}

type wsValueMessage struct {
	Type     string      `json:"type"`
	Device   string      `json:"device"`
	Endpoint string      `json:"endpoint"`
	Value    interface{} `json:"value"`
	Updated  string      `json:"updated,omitempty"`
}

type wsErrorMessage struct {
	Type    string `json:"type"`
	Device  string `json:"device,omitempty"`
	Message string `json:"message"`
}

type wsResultMessage struct {
	Type   string      `json:"type"`
	ID     string      `json:"id,omitempty"`
	Status int         `json:"status"`
	Body   interface{} `json:"body,omitempty"`
}

// splitEndpoint turns "volume/1" into setting "volume", arg1 "1".
func splitEndpoint(path string) (setting, arg1, arg2 string, ok bool) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || len(parts) > 3 || parts[0] == "" {
		return "", "", "", false
	}
	for len(parts) < 3 {
		parts = append(parts, "")
	}
	return parts[0], parts[1], parts[2], true
}

// ---- connection handling ----

func handleWebSocket(c echo.Context) error {
	hub.mu.Lock()
	full := len(hub.clients) >= WebSocketMaxClients
	hub.mu.Unlock()
	if full {
		return c.JSON(http.StatusServiceUnavailable, errorBody("too many WebSocket clients"))
	}

	conn, err := websocket.Accept(c.Response(), c.Request(), &websocket.AcceptOptions{
		OriginPatterns: webSocketAllowedOrigins, // clients that send no Origin (non-browsers) are always allowed
	})
	if err != nil {
		return nil // Accept has already written the error response
	}
	conn.SetReadLimit(1 << 20)

	ctx, cancel := context.WithCancel(context.Background())
	client := &wsClient{
		send:     make(chan []byte, WebSocketSendBuffer),
		cancel:   cancel,
		subs:     map[string]map[string]string{},
		lastSent: map[string]string{},
	}
	hub.mu.Lock()
	hub.clients[client] = struct{}{}
	hub.mu.Unlock()
	defer func() {
		cancel()
		hub.mu.Lock()
		client.dropped = true // replies still running in the background are discarded
		delete(hub.clients, client)
		hub.mu.Unlock()
		conn.Close(websocket.StatusNormalClosure, "")
	}()

	go client.writeLoop(ctx, conn)
	client.readLoop(ctx, conn)
	return nil
}

func (cl *wsClient) writeLoop(ctx context.Context, conn *websocket.Conn) {
	ping := time.NewTicker(time.Duration(maxInt(WebSocketPingInterval, 1)) * time.Second)
	defer ping.Stop()
	defer cl.cancel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-cl.send:
			wctx, done := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Write(wctx, websocket.MessageText, msg)
			done()
			if err != nil {
				return
			}
		case <-ping.C:
			pctx, done := context.WithTimeout(ctx, time.Duration(maxInt(WebSocketPingInterval, 1))*time.Second)
			err := conn.Ping(pctx)
			done()
			if err != nil {
				return
			}
		}
	}
}

func (cl *wsClient) readLoop(ctx context.Context, conn *websocket.Conn) {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var req wsRequest
		if err := json.Unmarshal(data, &req); err != nil {
			hub.enqueue(cl, wsResultMessage{Type: "result", Status: http.StatusBadRequest, Body: errorBody("message must be a JSON object")})
			continue
		}
		cl.handle(ctx, req)
	}
}

func (cl *wsClient) handle(ctx context.Context, req wsRequest) {
	reply := func(status int, body interface{}) {
		hub.enqueue(cl, wsResultMessage{Type: "result", ID: req.ID, Status: status, Body: body})
	}
	d, ok := getDevice(req.Device)
	if !ok {
		reply(http.StatusNotFound, errorBody("no device registered with id "+req.Device))
		return
	}
	switch req.Op {
	case "subscribe":
		if len(req.Endpoints) == 0 {
			reply(http.StatusBadRequest, errorBody("endpoints is required, e.g. [\"volume/1\"] or [\"*\"]"))
			return
		}
		for _, ep := range req.Endpoints {
			if _, _, _, ok := splitEndpoint(ep); !ok && ep != "*" {
				reply(http.StatusBadRequest, errorBody("invalid endpoint "+ep))
				return
			}
		}
		hub.subscribe(cl, d, req.Endpoints)
		reply(http.StatusOK, nil)
	case "unsubscribe":
		hub.unsubscribe(cl, d, req.Endpoints)
		reply(http.StatusOK, nil)
	case "get", "set":
		setting, arg1, arg2, ok := splitEndpoint(req.Endpoint)
		if !ok {
			reply(http.StatusBadRequest, errorBody("endpoint is required, e.g. \"volume/1\""))
			return
		}
		// Run in the background: a wait mustn't hold up the rest of this connection.
		go func() {
			var res apiResult
			if req.Op == "get" {
				wait := waitFromMessage(req.Wait, d.CacheMissWaitMs, CacheMissWait)
				res = readEndpoint(ctx, d, setting, arg1, arg2, wait)
			} else {
				wait := waitFromMessage(req.Wait, nil, SetWait)
				res = writeEndpoint(ctx, d, setting, arg1, arg2, req.Value, wait)
			}
			reply(res.status, res.body)
		}()
	default:
		reply(http.StatusBadRequest, errorBody("op must be subscribe, unsubscribe, get or set"))
	}
}

func waitFromMessage(requested *int, deviceDefault *int, globalDefault int) time.Duration {
	ms := globalDefault
	if deviceDefault != nil {
		ms = *deviceDefault
	}
	if requested != nil && *requested >= 0 {
		ms = *requested
	}
	if ms > CacheMissWaitMax {
		ms = CacheMissWaitMax
	}
	return time.Duration(ms) * time.Millisecond
}

// ---- hub ----

// enqueue never blocks: a client that can't keep up is disconnected.
func (h *wsHub) enqueue(cl *wsClient, msg interface{}) {
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.enqueueLocked(cl, data)
}

func (h *wsHub) enqueueLocked(cl *wsClient, data []byte) {
	if cl.dropped {
		return
	}
	select {
	case cl.send <- data:
	default:
		cl.dropped = true
		cl.cancel()
		Log("WebSocket client disconnected: its send queue was full")
	}
}

// subscribe reads the cache and queues refreshes before taking the hub lock: the hub lock
// must never be held while taking framework locks, because AddToErrors (which reaches the
// hub) can be called with framework locks held.
func (h *wsHub) subscribe(cl *wsClient, d *Device, endpoints []string) {
	touchLastQueried(d.socketKey)
	type initial struct{ key, name, value string }
	var initials []initial
	var refresh [][3]string
	names := map[string]string{}
	for _, ep := range endpoints {
		if ep == "*" {
			names["*"] = "*"
			deviceStatesMutex.Lock()
			for key, value := range deviceStates[d.socketKey] {
				initials = append(initials, initial{key, key, value})
			}
			deviceStatesMutex.Unlock()
			continue
		}
		setting, arg1, arg2, _ := splitEndpoint(ep)
		key := setting + arg1 + arg2
		names[key] = strings.Trim(ep, "/")
		if value, ok := cachedValue(d.socketKey, key); ok {
			initials = append(initials, initial{key, names[key], value})
		} else {
			refresh = append(refresh, [3]string{setting, arg1, arg2})
		}
	}

	h.mu.Lock()
	if cl.subs[d.ID] == nil {
		cl.subs[d.ID] = map[string]string{}
	}
	for key, name := range names {
		cl.subs[d.ID][key] = name
	}
	for _, in := range initials {
		h.sendValueLocked(cl, d, in.key, in.name, in.value)
	}
	h.mu.Unlock()

	for _, r := range refresh { // values arrive as events
		key := r[0] + r[1] + r[2]
		if !refreshInFlight(d.socketKey, key) && !functionStackExist("endPointRefresh", key, d.socketKey) {
			queueRefresh(d.socketKey, r[0], r[1], r[2], true)
		}
	}
}

func (h *wsHub) unsubscribe(cl *wsClient, d *Device, endpoints []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(endpoints) == 0 {
		delete(cl.subs, d.ID)
		return
	}
	for _, ep := range endpoints {
		key := ep
		if ep != "*" {
			setting, arg1, arg2, _ := splitEndpoint(ep)
			key = setting + arg1 + arg2
		}
		delete(cl.subs[d.ID], key)
		delete(cl.lastSent, d.ID+"\x00"+key)
	}
	if len(cl.subs[d.ID]) == 0 {
		delete(cl.subs, d.ID)
	}
}

// sendValueLocked pushes a value unless it's the placeholder or the same as last time.
func (h *wsHub) sendValueLocked(cl *wsClient, d *Device, key, endpointName, value string) {
	if value == `"unknown"` || cl.lastSent[d.ID+"\x00"+key] == value {
		return
	}
	var parsed interface{}
	if json.Unmarshal([]byte(value), &parsed) != nil {
		return
	}
	cl.lastSent[d.ID+"\x00"+key] = value
	msg := wsValueMessage{Type: "value", Device: d.ID, Endpoint: endpointName, Value: parsed}
	if t, ok := lastUpdated(d.socketKey, key); ok {
		msg.Updated = t.UTC().Format(time.RFC3339Nano)
	}
	if data, err := json.Marshal(msg); err == nil {
		h.enqueueLocked(cl, data)
	}
}

func (h *wsHub) onCacheEvent(ev cacheEvent) {
	if ev.kind == eventSet {
		if ev.err != nil {
			h.onError(ev.socketKey, "device rejected the change to "+ev.endPoint+": "+ev.err.Error())
		}
		return // a successful set already reached subscribers when the value was written
	}
	if ev.err != nil {
		return // read failures reach subscribers through AddToErrors
	}
	ids := deviceIDsForSocketKey(ev.socketKey)
	if len(ids) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for cl := range h.clients {
		for _, id := range ids {
			subs := cl.subs[id]
			if subs == nil {
				continue
			}
			name, ok := subs[ev.endPoint]
			if !ok {
				if _, all := subs["*"]; !all {
					continue
				}
				name = eventEndpointName(ev)
			}
			if d, ok := getDevice(id); ok {
				h.sendValueLocked(cl, d, ev.endPoint, name, ev.value)
			}
		}
	}
}

// eventEndpointName rebuilds "volume/1" from an event; values a driver wrote straight into
// the cache only have the joined cache key.
func eventEndpointName(ev cacheEvent) string {
	if ev.setting == "" {
		return ev.endPoint
	}
	name := ev.setting
	for _, a := range []string{ev.arg1, ev.arg2} {
		if a != "" {
			name += "/" + a
		}
	}
	return name
}

func (h *wsHub) onError(socketKey, message string) {
	ids := deviceIDsForSocketKey(socketKey)
	if len(ids) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for cl := range h.clients {
		for _, id := range ids {
			if cl.subs[id] == nil {
				continue
			}
			if data, err := json.Marshal(wsErrorMessage{Type: "error", Device: id, Message: redactSecrets(message)}); err == nil {
				h.enqueueLocked(cl, data)
			}
		}
	}
}

// keepSubscriptionsPolled stops the framework from letting subscribed endpoints go idle:
// polling normally stops KeepRefreshingFor seconds after the last request.
func (h *wsHub) keepSubscriptionsPolled() {
	for {
		time.Sleep(time.Duration(maxInt(WebSocketPingInterval, 1)) * time.Second)
		type want struct{ socketKey, setting, arg1, arg2, key string }
		var wants []want
		socketKeys := map[string]bool{}
		h.mu.Lock()
		for cl := range h.clients {
			for id, subs := range cl.subs {
				d, ok := getDevice(id)
				if !ok {
					continue
				}
				socketKeys[d.socketKey] = true
				for key, name := range subs {
					if key == "*" {
						continue
					}
					setting, arg1, arg2, _ := splitEndpoint(name)
					wants = append(wants, want{d.socketKey, setting, arg1, arg2, key})
				}
			}
		}
		h.mu.Unlock()
		for sk := range socketKeys {
			touchLastQueried(sk)
		}
		for _, w := range wants {
			if _, cached := cachedValue(w.socketKey, w.key); cached {
				continue // its refresh cycle is running
			}
			if !refreshInFlight(w.socketKey, w.key) && !functionStackExist("endPointRefresh", w.key, w.socketKey) {
				queueRefresh(w.socketKey, w.setting, w.arg1, w.arg2, true)
			}
		}
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
