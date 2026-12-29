package framework

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Log levels. LOG_LEVEL picks the lowest level printed (default info); LOG_FORMAT is text
// (default) or json. Log() is debug: most of its callers report per-call detail.
const (
	levelError = iota
	levelWarn
	levelInfo
	levelDebug
)

var levelNames = []string{"error", "warn", "info", "debug"}

var LogLevel = "info"  // LOG_LEVEL
var LogFormat = "text" // LOG_FORMAT

var (
	logLevelValue atomic.Int32 // a level constant
	logJSON       atomic.Bool
	logOut        io.Writer = os.Stdout // guarded by logWriteMutex
	logWriteMutex sync.Mutex

	timeZoneOnce sync.Once
	timeZone     *time.Location
)

func init() { logLevelValue.Store(levelInfo) }

// applyLogSettings reads LOG_LEVEL, LOG_FORMAT and TZ. Called at startup.
func applyLogSettings() {
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		LogLevel = v
	}
	if v := os.Getenv("LOG_FORMAT"); v != "" {
		LogFormat = v
	}
	level := levelInfo
	for i, name := range levelNames {
		if strings.EqualFold(LogLevel, name) {
			level = i
		}
	}
	logLevelValue.Store(int32(level))
	logJSON.Store(strings.EqualFold(LogFormat, "json"))
}

// logTimeZone is loaded once: TZ if set, otherwise America/New_York (the upstream default).
func logTimeZone() *time.Location {
	timeZoneOnce.Do(func() {
		name := os.Getenv("TZ")
		if name == "" {
			name = "America/New_York"
		}
		loc, err := time.LoadLocation(name)
		if err != nil {
			loc = time.UTC
		}
		timeZone = loc
	})
	return timeZone
}

func logEnabled(level int) bool {
	return int32(level) <= logLevelValue.Load()
}

// logAt writes one log line. socketKey, when known, is reported as the device id(s).
func logAt(level int, text string, socketKey string) {
	if !logEnabled(level) {
		return
	}
	text = redactSecrets(text)
	now := time.Now().In(logTimeZone())
	var line string
	if logJSON.Load() {
		entry := map[string]interface{}{
			"time":    now.Format(time.RFC3339Nano),
			"level":   levelNames[level],
			"service": MicroserviceName,
			"msg":     text,
		}
		if socketKey != "" {
			if ids := deviceIDsForSocketKey(socketKey); len(ids) > 0 {
				entry["device"] = strings.Join(ids, ",")
			}
		}
		data, _ := json.Marshal(entry)
		line = string(data)
	} else {
		ts := now.Format("2006-01-02 15:04:05.000000")
		switch level {
		case levelError:
			line = ts + " - \033[1;31m" + text + "\033[0m"
		case levelWarn:
			line = ts + " - WARN " + text
		default:
			line = ts + " - " + text
		}
	}
	logWriteMutex.Lock()
	fmt.Fprintln(logOut, line)
	logWriteMutex.Unlock()
}

// Exported so drivers can log at a level; Log() remains debug.
func LogError(text string) { logAt(levelError, text, "") }
func LogWarn(text string)  { logAt(levelWarn, text, "") }
func LogInfo(text string)  { logAt(levelInfo, text, "") }
func LogDebug(text string) { logAt(levelDebug, text, "") }

// Repeated errors are logged once per minute per device and message; the rest are counted.
const errorLogInterval = time.Minute

type repeatState struct {
	last       time.Time
	suppressed int
}

var (
	repeatMutex sync.Mutex
	repeats     = map[string]*repeatState{}
)

// logErrorThrottled logs an error unless the same one was logged for this device within
// the last minute. The next line logged for it says how many repeats were suppressed.
func logErrorThrottled(socketKey, message string) {
	now := time.Now()
	key := socketKey + "\x00" + message
	repeatMutex.Lock()
	st, ok := repeats[key]
	if ok && now.Sub(st.last) < errorLogInterval {
		st.suppressed++
		repeatMutex.Unlock()
		return
	}
	suppressed := 0
	if ok {
		suppressed = st.suppressed
	}
	repeats[key] = &repeatState{last: now}
	if len(repeats) > 10000 { // keep the map from growing: drop entries past their window
		for k, v := range repeats {
			if now.Sub(v.last) >= errorLogInterval {
				delete(repeats, k)
			}
		}
	}
	repeatMutex.Unlock()
	if suppressed > 0 {
		message += fmt.Sprintf(" (repeated %d more times in the last minute)", suppressed)
	}
	logAt(levelError, message, socketKey)
}
