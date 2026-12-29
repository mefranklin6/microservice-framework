package framework

import "net/http"

// Device drivers compile against these exported names. If one is removed or its signature
// changes, this file stops compiling. Keep it in step with what the drivers use.
var (
	_ func(MainGetFunc)                                                                         = RegisterMainGetFunc
	_ func(MainSetFunc)                                                                         = RegisterMainSetFunc
	_ func()                                                                                    = Startup
	_ func(string)                                                                              = Log
	_ func(string, string)                                                                      = AddToErrors
	_ func(string, string) bool                                                                 = WriteLineToSocket
	_ func(string) string                                                                       = ReadLineFromSocket
	_ func(string)                                                                              = CloseSocketConnection
	_ func(string) bool                                                                         = CheckConnectionsMapExists
	_ func(string, string, string) (string, error)                                              = DoPost
	_ func(string, string, string, map[string]string, string) (http.Header, int, string, error) = HTTPRequest
	_ func(string, string) string                                                               = GetDeviceStateEndpoint
	_ func(string, string, string)                                                              = SetDeviceStateEndpoint
	_ func(string, string) bool                                                                 = CheckForEndPointInCache
	_ func(string) string                                                                       = GetDeviceProtocol
	_ func(string) string                                                                       = StripProtocolPrefix

	_ *string                       = &MicroserviceName
	_ *int                          = &DefaultSocketPort
	_ *int                          = &DefaultSSHPort
	_ *string                       = &CheckFunctionAppendBehavior
	_ *bool                         = &KeepAlive
	_ *bool                         = &KeepAlivePolling
	_ *bool                         = &DisconnectAfterDoneRefreshing
	_ *bool                         = &UseUDP
	_ *bool                         = &UseTelnet
	_ *bool                         = &UseSSH
	_ *string                       = &SSHMode
	_ *string                       = &SSHAuthType
	_ *int                          = &GlobalDelimiter
	_ *int                          = &ConnectTimeout
	_ *int                          = &ReadTimeout
	_ *int                          = &TryReadTimeout
	_ *int                          = &WriteTimeout
	_ *int                          = &RefreshDataPointsEvery
	_ *int                          = &ReadNoSleepTries
	_ *int                          = &MaxReadTries
	_ *int                          = &ReadFailSleep
	_ *map[string]map[string]string = &RelatedActions
)
