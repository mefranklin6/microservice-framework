package framework

import (
	_ "embed"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"sync"

	"github.com/labstack/echo"
)

// FrameworkVersion is reported by /info and in the OpenAPI document.
const FrameworkVersion = "2.2.0"

//go:embed openapi_base.json
var openAPIBase []byte

//go:embed asyncapi.json
var asyncAPIDoc []byte

// EndpointSpec describes one driver endpoint for the OpenAPI document. Registering
// endpoints is optional: unregistered ones still work through the generic routes.
type EndpointSpec struct {
	Setting     string                 // first path segment after the device id, e.g. "volume"
	Args        []string               // names of up to two following path segments, e.g. ["channel"]
	Description string                 //
	Readable    bool                   // supports GET
	Writable    bool                   // supports PUT
	ValueSchema map[string]interface{} // JSON Schema of the value, e.g. {"type": "integer", "minimum": 0}
}

var (
	endpointSpecsMutex sync.Mutex
	endpointSpecs      []EndpointSpec
)

// RegisterEndpoint adds a driver endpoint to the generated OpenAPI document.
func RegisterEndpoint(spec EndpointSpec) {
	if spec.Setting == "" || len(spec.Args) > 2 {
		AddToErrors("all", "RegisterEndpoint - an endpoint needs a setting and at most two args")
		return
	}
	endpointSpecsMutex.Lock()
	endpointSpecs = append(endpointSpecs, spec)
	endpointSpecsMutex.Unlock()
}

func getOpenAPI(c echo.Context) error {
	doc, err := buildOpenAPI()
	if err != nil {
		return c.JSON(http.StatusInternalServerError, errorBody("couldn't build the OpenAPI document: "+err.Error()))
	}
	return c.JSON(http.StatusOK, doc)
}

func getAsyncAPI(c echo.Context) error {
	return c.JSONBlob(http.StatusOK, asyncAPIDoc)
}

func buildOpenAPI() (map[string]interface{}, error) {
	var doc map[string]interface{}
	if err := json.Unmarshal(openAPIBase, &doc); err != nil {
		return nil, err
	}
	info := doc["info"].(map[string]interface{})
	if MicroserviceName != "" {
		info["title"] = MicroserviceName
	}
	info["version"] = FrameworkVersion
	paths := doc["paths"].(map[string]interface{})

	// OpenAPI can't share operations by $ref, so copy the generic GET and PUT into each
	// of the three generic device paths.
	components := doc["components"].(map[string]interface{})
	generic := components["pathItems"].(map[string]interface{})["GenericEndpoint"].(map[string]interface{})
	for path, suffix := range map[string]string{
		"/devices/{id}/{setting}":               "",
		"/devices/{id}/{setting}/{arg1}":        "Arg1",
		"/devices/{id}/{setting}/{arg1}/{arg2}": "Arg1Arg2",
	} {
		item := paths[path].(map[string]interface{})
		for method, opName := range map[string]string{"get": "readSetting", "put": "changeSetting"} {
			op := copyMap(generic[method].(map[string]interface{}))
			op["operationId"] = opName + suffix
			item[method] = op
		}
	}

	if !EnableWebSocket {
		delete(paths, "/ws")
		delete(paths, "/asyncapi.json")
	}

	endpointSpecsMutex.Lock()
	specs := append([]EndpointSpec(nil), endpointSpecs...)
	endpointSpecsMutex.Unlock()
	sort.SliceStable(specs, func(i, j int) bool { return specs[i].Setting < specs[j].Setting })

	for _, spec := range specs {
		path := "/devices/{id}/" + spec.Setting
		params := []interface{}{ref("#/components/parameters/DeviceId")}
		for _, arg := range spec.Args {
			path += "/{" + arg + "}"
			params = append(params, map[string]interface{}{
				"name": arg, "in": "path", "required": true, "schema": map[string]interface{}{"type": "string"},
			})
		}
		valueSchema := spec.ValueSchema
		if valueSchema == nil {
			valueSchema = map[string]interface{}{}
		}
		item := map[string]interface{}{"parameters": params}
		tag := []interface{}{"Device endpoints"}
		if spec.Readable {
			item["get"] = map[string]interface{}{
				"tags":        tag,
				"summary":     "Read " + spec.Setting,
				"description": spec.Description,
				"operationId": "get_" + operationName(spec),
				"parameters":  []interface{}{ref("#/components/parameters/Wait"), ref("#/components/parameters/Prefer")},
				"responses": map[string]interface{}{
					"200": map[string]interface{}{
						"description": "The current value",
						"content": map[string]interface{}{"application/json": map[string]interface{}{
							"schema": valueResponseSchema(valueSchema),
						}},
					},
					"502": ref("#/components/responses/DeviceError"),
					"503": ref("#/components/responses/NotCachedYet"),
					"504": ref("#/components/responses/DeviceTimeout"),
				},
			}
		}
		if spec.Writable {
			item["put"] = map[string]interface{}{
				"tags":        tag,
				"summary":     "Set " + spec.Setting,
				"description": spec.Description,
				"operationId": "set_" + operationName(spec),
				"parameters":  []interface{}{ref("#/components/parameters/Wait"), ref("#/components/parameters/Prefer")},
				"requestBody": map[string]interface{}{
					"required": true,
					"content":  map[string]interface{}{"application/json": map[string]interface{}{"schema": valueSchema}},
				},
				"responses": map[string]interface{}{
					"200": map[string]interface{}{
						"description": "The device confirmed the change (only when a wait was requested)",
						"content": map[string]interface{}{"application/json": map[string]interface{}{
							"schema": valueResponseSchema(valueSchema),
						}},
					},
					"202": ref("#/components/responses/Accepted"),
					"400": ref("#/components/responses/BadRequest"),
					"502": ref("#/components/responses/DeviceError"),
					"504": ref("#/components/responses/DeviceTimeout"),
				},
			}
		}
		paths[path] = item
	}
	return doc, nil
}

func operationName(spec EndpointSpec) string {
	name := spec.Setting
	for _, a := range spec.Args {
		name += "_" + a
	}
	return strings.NewReplacer("-", "_", ".", "_").Replace(name)
}

func valueResponseSchema(valueSchema map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{
		"type":     "object",
		"required": []interface{}{"value"},
		"properties": map[string]interface{}{
			"value":   valueSchema,
			"updated": map[string]interface{}{"type": "string", "format": "date-time"},
		},
	}
}

func copyMap(m map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func ref(target string) map[string]interface{} {
	return map[string]interface{}{"$ref": target}
}
