package testserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
)

const SinkHTTPVersion = "keypool.sink-http/v1"

type RemoteOption struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type FakeCustomSinkOptions struct {
	AuthToken string
	Options   []RemoteOption
}

type FakeCustomSink struct {
	server    *httptest.Server
	authToken string
	options   []RemoteOption
	mutex     sync.Mutex
	counts    map[string]int
	upserts   []map[string]any
}

func NewFakeCustomSink(options FakeCustomSinkOptions) *FakeCustomSink {
	sink := &FakeCustomSink{
		authToken: options.AuthToken,
		options:   append([]RemoteOption(nil), options.Options...),
		counts:    map[string]int{},
	}
	sink.server = httptest.NewServer(http.HandlerFunc(sink.serveHTTP))
	return sink
}

func (sink *FakeCustomSink) URL() string {
	return sink.server.URL
}

func (sink *FakeCustomSink) Close() {
	sink.server.Close()
}

func (sink *FakeCustomSink) OperationCalls(operation string) int {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.counts[operation]
}

func (sink *FakeCustomSink) OperationCounts() map[string]int {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	result := make(map[string]int, len(sink.counts))
	for operation, count := range sink.counts {
		result[operation] = count
	}
	return result
}

func (sink *FakeCustomSink) Upserts() []map[string]any {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	encoded, _ := json.Marshal(sink.upserts)
	var cloned []map[string]any
	_ = json.Unmarshal(encoded, &cloned)
	return cloned
}

func (sink *FakeCustomSink) serveHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("content-type", "application/json")
	if request.Method != http.MethodPost {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		sink.writeResponse(writer, false, nil)
		return
	}
	if sink.authToken != "" && request.Header.Get("authorization") != "Bearer "+sink.authToken {
		writer.WriteHeader(http.StatusUnauthorized)
		sink.writeResponse(writer, false, nil)
		return
	}
	var envelope struct {
		SchemaVersion string         `json:"schemaVersion"`
		Operation     string         `json:"operation"`
		Params        map[string]any `json:"params"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1<<20))
	if err := decoder.Decode(&envelope); err != nil || envelope.SchemaVersion != SinkHTTPVersion {
		writer.WriteHeader(http.StatusBadRequest)
		sink.writeResponse(writer, false, nil)
		return
	}
	sink.mutex.Lock()
	sink.counts[envelope.Operation]++
	var result map[string]any
	switch envelope.Operation {
	case "health":
		result = map[string]any{"status": "healthy"}
	case "discover_options":
		result = map[string]any{"options": sink.options}
	case "lookup":
		key, _ := envelope.Params["idempotencyKey"].(string)
		exists := false
		for _, upsert := range sink.upserts {
			if upsert["idempotencyKey"] == key {
				exists = true
				break
			}
		}
		result = map[string]any{"exists": exists}
	case "upsert":
		sink.upserts = append(sink.upserts, envelope.Params)
		result = map[string]any{"accepted": true}
	default:
		sink.mutex.Unlock()
		writer.WriteHeader(http.StatusBadRequest)
		sink.writeResponse(writer, false, nil)
		return
	}
	sink.mutex.Unlock()
	sink.writeResponse(writer, true, result)
}

func (sink *FakeCustomSink) writeResponse(writer http.ResponseWriter, ok bool, result map[string]any) {
	_ = json.NewEncoder(writer).Encode(map[string]any{
		"schemaVersion": SinkHTTPVersion,
		"ok":            ok,
		"result":        result,
	})
}
