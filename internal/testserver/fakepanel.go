package testserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
)

type PanelGroup struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Platform string `json:"platform,omitempty"`
}

type FakePanelOptions struct {
	AdminKey                string
	Groups                  []PanelGroup
	Accounts                []map[string]any
	IgnoreIdempotencyFilter bool
}

type FakePanel struct {
	server       *httptest.Server
	adminKey     string
	groups       []PanelGroup
	mutex        sync.Mutex
	accounts     []map[string]any
	ignoreFilter bool
	lookupCalls  int
	createCalls  int
}

func NewFakePanel(options FakePanelOptions) *FakePanel {
	panel := &FakePanel{
		adminKey:     options.AdminKey,
		groups:       append([]PanelGroup(nil), options.Groups...),
		accounts:     cloneDocuments(options.Accounts),
		ignoreFilter: options.IgnoreIdempotencyFilter,
	}
	panel.server = httptest.NewServer(http.HandlerFunc(panel.serveHTTP))
	return panel
}

func (panel *FakePanel) URL() string {
	return panel.server.URL
}

func (panel *FakePanel) Close() {
	panel.server.Close()
}

func (panel *FakePanel) LookupCalls() int {
	panel.mutex.Lock()
	defer panel.mutex.Unlock()
	return panel.lookupCalls
}

func (panel *FakePanel) CreateCalls() int {
	panel.mutex.Lock()
	defer panel.mutex.Unlock()
	return panel.createCalls
}

func (panel *FakePanel) Accounts() []map[string]any {
	panel.mutex.Lock()
	defer panel.mutex.Unlock()
	encoded, _ := json.Marshal(panel.accounts)
	var cloned []map[string]any
	_ = json.Unmarshal(encoded, &cloned)
	return cloned
}

func (panel *FakePanel) serveHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("content-type", "application/json")
	if request.Header.Get("x-api-key") != panel.adminKey {
		writer.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(writer).Encode(map[string]any{"code": 401, "message": "unauthorized"})
		return
	}
	switch request.URL.Path {
	case "/api/v1/admin/health":
		if request.Method != http.MethodGet {
			panel.methodNotAllowed(writer)
			return
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"code": 0, "data": map[string]any{"status": "ok"}})
	case "/api/v1/admin/groups":
		if request.Method != http.MethodGet {
			panel.methodNotAllowed(writer)
			return
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"code": 0,
			"data": map[string]any{"items": panel.groups, "total": len(panel.groups)},
		})
	case "/api/v1/admin/accounts":
		panel.handleAccounts(writer, request)
	default:
		writer.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(writer).Encode(map[string]any{"code": 404, "message": "not found"})
	}
}

func (panel *FakePanel) handleAccounts(writer http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodGet:
		panel.mutex.Lock()
		defer panel.mutex.Unlock()
		panel.lookupCalls++
		key := request.URL.Query().Get("idempotency_key")
		items := make([]map[string]any, 0, 1)
		for _, account := range panel.accounts {
			extra, _ := account["extra"].(map[string]any)
			if panel.ignoreFilter || (extra != nil && extra["keypool_idempotency_key"] == key) {
				items = append(items, account)
			}
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"code": 0,
			"data": map[string]any{"items": items, "total": len(items)},
		})
	case http.MethodPost:
		var account map[string]any
		decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1<<20))
		if err := decoder.Decode(&account); err != nil {
			writer.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(writer).Encode(map[string]any{"code": 400, "message": "invalid JSON"})
			return
		}
		panel.mutex.Lock()
		panel.createCalls++
		account["id"] = float64(len(panel.accounts) + 1)
		panel.accounts = append(panel.accounts, account)
		panel.mutex.Unlock()
		_ = json.NewEncoder(writer).Encode(map[string]any{"code": 0, "data": account})
	default:
		panel.methodNotAllowed(writer)
	}
}

func cloneDocuments(values []map[string]any) []map[string]any {
	encoded, _ := json.Marshal(values)
	var cloned []map[string]any
	_ = json.Unmarshal(encoded, &cloned)
	return cloned
}

func (panel *FakePanel) methodNotAllowed(writer http.ResponseWriter) {
	writer.WriteHeader(http.StatusMethodNotAllowed)
	_ = json.NewEncoder(writer).Encode(map[string]any{"code": 405, "message": "method not allowed"})
}
