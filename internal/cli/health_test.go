package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthCommandChecksReadyEndpointWithoutOpeningDatabase(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/readyz" || request.Method != http.MethodGet {
			t.Errorf("health request method=%s path=%s", request.Method, request.URL.Path)
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"status":"ready"}`))
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: t.TempDir(), Stdout: &stdout, Stderr: &stderr,
	})
	root.SetArgs([]string{"health", "--url", server.URL})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("execute health command: %v stderr=%s", err, stderr.String())
	}
	var result struct {
		Status string `json:"status"`
		URL    string `json:"url"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode health result: %v output=%s", err, stdout.String())
	}
	if result.Status != "ready" || result.URL != server.URL+"/readyz" {
		t.Fatalf("health result=%#v", result)
	}
}

func TestHealthCommandRejectsRedirectFailureAndOversizedBodies(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    string
	}{
		{
			name: "redirect",
			handler: func(writer http.ResponseWriter, request *http.Request) {
				http.Redirect(writer, request, "https://redirect.invalid/readyz", http.StatusTemporaryRedirect)
			},
			want: "status 307",
		},
		{
			name: "not ready",
			handler: func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(http.StatusServiceUnavailable)
				_, _ = writer.Write([]byte(`{"error":"private backend detail"}`))
			},
			want: "status 503",
		},
		{
			name: "oversized",
			handler: func(writer http.ResponseWriter, _ *http.Request) {
				_, _ = writer.Write([]byte(`{"status":"` + strings.Repeat("x", 70*1024) + `"}`))
			},
			want: "too large",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(test.handler)
			defer server.Close()
			root := NewRoot(Dependencies{DataDirectory: t.TempDir()})
			root.SetArgs([]string{"health", "--url", server.URL})
			err := root.ExecuteContext(context.Background())
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("health error=%v want %q", err, test.want)
			}
			if strings.Contains(err.Error(), "private backend detail") {
				t.Fatalf("health error leaked response body: %v", err)
			}
		})
	}
}
