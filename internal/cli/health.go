package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

const maxHealthResponseBytes = 64 * 1024

type healthResult struct {
	Status string `json:"status"`
	URL    string `json:"url"`
}

func (app *application) newHealthCommand() *cobra.Command {
	defaultURL := os.Getenv("KEYPOOL_API_URL")
	if defaultURL == "" {
		defaultURL = "http://127.0.0.1:8080"
	}
	var baseURL string
	var timeout time.Duration
	command := &cobra.Command{
		Use:   "health",
		Short: "Check controller API readiness",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if timeout <= 0 || timeout > 30*time.Second {
				return fmt.Errorf("--timeout must be between 1ns and 30s")
			}
			parsed, err := url.Parse(baseURL)
			if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
				parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" ||
				(parsed.Path != "" && parsed.Path != "/") {
				return fmt.Errorf("--url must be an absolute HTTP origin")
			}
			endpoint := strings.TrimRight(baseURL, "/") + "/readyz"
			request, err := http.NewRequestWithContext(command.Context(), http.MethodGet, endpoint, nil)
			if err != nil {
				return fmt.Errorf("create readiness request: %w", err)
			}
			client := &http.Client{
				Timeout: timeout,
				CheckRedirect: func(*http.Request, []*http.Request) error {
					return http.ErrUseLastResponse
				},
			}
			response, err := client.Do(request)
			if err != nil {
				return fmt.Errorf("controller readiness request failed")
			}
			defer response.Body.Close()
			body, err := io.ReadAll(io.LimitReader(response.Body, maxHealthResponseBytes+1))
			if err != nil {
				return fmt.Errorf("read controller readiness response")
			}
			if len(body) > maxHealthResponseBytes {
				return fmt.Errorf("controller readiness response is too large")
			}
			if response.StatusCode != http.StatusOK {
				return fmt.Errorf("controller readiness returned status %d", response.StatusCode)
			}
			var document struct {
				Status string `json:"status"`
			}
			decoder := json.NewDecoder(bytes.NewReader(body))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&document); err != nil || document.Status != "ready" {
				return fmt.Errorf("controller readiness response is invalid")
			}
			var trailing any
			if err := decoder.Decode(&trailing); err != io.EOF {
				return fmt.Errorf("controller readiness response is invalid")
			}
			return app.writeResult(healthResult{Status: document.Status, URL: endpoint})
		},
	}
	command.Flags().StringVar(&baseURL, "url", defaultURL, "controller API origin")
	command.Flags().DurationVar(&timeout, "timeout", 3*time.Second, "readiness request timeout")
	return command
}
