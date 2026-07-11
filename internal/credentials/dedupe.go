package credentials

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

func credentialDedupeKey(
	siteID string,
	apiBaseURL string,
	platform string,
	groupID string,
	secretSHA256 string,
) (string, error) {
	envelope := struct {
		Version      string `json:"version"`
		SiteID       string `json:"siteId"`
		APIBaseURL   string `json:"apiBaseUrl"`
		Platform     string `json:"platform"`
		GroupID      string `json:"groupId"`
		SecretSHA256 string `json:"secretSha256"`
	}{
		Version:      "keypool.credential-dedupe/v1",
		SiteID:       siteID,
		APIBaseURL:   apiBaseURL,
		Platform:     platform,
		GroupID:      groupID,
		SecretSHA256: secretSHA256,
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return "", fmt.Errorf("encode credential dedupe identity: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func sha256Hex(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}
