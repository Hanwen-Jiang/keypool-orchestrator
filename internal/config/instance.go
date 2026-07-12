package config

import (
	"crypto/sha256"
	"encoding/hex"
)

func ProfileInstanceKey(id string) string {
	if questionSegmentPattern.MatchString(id) {
		return id
	}
	digest := sha256.Sum256([]byte("keypool.profile-instance/v1\x00" + id))
	return "id-" + hex.EncodeToString(digest[:])[:12]
}
