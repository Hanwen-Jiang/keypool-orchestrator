package proxy

import "github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"

func secretsParseReference(value string) (secrets.Reference, error) {
	reference, err := secrets.ParseReference(value)
	if err != nil {
		return secrets.Reference{}, ErrInvalidConfiguration
	}
	return reference, nil
}
