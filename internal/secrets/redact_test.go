package secrets

import (
	"strings"
	"testing"
)

func TestRedactorRedactsDynamicSecretsLongestFirst(t *testing.T) {
	redactor := NewRedactor()
	redactor.AddSecret([]byte("fixture-token-long"))
	redactor.AddSecret([]byte("token-long"))
	redactor.AddSecret(nil)

	input := "request fixture-token-long failed after token-long"
	got := redactor.RedactString(input)
	if strings.Contains(got, "fixture-token-long") || strings.Contains(got, "token-long") {
		t.Fatalf("secret remained after redaction: %q", got)
	}
	if strings.Count(got, RedactedMarker) != 2 {
		t.Fatalf("redacted output=%q", got)
	}

	redactor.AddSecret([]byte("added-later"))
	if got := redactor.RedactString("value=added-later"); got != "value="+RedactedMarker {
		t.Fatalf("dynamically added secret was not redacted: %q", got)
	}
}

func TestRedactorCopiesCallerBuffer(t *testing.T) {
	secret := []byte("copy-me-secret")
	redactor := NewRedactor()
	redactor.AddSecret(secret)
	Wipe(secret)

	if got := redactor.RedactString("copy-me-secret"); got != RedactedMarker {
		t.Fatalf("redactor retained caller buffer instead of its value: %q", got)
	}
}
