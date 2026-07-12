package sinks

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLocalSinkStoresOwnerOnlyRecordAndExportsRedactedProjection(t *testing.T) {
	outbox, _, _ := openOutboxTest(t)
	directory := filepath.Join(t.TempDir(), "local-credentials")
	sink, err := NewLocalSink(LocalOptions{Directory: directory})
	if err != nil {
		t.Fatalf("create local sink: %v", err)
	}
	if err := sink.Health(context.Background()); err != nil {
		t.Fatalf("local sink health: %v", err)
	}
	credential := fixtureCredential()
	inputs := fixtureDeliveries()
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, inputs)
	if err != nil {
		t.Fatalf("enqueue local delivery: %v", err)
	}
	delivered, err := outbox.Deliver(context.Background(), deliveries[0].ID, sink)
	if err != nil {
		t.Fatalf("deliver local credential: %v", err)
	}
	if delivered.State != DeliveryStateDelivered {
		t.Fatalf("local delivery state=%s", delivered.State)
	}
	second, err := outbox.Deliver(context.Background(), deliveries[1].ID, sink)
	if err != nil || second.State != DeliveryStateDelivered {
		t.Fatalf("deliver second local route=%#v error=%v", second, err)
	}
	for index := range inputs {
		exists, err := sink.LookupDelivery(context.Background(), Delivery{
			IdempotencyKey: inputs[index].IdempotencyKey,
		})
		if err != nil || !exists {
			t.Fatalf("local idempotency lookup exists=%v error=%v", exists, err)
		}
	}

	directoryInfo, err := os.Stat(directory)
	if err != nil {
		t.Fatalf("stat local sink directory: %v", err)
	}
	if directoryInfo.Mode().Perm() != 0o700 {
		t.Fatalf("local sink directory mode=%#o", directoryInfo.Mode().Perm())
	}
	recordPath := filepath.Join(directory, "records", credential.ID+".json")
	recordInfo, err := os.Stat(recordPath)
	if err != nil {
		t.Fatalf("stat local credential record: %v", err)
	}
	if recordInfo.Mode().Perm() != 0o600 {
		t.Fatalf("local credential record mode=%#o", recordInfo.Mode().Perm())
	}
	record, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatalf("read local credential record: %v", err)
	}
	if !bytes.Contains(record, []byte(credential.SecretRef)) || bytes.Contains(record, []byte("FIXTURE_NORMALIZATION_KEY")) {
		t.Fatalf("unexpected local credential record: %s", record)
	}

	var exported bytes.Buffer
	if err := sink.ExportRedacted(context.Background(), &exported); err != nil {
		t.Fatalf("export redacted local records: %v", err)
	}
	if strings.Contains(exported.String(), credential.SecretRef) ||
		strings.Contains(exported.String(), "EXAMPLE_UPSTREAM_KEY") ||
		!strings.Contains(exported.String(), credential.ID) {
		t.Fatalf("unexpected redacted export: %s", exported.String())
	}

	repeated, err := outbox.Deliver(context.Background(), deliveries[0].ID, sink)
	if err != nil || repeated.State != DeliveryStateDelivered {
		t.Fatalf("repeat local delivery=%#v error=%v", repeated, err)
	}
}
