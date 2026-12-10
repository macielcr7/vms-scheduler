package grpcdb

import "testing"

func TestClientZeroValue_HasNilSubclients(t *testing.T) {
	client := Client{}

	if client.Core != nil || client.Idempotency != nil || client.Lease != nil || client.Media != nil || client.System != nil {
		t.Fatalf("client = %#v", client)
	}
}
