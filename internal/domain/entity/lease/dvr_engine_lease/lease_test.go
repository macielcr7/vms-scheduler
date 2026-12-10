package dvr_engine_lease

import "testing"

func TestLeaseFields(t *testing.T) {
	t.Parallel()

	lease := Lease{
		DvrID:               7,
		OwnerEngineID:       "engine-0",
		OwnerAddr:           "engine-0:50052",
		FencingToken:        11,
		RemainingTTLSeconds: 45,
		Expired:             false,
	}

	if lease.DvrID != 7 || lease.OwnerEngineID != "engine-0" || lease.OwnerAddr != "engine-0:50052" {
		t.Fatalf("lease=%+v", lease)
	}
	if lease.FencingToken != 11 || lease.RemainingTTLSeconds != 45 || lease.Expired {
		t.Fatalf("lease=%+v", lease)
	}
}

func TestOwnerCountFields(t *testing.T) {
	t.Parallel()

	count := OwnerCount{
		OwnerEngineID:  "engine-1",
		OwnerAddr:      "engine-1:50052",
		ActiveDvrCount: 9,
	}

	if count.OwnerEngineID != "engine-1" || count.OwnerAddr != "engine-1:50052" || count.ActiveDvrCount != 9 {
		t.Fatalf("count=%+v", count)
	}
}
