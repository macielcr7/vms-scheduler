package routing

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestEnginePicker_PickIsStable(t *testing.T) {
	picker := EnginePicker{}
	targets := []EngineTarget{
		{EngineID: "vms-engine-0", Addr: "vms-engine-0:50052"},
		{EngineID: "vms-engine-1", Addr: "vms-engine-1:50052"},
		{EngineID: "vms-engine-2", Addr: "vms-engine-2:50052"},
	}

	first, err := picker.Pick(42, targets)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	second, err := picker.Pick(42, targets)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if first.EngineID != second.EngineID {
		t.Fatalf("pick unstable: first=%q second=%q", first.EngineID, second.EngineID)
	}
}

func TestEnginePicker_PickWithSubsetStillReturnsExistingTarget(t *testing.T) {
	picker := EnginePicker{}
	full := []EngineTarget{
		{EngineID: "vms-engine-0", Addr: "vms-engine-0:50052"},
		{EngineID: "vms-engine-1", Addr: "vms-engine-1:50052"},
		{EngineID: "vms-engine-2", Addr: "vms-engine-2:50052"},
	}
	subset := []EngineTarget{
		{EngineID: "vms-engine-0", Addr: "vms-engine-0:50052"},
		{EngineID: "vms-engine-2", Addr: "vms-engine-2:50052"},
	}

	target, err := picker.Pick(42, full)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	target2, err := picker.Pick(42, subset)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	if target2.EngineID != "vms-engine-0" && target2.EngineID != "vms-engine-2" {
		t.Fatalf("unexpected target from subset: %q", target2.EngineID)
	}
	if target.EngineID != target2.EngineID && target.EngineID != "vms-engine-1" {
		t.Fatalf("unexpected remap from %q to %q", target.EngineID, target2.EngineID)
	}
}

func TestEnginePicker_VersionContract(t *testing.T) {
	targets := ordinalTargets(10)
	slices.Reverse(targets)
	cases := []struct {
		version string
		owners  []int
	}{
		{version: "", owners: []int{3, 8, 8, 9, 9}},
		{version: HashFNV1aV1, owners: []int{3, 8, 8, 9, 9}},
		{version: HashSHA256V2, owners: []int{0, 6, 4, 0, 5}},
	}
	for _, tc := range cases {
		picker, err := NewEnginePicker(tc.version)
		if err != nil {
			t.Fatal(err)
		}
		for i, dvrID := range []uint64{1, 2, 42, 999, math.MaxUint64} {
			got, err := picker.Pick(dvrID, targets)
			want := fmt.Sprintf("vms-engine-%d", tc.owners[i])
			if err != nil || got.EngineID != want {
				t.Fatalf("version %q DVR %d picked %q, want %q, err=%v", tc.version, dvrID, got.EngineID, want, err)
			}
		}
	}
	if _, err := NewEnginePicker("unknown"); err == nil {
		t.Fatal("an unknown version must be rejected at configuration")
	}
	if !winsRendezvous("vms-engine-1", 42, "vms-engine-2", 42) ||
		winsRendezvous("vms-engine-2", 42, "vms-engine-1", 42) {
		t.Fatal("equal scores must prefer the lexicographically first engine")
	}
}

func TestEnginePicker_OrdinalDistributionAndRemapping(t *testing.T) {
	targets := ordinalTargets(11)
	full := targets[:10]
	withoutTwo := append(slices.Clone(full[:2]), full[3:]...)
	const dvrCount = 10000
	for _, version := range []string{HashFNV1aV1, HashSHA256V2} {
		t.Run(version, func(t *testing.T) {
			picker, err := NewEnginePicker(version)
			if err != nil {
				t.Fatal(err)
			}
			byThree := make([]int, 3)
			byTen := make([]int, 10)
			var addedMoves, removedMoves int
			for dvrID := uint64(1); dvrID <= dvrCount; dvrID++ {
				three, _ := picker.Pick(dvrID, targets[:3])
				current, _ := picker.Pick(dvrID, full)
				withAdded, _ := picker.Pick(dvrID, targets)
				withRemoved, _ := picker.Pick(dvrID, withoutTwo)
				byThree[slices.Index(full, three)]++
				byTen[slices.Index(full, current)]++
				if current != withAdded {
					addedMoves++
					if withAdded != targets[10] {
						t.Fatalf("DVR %d moved between existing engines when adding ordinal 10", dvrID)
					}
				}
				if current != withRemoved {
					removedMoves++
					if current != targets[2] {
						t.Fatalf("DVR %d moved from a surviving engine when removing ordinal 2", dvrID)
					}
				}
			}
			t.Logf("3 pods %v, 10 pods %v, moved on add/remove %d/%d", byThree, byTen, addedMoves, removedMoves)
			if version == HashSHA256V2 {
				for _, count := range byTen {
					if count < 920 || count > 1080 {
						t.Fatalf("10-pod picks are skewed: %v", byTen)
					}
				}
				for _, count := range byThree {
					if count < 3200 || count > 3470 {
						t.Fatalf("3-pod picks are skewed: %v", byThree)
					}
				}
			}
		})
	}
}

func ordinalTargets(count int) []EngineTarget {
	targets := make([]EngineTarget, count)
	for i := range targets {
		id := fmt.Sprintf("vms-engine-%d", i)
		targets[i] = EngineTarget{EngineID: id, Addr: id + ":50052"}
	}
	return targets
}
