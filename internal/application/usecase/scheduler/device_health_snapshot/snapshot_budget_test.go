package device_health_snapshot

import (
	"math"
	"strings"
	"testing"

	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	snapshot "github.com/macielcr7/vms-scheduler/internal/domain/entity/system/device_health_snapshot"
	"google.golang.org/protobuf/proto"
)

func TestSnapshotByteBudgetExceedsActualNestedWireSize(t *testing.T) {
	text := strings.Repeat("é", 100)
	id := uint64(math.MaxUint64)
	channel := uint32(math.MaxUint32)
	yes := true
	no := false
	item := snapshot.Snapshot{ResourceType: "camera", ResourceID: id, Name: text, Status: "active", Source: snapshot.SourceCatalog, Manufacturer: &text, Model: &text, SerialNumber: &text, FirmwareVersion: &text, DvrID: &id, Channel: &channel, RecordingEnabled: &yes, StreamingEnabled: &no, ContinuousStreamEnabled: &yes}
	encoded := &systempb.SystemDeviceHealthSnapshotInput{ResourceType: item.ResourceType, ResourceId: item.ResourceID, Name: item.Name, Status: item.Status, Source: string(item.Source), Manufacturer: item.Manufacturer, Model: item.Model, SerialNumber: item.SerialNumber, FirmwareVersion: item.FirmwareVersion, DvrId: item.DvrID, Channel: item.Channel, RecordingEnabled: item.RecordingEnabled, StreamingEnabled: item.StreamingEnabled, ContinuousStreamEnabled: item.ContinuousStreamEnabled}
	if budget, wire := snapshotWireBudget(item), proto.Size(encoded)+11; budget < wire {
		t.Fatalf("budget=%d actual nested size<=%d", budget, wire)
	}
}
