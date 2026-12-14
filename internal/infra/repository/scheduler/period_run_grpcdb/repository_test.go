package period_run_grpcdb

import (
	"context"
	"testing"

	periodrunpb "github.com/macielcr7/vms-proto-go/gen/database/period_run"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	"google.golang.org/grpc"
)

type claimClient struct {
	periodrunpb.VmsDatabasePeriodRunServiceClient
	response *periodrunpb.ClaimPeriodRunResponse
}

func (c *claimClient) ClaimPeriodRun(context.Context, *periodrunpb.ClaimPeriodRunRequest, ...grpc.CallOption) (*periodrunpb.ClaimPeriodRunResponse, error) {
	return c.response, nil
}

func TestClaimPeriodRunPreservesOptionalAutoRecoveryChannel(t *testing.T) {
	zero := uint32(0)
	for _, tc := range []struct {
		name    string
		channel *uint32
	}{
		{name: "absent"},
		{name: "channel zero", channel: &zero},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := &periodrunpb.ClaimPeriodRunResponse{AutoRecoveryChannel: tc.channel}
			repository := New(&claimClient{response: response})
			item, err := repository.ClaimPeriodRun(t.Context(), requestcontext.RequestContext{}, 11, "owner", 30)
			if err != nil {
				t.Fatal(err)
			}
			if tc.channel == nil {
				if item.AutoRecoveryChannel != nil {
					t.Fatalf("channel presence was added: %v", *item.AutoRecoveryChannel)
				}
				return
			}
			if item.AutoRecoveryChannel == nil || *item.AutoRecoveryChannel != 0 || item.AutoRecoveryChannel == response.AutoRecoveryChannel {
				t.Fatalf("optional channel was not copied: item=%v response=%v", item.AutoRecoveryChannel, response.AutoRecoveryChannel)
			}
		})
	}
}
