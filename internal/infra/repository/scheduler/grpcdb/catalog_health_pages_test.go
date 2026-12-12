package grpcdb

import (
	"context"
	"testing"

	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
	"google.golang.org/grpc"
)

type healthClientStub struct {
	corepb.VmsDatabaseCoreServiceClient
	req      *corepb.ListDvrHealthPageRequest
	response *corepb.ListDvrHealthPageResponse
}

func (s *healthClientStub) ListDvrHealthPage(_ context.Context, req *corepb.ListDvrHealthPageRequest, _ ...grpc.CallOption) (*corepb.ListDvrHealthPageResponse, error) {
	s.req = req
	return s.response, nil
}
func TestHealthPageClientRejectsUnboundedOrNonAdvancingResponses(t *testing.T) {
	client := &healthClientStub{response: &corepb.ListDvrHealthPageResponse{Dvrs: []*corepb.Dvr{{Id: 1}}, HasMore: true, NextAfterId: 1}}
	repo := NewCatalogRepository(&grpcdbshared.Client{Core: client})
	page, err := repo.ListDvrHealthPage(context.Background(), requestcontext.RequestContext{}, 0, 1, 1024)
	if err != nil || len(page.Items) != 1 || client.req.PageSize != 1 {
		t.Fatalf("page=%+v req=%+v err=%v", page, client.req, err)
	}
	client.response.NextAfterId = 0
	if _, err := repo.ListDvrHealthPage(context.Background(), requestcontext.RequestContext{}, 0, 1, 1024); err == nil {
		t.Fatal("accepted nonadvancing cursor")
	}
	client.response = &corepb.ListDvrHealthPageResponse{Dvrs: []*corepb.Dvr{{Id: 1}, {Id: 2}}}
	if _, err := repo.ListDvrHealthPage(context.Background(), requestcontext.RequestContext{}, 0, 1, 1024); err == nil {
		t.Fatal("accepted too many items")
	}
	client.response = &corepb.ListDvrHealthPageResponse{Dvrs: []*corepb.Dvr{{Id: 1, Username: "secret"}}}
	if _, err := repo.ListDvrHealthPage(context.Background(), requestcontext.RequestContext{}, 0, 1, 1024); err == nil {
		t.Fatal("accepted credentials")
	}
}
