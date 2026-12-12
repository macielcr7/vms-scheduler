package grpcdb

import (
	"context"
	corepb "github.com/macielcr7/vms-proto-go/gen/database/core"
	"google.golang.org/grpc"
)

func (f *fakeCoreClient) ListDvrHealthPage(context.Context, *corepb.ListDvrHealthPageRequest, ...grpc.CallOption) (*corepb.ListDvrHealthPageResponse, error) {
	panic("unexpected call")
}
func (f *fakeCoreClient) ListCameraHealthPage(context.Context, *corepb.ListCameraHealthPageRequest, ...grpc.CallOption) (*corepb.ListCameraHealthPageResponse, error) {
	panic("unexpected call")
}
