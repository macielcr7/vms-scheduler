package router

import (
	"context"
	"errors"
	"testing"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
	runtimeentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/scheduler/runtime"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	grpcengine "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc"
)

type directoryStub struct {
	targets []routingservice.EngineTarget
}

func (d directoryStub) ListReady(context.Context) ([]routingservice.EngineTarget, error) {
	return append([]routingservice.EngineTarget(nil), d.targets...), nil
}

type leaseStub struct {
	lease leaseentity.Lease
}

func (l leaseStub) GetDvrLease(context.Context, requestcontext.RequestContext, uint64) (leaseentity.Lease, error) {
	return l.lease, nil
}

type poolStub struct {
	getFn     func(context.Context, string) (grpcengine.RawClient, error)
	releaseFn func(string)
}

func (p poolStub) Acquire(ctx context.Context, addr string) (grpcengine.RawClient, func(), error) {
	client, err := p.getFn(ctx, addr)
	if err != nil {
		return nil, nil, err
	}
	return client, func() {
		if p.releaseFn != nil {
			p.releaseFn(addr)
		}
	}, nil
}

type endpointStub struct {
	startRecordFn    func(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error)
	downloadReplayFn func(context.Context, requestcontext.RequestContext, schedulersvc.DownloadReplayInput) (grpcengine.DownloadReplayResult, error)
}

func (e endpointStub) StartRecordRaw(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error) {
	return e.startRecordFn(ctx, rctx, in)
}

func (e endpointStub) DownloadReplayRaw(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.DownloadReplayInput) (grpcengine.DownloadReplayResult, error) {
	return e.downloadReplayFn(ctx, rctx, in)
}

func TestRouterStartRecordRetriesOnOwnershipConflict(t *testing.T) {
	firstCalled := 0
	secondCalled := 0

	r := Router{
		Directory: directoryStub{targets: []routingservice.EngineTarget{{EngineID: "engine-a", Addr: "engine-a:50052"}}},
		Pool: poolStub{getFn: func(_ context.Context, addr string) (grpcengine.RawClient, error) {
			switch addr {
			case "engine-a:50052":
				return endpointStub{
					startRecordFn: func(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error) {
						firstCalled++
						return grpcengine.StartRecordResult{
							Accepted: false,
							Message:  "ownership_conflict",
							OwnershipConflict: &grpcengine.OwnershipConflict{
								DvrID:         10,
								OwnerEngineID: "engine-b",
								OwnerAddr:     "engine-b:50052",
							},
						}, nil
					},
				}, nil
			case "engine-b:50052":
				return endpointStub{
					startRecordFn: func(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error) {
						secondCalled++
						return grpcengine.StartRecordResult{Accepted: true, Message: "ok", RecordingID: 22}, nil
					},
				}, nil
			default:
				return nil, nil
			}
		}},
		RetryMax: 1,
	}

	accepted, message, recordingID, err := r.StartRecord(context.Background(), requestcontext.RequestContext{}, schedulersvc.StartRecordInput{
		Dvr:             runtimeentity.Dvr{ID: 10},
		CameraID:        1,
		DurationSeconds: 60,
		FilePath:        "recordings/10.dav",
		RecordingID:     22,
	})
	if err != nil {
		t.Fatalf("StartRecord() err=%v", err)
	}
	if !accepted || message != "ok" || recordingID != 22 {
		t.Fatalf("unexpected response accepted=%v message=%q recording_id=%d", accepted, message, recordingID)
	}
	if firstCalled != 1 || secondCalled != 1 {
		t.Fatalf("unexpected call counts first=%d second=%d", firstCalled, secondCalled)
	}
}

func TestRouterStartRecordUsesLeaseFallback(t *testing.T) {
	called := 0

	r := Router{
		Directory: directoryStub{targets: []routingservice.EngineTarget{{EngineID: "engine-a", Addr: "engine-a:50052"}}},
		Pool: poolStub{getFn: func(_ context.Context, addr string) (grpcengine.RawClient, error) {
			if addr != "engine-b:50052" {
				return endpointStub{
					startRecordFn: func(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error) {
						return grpcengine.StartRecordResult{
							Accepted: false,
							Message:  "ownership_conflict",
							OwnershipConflict: &grpcengine.OwnershipConflict{
								DvrID: 10,
							},
						}, nil
					},
				}, nil
			}
			return endpointStub{
				startRecordFn: func(context.Context, requestcontext.RequestContext, schedulersvc.StartRecordInput) (grpcengine.StartRecordResult, error) {
					called++
					return grpcengine.StartRecordResult{Accepted: true, Message: "ok", RecordingID: 44}, nil
				},
			}, nil
		}},
		Leases:   leaseStub{lease: leaseentity.Lease{DvrID: 10, OwnerAddr: "engine-b:50052"}},
		RetryMax: 1,
	}

	accepted, _, recordingID, err := r.StartRecord(context.Background(), requestcontext.RequestContext{}, schedulersvc.StartRecordInput{
		Dvr:             runtimeentity.Dvr{ID: 10},
		CameraID:        1,
		DurationSeconds: 60,
		FilePath:        "recordings/10.dav",
		RecordingID:     44,
	})
	if err != nil {
		t.Fatalf("StartRecord() err=%v", err)
	}
	if !accepted || recordingID != 44 {
		t.Fatalf("unexpected response accepted=%v recording_id=%d", accepted, recordingID)
	}
	if called != 1 {
		t.Fatalf("expected retry target to be called once, got %d", called)
	}
}

func TestRouterDownloadReplayRetriesOnOwnershipConflict(t *testing.T) {
	firstCalled := 0
	secondCalled := 0

	r := Router{
		Directory: directoryStub{targets: []routingservice.EngineTarget{{EngineID: "engine-a", Addr: "engine-a:50052"}}},
		Pool: poolStub{getFn: func(_ context.Context, addr string) (grpcengine.RawClient, error) {
			switch addr {
			case "engine-a:50052":
				return endpointStub{
					downloadReplayFn: func(context.Context, requestcontext.RequestContext, schedulersvc.DownloadReplayInput) (grpcengine.DownloadReplayResult, error) {
						firstCalled++
						return grpcengine.DownloadReplayResult{
							Accepted: false,
							Message:  "ownership_conflict",
							OwnershipConflict: &grpcengine.OwnershipConflict{
								DvrID:         10,
								OwnerEngineID: "engine-b",
								OwnerAddr:     "engine-b:50052",
							},
						}, nil
					},
				}, nil
			case "engine-b:50052":
				return endpointStub{
					downloadReplayFn: func(context.Context, requestcontext.RequestContext, schedulersvc.DownloadReplayInput) (grpcengine.DownloadReplayResult, error) {
						secondCalled++
						return grpcengine.DownloadReplayResult{Accepted: true, Message: "ok", ReplaySessionID: 55}, nil
					},
				}, nil
			default:
				return nil, nil
			}
		}},
		RetryMax: 1,
	}

	accepted, message, replaySessionID, err := r.DownloadReplay(context.Background(), requestcontext.RequestContext{}, schedulersvc.DownloadReplayInput{
		Dvr:             runtimeentity.Dvr{ID: 10},
		CameraID:        1,
		FilePath:        "replays/55.dav",
		ReplaySessionID: 55,
	})
	if err != nil {
		t.Fatalf("DownloadReplay() err=%v", err)
	}
	if !accepted || message != "ok" || replaySessionID != 55 {
		t.Fatalf("unexpected response accepted=%v message=%q replay_session_id=%d", accepted, message, replaySessionID)
	}
	if firstCalled != 1 || secondCalled != 1 {
		t.Fatalf("unexpected call counts first=%d second=%d", firstCalled, secondCalled)
	}
}

func TestRouterReleasesConnectionsOnRetryError(t *testing.T) {
	retryErr := errors.New("replay failed")
	var released []string
	r := Router{
		Directory: directoryStub{targets: []routingservice.EngineTarget{{EngineID: "first", Addr: "first:50052"}}},
		Pool: poolStub{
			getFn: func(_ context.Context, addr string) (grpcengine.RawClient, error) {
				return endpointStub{downloadReplayFn: func(context.Context, requestcontext.RequestContext, schedulersvc.DownloadReplayInput) (grpcengine.DownloadReplayResult, error) {
					if addr == "first:50052" {
						return grpcengine.DownloadReplayResult{OwnershipConflict: &grpcengine.OwnershipConflict{OwnerAddr: "retry:50052"}}, nil
					}
					return grpcengine.DownloadReplayResult{}, retryErr
				}}, nil
			},
			releaseFn: func(addr string) { released = append(released, addr) },
		},
		RetryMax: 1,
	}
	_, _, _, err := r.DownloadReplay(t.Context(), requestcontext.RequestContext{}, schedulersvc.DownloadReplayInput{Dvr: runtimeentity.Dvr{ID: 1}})
	if !errors.Is(err, retryErr) {
		t.Fatalf("DownloadReplay error = %v", err)
	}
	if len(released) != 2 || released[0] != "first:50052" || released[1] != "retry:50052" {
		t.Fatalf("released %v, wanted primary then retry", released)
	}
}
