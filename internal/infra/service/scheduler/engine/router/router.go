package router

import (
	"context"
	"log/slog"
	"strings"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	requestcontext "github.com/macielcr7/vms-scheduler/internal/domain/entity/common/request_context"
	leaseentity "github.com/macielcr7/vms-scheduler/internal/domain/entity/lease/dvr_engine_lease"
	leaserepo "github.com/macielcr7/vms-scheduler/internal/domain/repository/lease/dvr_engine_lease"
	schedulersvc "github.com/macielcr7/vms-scheduler/internal/domain/service/scheduler"
	grpcengine "github.com/macielcr7/vms-scheduler/internal/infra/service/scheduler/engine/grpc"
)

type clientPool interface {
	Get(ctx context.Context, addr string) (grpcengine.RawClient, error)
}

type leaseLookup interface {
	GetDvrLease(ctx context.Context, rctx requestcontext.RequestContext, dvrID uint64) (leaseentity.Lease, error)
}

type Router struct {
	Directory routingservice.EngineDirectory
	Picker    routingservice.EnginePicker
	Pool      clientPool
	Leases    leaseLookup
	RetryMax  int
}

type EnginePort = schedulersvc.Engine

func New(directory routingservice.EngineDirectory, pool clientPool, leases leaserepo.Repository, retryMax int) *Router {
	return &Router{
		Directory: directory,
		Picker:    routingservice.EnginePicker{},
		Pool:      pool,
		Leases:    leases,
		RetryMax:  retryMax,
	}
}

func (r *Router) StartRecord(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.StartRecordInput) (bool, string, uint64, error) {
	target, err := r.pickTarget(ctx, in.Dvr.ID)
	if err != nil {
		return false, "", 0, err
	}
	r.logRouteSelected(rctx, in.Dvr.ID, target)

	client, err := r.client(ctx, target.Addr)
	if err != nil {
		return false, "", 0, err
	}
	resp, err := client.StartRecordRaw(ctx, rctx, in)
	if err != nil {
		return false, "", 0, err
	}

	if retryAddr := r.retryAddr(ctx, rctx, target.Addr, in.Dvr.ID, resp.OwnershipConflict); retryAddr != "" {
		r.logRouteRetry(rctx, in.Dvr.ID, target.Addr, retryAddr, resp.OwnershipConflict)
		retryClient, retryClientErr := r.client(ctx, retryAddr)
		if retryClientErr != nil {
			return false, "", 0, retryClientErr
		}
		retryResp, retryErr := retryClient.StartRecordRaw(ctx, rctx, in)
		if retryErr != nil {
			return false, "", 0, retryErr
		}
		resp = retryResp
	}

	return resp.Accepted, resp.Message, resp.RecordingID, nil
}

func (r *Router) DownloadReplay(ctx context.Context, rctx requestcontext.RequestContext, in schedulersvc.DownloadReplayInput) (bool, string, uint64, error) {
	target, err := r.pickTarget(ctx, in.Dvr.ID)
	if err != nil {
		return false, "", 0, err
	}
	r.logRouteSelected(rctx, in.Dvr.ID, target)

	client, err := r.client(ctx, target.Addr)
	if err != nil {
		return false, "", 0, err
	}
	resp, err := client.DownloadReplayRaw(ctx, rctx, in)
	if err != nil {
		return false, "", 0, err
	}

	if retryAddr := r.retryAddr(ctx, rctx, target.Addr, in.Dvr.ID, resp.OwnershipConflict); retryAddr != "" {
		r.logRouteRetry(rctx, in.Dvr.ID, target.Addr, retryAddr, resp.OwnershipConflict)
		retryClient, retryClientErr := r.client(ctx, retryAddr)
		if retryClientErr != nil {
			return false, "", 0, retryClientErr
		}
		retryResp, retryErr := retryClient.DownloadReplayRaw(ctx, rctx, in)
		if retryErr != nil {
			return false, "", 0, retryErr
		}
		resp = retryResp
	}

	return resp.Accepted, resp.Message, resp.ReplaySessionID, nil
}

func (r *Router) pickTarget(ctx context.Context, dvrID uint64) (routingservice.EngineTarget, error) {
	targets, err := r.Directory.ListReady(ctx)
	if err != nil {
		return routingservice.EngineTarget{}, err
	}
	return r.Picker.Pick(dvrID, targets)
}

func (r *Router) retryAddr(ctx context.Context, rctx requestcontext.RequestContext, currentAddr string, dvrID uint64, conflict *grpcengine.OwnershipConflict) string {
	if r.RetryMax <= 0 || conflict == nil {
		return ""
	}
	if addr := strings.TrimSpace(conflict.OwnerAddr); addr != "" && addr != currentAddr {
		return addr
	}
	if r.Leases == nil {
		return ""
	}
	lease, err := r.Leases.GetDvrLease(ctx, rctx, dvrID)
	if err != nil || lease.Expired {
		return ""
	}
	addr := strings.TrimSpace(lease.OwnerAddr)
	if addr == "" || addr == currentAddr {
		return ""
	}
	return addr
}

func (r *Router) client(ctx context.Context, addr string) (grpcengine.RawClient, error) {
	return r.Pool.Get(ctx, addr)
}

func (r *Router) logRouteSelected(rctx requestcontext.RequestContext, dvrID uint64, target routingservice.EngineTarget) {
	normalized := rctx.Normalize()
	slog.Info(
		"scheduled recording routed to engine candidate",
		"event", "SCHEDULER_ENGINE_ROUTE_SELECTED",
		"correlation_id", normalized.CorrelationID,
		"dvr_id", dvrID,
		"route_candidate", target.Addr,
		"engine_id", target.EngineID,
	)
}

func (r *Router) logRouteRetry(rctx requestcontext.RequestContext, dvrID uint64, fromAddr, retryAddr string, conflict *grpcengine.OwnershipConflict) {
	normalized := rctx.Normalize()
	ownerEngineID := ""
	fencingToken := uint64(0)
	if conflict != nil {
		ownerEngineID = conflict.OwnerEngineID
		fencingToken = conflict.FencingToken
	}

	slog.Warn(
		"retrying scheduled recording after ownership conflict",
		"event", "SCHEDULER_ENGINE_ROUTE_RETRY",
		"correlation_id", normalized.CorrelationID,
		"dvr_id", dvrID,
		"route_candidate", fromAddr,
		"route_retry", retryAddr,
		"owner_engine_id", ownerEngineID,
		"lease_status", "ownership_conflict",
		"fencing_token", fencingToken,
	)
}

var _ schedulersvc.Engine = (*Router)(nil)
