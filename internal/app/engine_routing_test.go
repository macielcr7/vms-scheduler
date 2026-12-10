package app

import (
	"context"
	"testing"
	"time"

	"github.com/macielcr7/vms-scheduler/internal/config"
	grpcdbshared "github.com/macielcr7/vms-scheduler/internal/infra/repository/shared/grpcdb"
)

func TestBuildEnginePort_SingleModeReturnsStaticDirectory(t *testing.T) {
	enginePort, directory, closeFn, err := buildEnginePort(context.Background(), config.Config{
		EngineRoutingMode:     "single",
		EngineGRPCAddr:        "engine-single:50052",
		EngineGRPCDialTimeout: time.Second,
		EngineRoutingRetryMax: 1,
	}, &grpcdbshared.Client{})
	if err != nil {
		t.Fatalf("buildEnginePort error: %v", err)
	}
	defer func() { _ = closeFn() }()
	if enginePort == nil {
		t.Fatalf("expected enginePort")
	}

	targets, err := directory.ListReady(context.Background())
	if err != nil {
		t.Fatalf("ListReady error: %v", err)
	}
	if len(targets) != 1 || targets[0].Addr != "engine-single:50052" {
		t.Fatalf("targets=%+v", targets)
	}
}

func TestBuildEnginePort_UnknownModeFails(t *testing.T) {
	_, _, _, err := buildEnginePort(context.Background(), config.Config{
		EngineRoutingMode:     "wat",
		EngineGRPCDialTimeout: time.Second,
	}, &grpcdbshared.Client{})
	if err == nil {
		t.Fatalf("expected error")
	}
}
