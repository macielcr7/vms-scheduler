// The Engine in this package is used only by the disposable integration smoke.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	enginepb "github.com/macielcr7/vms-proto-go/gen/engine"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const recordPath = "/data/media/smoke/engine-request"

type engine struct {
	enginepb.UnimplementedVmsEngineServiceServer
}

func (engine) StartRecord(_ context.Context, request *enginepb.StartRecordRequest) (*enginepb.StartRecordResponse, error) {
	if request.GetDvr() == nil || request.GetDvr().GetDvrId() == 0 || request.GetCameraId() == 0 ||
		request.GetRecordingId() == 0 || request.GetDurationSeconds() == 0 || request.GetFilePath() == "" {
		return nil, status.Error(codes.InvalidArgument, "missing recording input")
	}
	// Save only the fields asserted by the smoke. Never write the DVR credentials.
	record := fmt.Sprintf("%d|%d|%d|%d|%d|%s\n", request.GetRecordingId(), request.GetDvr().GetDvrId(),
		request.GetCameraId(), request.GetChannel(), request.GetDurationSeconds(), request.GetFilePath())
	if err := os.WriteFile(recordPath, []byte(record), 0o600); err != nil {
		return nil, status.Errorf(codes.Internal, "save smoke request: %v", err)
	}
	return &enginepb.StartRecordResponse{Accepted: true, RecordingId: request.GetRecordingId()}, nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "wait-ready":
			return waitReady()
		case "check-conversion":
			if len(args) != 4 {
				return errors.New("check-conversion requires media ID, source and target")
			}
			id, err := strconv.ParseUint(args[1], 10, 64)
			if err != nil {
				return err
			}
			return checkConversion(id, args[2], args[3])
		default:
			return errors.New("unknown smoke command")
		}
	}
	listener, err := net.Listen("tcp", ":50052")
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	enginepb.RegisterVmsEngineServiceServer(server, engine{})
	log.Print("smoke Engine listening on :50052")
	return server.Serve(listener)
}

func waitReady() error {
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://scheduler:8091/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(time.Second)
	}
	return errors.New("timed out waiting for scheduler readiness")
}

func checkConversion(id uint64, source, target string) error {
	conn, err := amqp.Dial(os.Getenv("RABBITMQ_URL"))
	if err != nil {
		return fmt.Errorf("connect to broker: %w", err)
	}
	defer conn.Close()
	channel, err := conn.Channel()
	if err != nil {
		return err
	}
	defer channel.Close()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		delivery, ok, err := channel.Get("vms.convert", false)
		if err != nil {
			return fmt.Errorf("read conversion queue: %w", err)
		}
		if !ok {
			time.Sleep(time.Second)
			continue
		}
		var payload struct {
			JobID          string `json:"job_id"`
			MediaType      string `json:"media_type"`
			MediaID        uint64 `json:"media_id"`
			SourceFilePath string `json:"source_file_path"`
			TargetFilePath string `json:"target_file_path"`
		}
		if err := json.Unmarshal(delivery.Body, &payload); err != nil {
			return fmt.Errorf("decode conversion message: %w", err)
		}
		if delivery.RoutingKey != "convert.recording" || delivery.ContentType != "application/json" ||
			delivery.DeliveryMode != amqp.Persistent || payload.JobID == "" || payload.MediaType != "recording" ||
			payload.MediaID != id || payload.SourceFilePath != source || payload.TargetFilePath != target {
			return fmt.Errorf("unexpected conversion message: routing=%s payload=%s", delivery.RoutingKey, delivery.Body)
		}
		return delivery.Ack(false)
	}
	return errors.New("timed out waiting for conversion message")
}
