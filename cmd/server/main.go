package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/colecschmidt/flowq/internal/broker"
	pb "github.com/colecschmidt/flowq/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type server struct {
	pb.UnimplementedJobServiceServer
	broker broker.Broker
}

func (s *server) Enqueue(ctx context.Context, req *pb.EnqueueRequest) (*pb.EnqueueResponse, error) {
	if err := s.broker.Publish(ctx, req.GetType(), req.GetPayload()); err != nil {
		return nil, err
	}
	return &pb.EnqueueResponse{Id: 1}, nil
}

func main() {
	b, err := newBroker()
	if err != nil {
		log.Fatalf("broker init: %v", err)
	}
	defer b.Close()

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterJobServiceServer(grpcServer, &server{broker: b})
	reflection.Register(grpcServer)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		grpcServer.GracefulStop()
	}()

	log.Printf("gRPC server listening on :50051 (broker: %s)", os.Getenv("BROKER"))
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

// newBroker reads the BROKER env var ("nats" or "kafka") and initialises
// the appropriate backend. Defaults to NATS for backwards compatibility.
func newBroker() (broker.Broker, error) {
	switch strings.ToLower(os.Getenv("BROKER")) {
	case "kafka":
		addrs := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
		if len(addrs) == 0 || addrs[0] == "" {
			addrs = []string{"localhost:9092"}
		}
		log.Printf("using Kafka broker at %v", addrs)
		return broker.NewKafka(addrs)
	default:
		url := os.Getenv("NATS_URL")
		if url == "" {
			url = "nats://localhost:4222"
		}
		log.Printf("using NATS broker at %s", url)
		return broker.NewNATS(url)
	}
}
