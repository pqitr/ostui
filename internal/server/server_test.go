package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/safedoor/ostui/internal/bus"
	pb "github.com/safedoor/ostui/proto/protocol"
)

func startRouting(t *testing.T) (*bus.EventBus, *NodeState) {
	t.Helper()
	eb := bus.New()
	cfg := testConfig()
	s := &Server{cfg: cfg, bus: eb, svc: newService(cfg, eb, openTestDB(t))}
	node := s.svc.nodes.Register("unix:local", makeTestConfig(), "")
	go s.RouteNotifications()
	t.Cleanup(func() { close(eb.Done) })
	return eb, node
}

func routeTo(t *testing.T, eb *bus.EventBus, node *NodeState, notif *pb.Notification) {
	t.Helper()
	eb.NotifOut <- bus.OutgoingNotification{NodeAddr: node.Addr, Notification: notif}
	select {
	case got := <-node.NotifQueue:
		if got.Id != notif.Id {
			t.Fatalf("routed notification id=%d, want %d", got.Id, notif.Id)
		}
	case <-time.After(time.Second):
		t.Fatalf("%s was not routed to the node queue", notif.Type)
	}
}

func TestRouteNotificationsLeavesInterceptionStateToDaemonReplies(t *testing.T) {
	eb, node := startRouting(t)

	steps := []struct {
		action pb.Action
		before bool
		want   bool
	}{
		{pb.Action_ENABLE_INTERCEPTION, false, false},
		{pb.Action_DISABLE_INTERCEPTION, true, true},
		{pb.Action_STOP, true, false},
	}
	for i, step := range steps {
		node.interceptOn.Store(step.before)
		routeTo(t, eb, node, &pb.Notification{Id: uint64(i), Type: step.action})
		if got := node.interceptOn.Load(); got != step.want {
			t.Fatalf("after routing %s: interceptOn = %v, want %v", step.action, got, step.want)
		}
	}
}

func TestRouteNotificationsDropsNotificationsForUnconnectedNodes(t *testing.T) {
	eb, node := startRouting(t)

	eb.NotifOut <- bus.OutgoingNotification{
		NodeAddr:     "tcp:192.0.2.1:50051",
		Notification: &pb.Notification{Id: 1, Type: pb.Action_ENABLE_INTERCEPTION},
	}
	routeTo(t, eb, node, &pb.Notification{Id: 2, Type: pb.Action_ENABLE_FIREWALL})
}

func TestStopEndsOpenNotificationStreams(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig()
	cfg.Socket = "unix://" + filepath.Join(dir, "osui.sock")
	cfg.MaxMsgLength = 1 << 20
	cfg.StartDisabled = true
	cfg.StateFile = filepath.Join(dir, "interception.json")
	srv, err := New(cfg, bus.New(), openTestDB(t))
	if err != nil {
		t.Fatal(err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Start() }()

	conn, err := grpc.NewClient(cfg.Socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := pb.NewUIClient(conn)

	subscribeCtx, cancelSubscribe := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelSubscribe()
	if _, err := client.Subscribe(subscribeCtx, makeTestConfig(), grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	stream, err := client.Notifications(streamCtx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("expected the start-disabled notification once the stream is open: %v", err)
	}

	stopped := make(chan struct{})
	go func() {
		srv.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return while the daemon kept its notification stream open")
	}
	if err := <-serveErr; err != nil {
		t.Fatalf("Start returned %v after Stop", err)
	}
	if _, err := os.Stat(cfg.StateFile); !os.IsNotExist(err) {
		t.Fatalf("expected the state file to be removed on Stop, stat error = %v", err)
	}
}
