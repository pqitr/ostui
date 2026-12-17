package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/safedoor/ostui/internal/bus"
	pb "github.com/safedoor/ostui/proto/protocol"
)

func assertInterceptionFile(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(data)); got != want {
		t.Fatalf("state file = %s, want %s", got, want)
	}
}

func TestInterceptionFileAppliesOnlyConfirmedTogglesOfCurrentStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ostui", "interception.json")
	f := newInterceptionFile(path)
	assertInterceptionFile(t, path, `{}`)

	old := f.opened("unix:local")
	stream := f.opened("unix:local")
	f.closed("unix:local", old)
	assertInterceptionFile(t, path, `{"unix:local":"on"}`)

	f.sent("unix:local", stream, &pb.Notification{Id: 1, Type: pb.Action_DISABLE_INTERCEPTION})
	assertInterceptionFile(t, path, `{"unix:local":"on"}`)
	f.replied("unix:local", stream, &pb.NotificationReply{Id: 1, Code: pb.NotificationReplyCode_OK})
	assertInterceptionFile(t, path, `{"unix:local":"off"}`)

	f.sent("unix:local", stream, &pb.Notification{Id: 2, Type: pb.Action_ENABLE_INTERCEPTION})
	f.replied("unix:local", stream, &pb.NotificationReply{Id: 2, Code: pb.NotificationReplyCode_ERROR})
	assertInterceptionFile(t, path, `{"unix:local":"off"}`)

	f.sent("unix:local", stream, &pb.Notification{Id: 3, Type: pb.Action_ENABLE_FIREWALL})
	f.replied("unix:local", stream, &pb.NotificationReply{Id: 3, Code: pb.NotificationReplyCode_OK})
	assertInterceptionFile(t, path, `{"unix:local":"off"}`)

	f.sent("unix:local", old, &pb.Notification{Id: 4, Type: pb.Action_ENABLE_INTERCEPTION})
	f.replied("unix:local", old, &pb.NotificationReply{Id: 4, Code: pb.NotificationReplyCode_OK})
	assertInterceptionFile(t, path, `{"unix:local":"off"}`)

	f.closed("unix:local", stream)
	assertInterceptionFile(t, path, `{}`)

	f.remove()
	f.opened("unix:local")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected no state file after remove, stat error = %v", err)
	}
}

type replyingStream struct {
	*fakeNotificationStream
	replies chan *pb.NotificationReply
}

func (r *replyingStream) Recv() (*pb.NotificationReply, error) {
	select {
	case reply := <-r.replies:
		return reply, nil
	case <-r.ctx.Done():
		return nil, r.ctx.Err()
	}
}

func TestNotificationsFollowDaemonConfirmation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ostui", "interception.json")
	cfg := testConfig()
	cfg.StartDisabled = true
	cfg.StateFile = path
	eb := bus.New()
	svc := newService(cfg, eb, openTestDB(t))
	node := svc.nodes.Register("unix:local", makeTestConfig(), "")

	ctx, cancel := context.WithCancel(context.Background())
	stream := &replyingStream{
		fakeNotificationStream: &fakeNotificationStream{ctx: ctx, sent: make(chan *pb.Notification, 8)},
		replies:                make(chan *pb.NotificationReply),
	}
	errCh := make(chan error, 1)
	go func() { errCh <- svc.Notifications(stream) }()

	reply := func(notif *pb.Notification, code pb.NotificationReplyCode) {
		t.Helper()
		select {
		case stream.replies <- &pb.NotificationReply{Id: notif.Id, Code: code}:
		case <-time.After(time.Second):
			t.Fatal("timed out delivering the daemon reply")
		}
		select {
		case <-eb.NotifReply:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for the reply to be handled")
		}
	}
	enable := func(id uint64) *pb.Notification {
		t.Helper()
		node.NotifQueue <- &pb.Notification{Id: id, Type: pb.Action_ENABLE_INTERCEPTION}
		return nextSent(t, stream.fakeNotificationStream)
	}
	assertState := func(wantFile string, wantOn bool) {
		t.Helper()
		assertInterceptionFile(t, path, wantFile)
		if got := node.interceptOn.Load(); got != wantOn {
			t.Fatalf("interceptOn = %v, want %v", got, wantOn)
		}
	}

	disable := nextSent(t, stream.fakeNotificationStream)
	if disable.Type != pb.Action_DISABLE_INTERCEPTION {
		t.Fatalf("expected DISABLE_INTERCEPTION on connect, got %s", disable.Type)
	}
	assertState(`{"unix:local":"on"}`, false)
	reply(disable, pb.NotificationReplyCode_OK)
	assertState(`{"unix:local":"off"}`, false)

	failed := enable(1)
	assertState(`{"unix:local":"off"}`, false)
	reply(failed, pb.NotificationReplyCode_ERROR)
	assertState(`{"unix:local":"off"}`, false)

	reply(enable(2), pb.NotificationReplyCode_OK)
	assertState(`{"unix:local":"on"}`, true)

	cancel()
	<-errCh
	assertInterceptionFile(t, path, `{}`)
}
