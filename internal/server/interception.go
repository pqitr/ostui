package server

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sync"

	pb "github.com/safedoor/ostui/proto/protocol"
)

// interceptionFile mirrors each connected daemon's interception state into a JSON file such as
// {"unix:local":"off"}, because OpenSnitch cannot be asked for it.
type interceptionFile struct {
	path string

	mu      sync.Mutex
	removed bool
	streams uint64
	nodes   map[string]*interceptionStream
}

type interceptionStream struct {
	id      uint64
	on      bool
	pending map[uint64]bool // notification ID → requested state, applied when the daemon replies OK
}

func newInterceptionFile(path string) *interceptionFile {
	f := &interceptionFile{path: path, nodes: make(map[string]*interceptionStream)}
	f.mu.Lock()
	f.writeLocked()
	f.mu.Unlock()
	return f
}

// opened tracks a new notification stream from addr and returns its ID. A daemon starts with interception on.
func (f *interceptionFile) opened(addr string) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.streams++
	f.nodes[addr] = &interceptionStream{id: f.streams, on: true, pending: make(map[uint64]bool)}
	f.writeLocked()
	return f.streams
}

// sent records an interception toggle before it is sent on the stream.
func (f *interceptionFile) sent(addr string, stream uint64, notif *pb.Notification) {
	on := notif.Type == pb.Action_ENABLE_INTERCEPTION
	if !on && notif.Type != pb.Action_DISABLE_INTERCEPTION {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.nodes[addr]; n != nil && n.id == stream {
		n.pending[notif.Id] = on
	}
}

// replied applies a recorded toggle once the daemon confirms it and reports the confirmed state;
// a failed enable leaves the state off.
func (f *interceptionFile) replied(addr string, stream uint64, reply *pb.NotificationReply) (on, confirmed bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.nodes[addr]
	if n == nil || n.id != stream {
		return false, false
	}
	on, ok := n.pending[reply.Id]
	if !ok {
		return false, false
	}
	delete(n.pending, reply.Id)
	if reply.Code != pb.NotificationReplyCode_OK {
		return false, false
	}
	if n.on != on {
		n.on = on
		f.writeLocked()
	}
	return on, true
}

// closed stops tracking addr unless a newer stream from it has already opened.
func (f *interceptionFile) closed(addr string, stream uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.nodes[addr]; n != nil && n.id == stream {
		delete(f.nodes, addr)
		f.writeLocked()
	}
}

// remove deletes the file at shutdown; streams that are still closing must not recreate it.
func (f *interceptionFile) remove() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = true
	if f.path == "" {
		return
	}
	if err := os.Remove(f.path); err != nil && !os.IsNotExist(err) {
		log.Printf("ERROR remove interception state file: %v", err)
	}
}

func (f *interceptionFile) writeLocked() {
	if f.path == "" || f.removed {
		return
	}
	state := make(map[string]string, len(f.nodes))
	for addr, n := range f.nodes {
		state[addr] = "off"
		if n.on {
			state[addr] = "on"
		}
	}
	data, err := json.Marshal(state)
	if err != nil {
		log.Printf("ERROR encode interception state: %v", err)
		return
	}
	if err := writeFileAtomic(f.path, append(data, '\n')); err != nil {
		log.Printf("ERROR write interception state file: %v", err)
	}
}

// writeFileAtomic replaces path by rename so readers never see a partial file.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return nil
}
