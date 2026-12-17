package tui

import "testing"

func TestNodesDefaultInterceptionFollowsStartDisabled(t *testing.T) {
	for _, startDisabled := range []bool{false, true} {
		d := openTestDB(t)
		if err := d.UpsertNode("unix:local", "host", "1.0", "0", "0", "0", "0", "1.0", "online"); err != nil {
			t.Fatal(err)
		}
		m := newNodesModel(d, testEventBus())
		m.startDisabled = startDisabled
		m.loadNodes()
		if got := m.intercepting["unix:local"]; got != !startDisabled {
			t.Fatalf("startDisabled=%v: intercepting = %v, want %v", startDisabled, got, !startDisabled)
		}
	}
}
