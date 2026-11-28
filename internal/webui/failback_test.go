package webui

import (
	"strings"
	"testing"
)

func TestFailbackRequiresCompletedCutoverAndAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name                string
		managed, failedOver bool
		confirm, ack        string
		want                string
	}{
		{"no completed cutover", true, false, "vm7777", "discard-destination-writes", "completed receiver-managed failover"},
		{"legacy job", false, true, "vm7777", "discard-destination-writes", "completed receiver-managed failover"},
		{"wrong job", true, true, "another", "discard-destination-writes", "confirm the replication ID"},
		{"no discard acknowledgement", true, true, "vm7777", "confirmed", "destination writes will be discarded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := &job{ID: "vm7777", Blocked: true, FailedOver: tc.failedOver}
			s := &server{
				jobs:     map[string]*job{j.ID: j},
				profiles: map[string]Profile{j.ID: {AgentRecovery: tc.managed}},
			}
			err := s.start(j.ID, "failback", tc.confirm, tc.ack, credentials{})
			if err == nil || !strings.Contains(err.Error(), tc.want) || j.Running != "" {
				t.Fatalf("got %v with running action %q", err, j.Running)
			}
		})
	}
}
