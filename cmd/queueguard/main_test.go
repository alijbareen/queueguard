package main

import (
	"strings"
	"testing"

	q "github.com/alijbareen/queueguard/v2"
)

func TestRejectInvalidCommands(t *testing.T) {
	for _, line := range []string{"--queue= jobs cancel 1 1", "--queue mail migrate", "--unknown", "--limit 0 jobs list", "--before -1 jobs history 1", "--limit 3 jobs cancel 3 1", "jobs cancel 1 -1", "jobs cancel 0 1", "jobs list typo", "jobs inspect x", "dead-letter retry 1 4", "jobs replay 1 4", "jobs history", "stats extra", "--limit 501 jobs list", "jobs cancel 1", "--queue"} {
		t.Run(line, func(t *testing.T) {
			if _, err := execute(t.Context(), strings.Fields(line), q.Queue{}); err != errInvalid {
				t.Fatal(err)
			}
		})
	}
}
