// Copyright 2026 Curvine Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package csi

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunSubPathOpSharesPendingWorkAcrossRetries(t *testing.T) {
	n := &nodeService{subPathTimeout: 25 * time.Millisecond}

	opErr := errors.New("sub-path operation completed")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	const (
		scope      = "/mnt@cluster-1"
		generation = uint64(1)
	)
	blocked := func() error {
		if calls.Add(1) == 1 {
			started <- struct{}{}
		}
		<-release
		return opErr
	}

	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", blocked); !errors.Is(err, errSubPathOperationTimeout) {
		t.Fatalf("first runSubPathOp error = %v, want timeout", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("sub-path operation did not start")
	}

	otherDone := make(chan error, 1)
	go func() {
		otherDone <- n.runSubPathOp(context.Background(), scope, generation, "mkdir-all", "/mnt/sub", func() error { return nil })
	}()
	select {
	case err := <-otherDone:
		if err != nil {
			t.Fatalf("independent sub-path operation failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("independent sub-path operation was blocked by a different operation on the same path")
	}

	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", blocked); !errors.Is(err, errSubPathOperationTimeout) {
		t.Fatalf("retried runSubPathOp error = %v, want timeout", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("blocked operation ran %d time(s) across retries, want 1", got)
	}

	n.subPathTimeout = 2 * time.Second
	go func() {
		time.Sleep(10 * time.Millisecond)
		close(release)
	}()
	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", blocked); !errors.Is(err, opErr) {
		t.Fatalf("waiter error = %v, want shared completion %v", err, opErr)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("waiter started a new operation: calls = %d, want 1", got)
	}

	if err := n.runSubPathOp(context.Background(), scope, generation, "stat", "/mnt/sub", func() error {
		calls.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("post-completion runSubPathOp: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("post-completion call ran %d total operation(s), want 2", got)
	}

	n.subPathOpsMu.Lock()
	pending := len(n.subPathOps)
	n.subPathOpsMu.Unlock()
	if pending != 0 {
		t.Fatalf("pending sub-path operations = %d after completion, want 0", pending)
	}
}

func TestRunSubPathOpIsolatesReplacementMountGenerations(t *testing.T) {
	n := &nodeService{subPathTimeout: 25 * time.Millisecond}
	const scope = "/mnt@cluster-1"

	oldStarted := make(chan struct{})
	releaseOld := make(chan struct{})
	var oldCalls atomic.Int32
	oldOp := func() error {
		if oldCalls.Add(1) == 1 {
			close(oldStarted)
		}
		<-releaseOld
		return errors.New("old generation result")
	}

	if err := n.runSubPathOp(context.Background(), scope, 1, "stat", "/mnt/sub", oldOp); !errors.Is(err, errSubPathOperationTimeout) {
		t.Fatalf("old generation runSubPathOp error = %v, want timeout", err)
	}
	select {
	case <-oldStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("old generation operation did not start")
	}

	n.subPathTimeout = 2 * time.Second
	newResult := errors.New("new generation result")
	newDone := make(chan error, 1)
	go func() {
		newDone <- n.runSubPathOp(context.Background(), scope, 2, "stat", "/mnt/sub", func() error {
			return newResult
		})
	}()
	select {
	case err := <-newDone:
		if !errors.Is(err, newResult) {
			t.Fatalf("new generation runSubPathOp error = %v, want fresh result %v", err, newResult)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replacement mount generation reused a stale pending operation")
	}

	close(releaseOld)
	if got := oldCalls.Load(); got != 1 {
		t.Fatalf("old generation operation ran %d time(s), want 1", got)
	}

	deadline := time.After(2 * time.Second)
	for {
		n.subPathOpsMu.Lock()
		pending := len(n.subPathOps)
		n.subPathOpsMu.Unlock()
		if pending == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("pending sub-path operations = %d after both generations completed, want 0", pending)
		case <-time.After(5 * time.Millisecond):
		}
	}
}
