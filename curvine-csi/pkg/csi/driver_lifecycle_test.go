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
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNewDriverDefersNodeAndPVInitialization(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-lazy.sock", "node-lazy")
	if d.nodeServer != nil {
		t.Fatal("NewDriver initialized node server eagerly")
	}
	if d.controllerService != nil {
		t.Fatal("NewDriver initialized controller service eagerly")
	}

	var nodeCalls, pvCalls int
	d.embeddedNodeFactory = func(_ context.Context, nodeID string) (NodeServer, error) {
		nodeCalls++
		return &nodeService{nodeID: nodeID}, nil
	}
	d.pvClientFactory = func() (*PVClient, error) {
		pvCalls++
		return &PVClient{clientset: fake.NewSimpleClientset()}, nil
	}

	ctx := context.Background()
	caps, err := d.ControllerGetCapabilities(ctx, &csipb.ControllerGetCapabilitiesRequest{})
	if err != nil || caps == nil {
		t.Fatalf("ControllerGetCapabilities = (%v, %v)", caps, err)
	}
	if nodeCalls != 0 || pvCalls != 0 {
		t.Fatalf("controller RPC touched factories: node=%d pv=%d", nodeCalls, pvCalls)
	}
	if d.nodeServer != nil {
		t.Fatal("controller RPC initialized node server")
	}

	info, err := d.NodeGetInfo(ctx, &csipb.NodeGetInfoRequest{})
	if err != nil || info == nil || info.NodeId != "node-lazy" {
		t.Fatalf("NodeGetInfo = (%+v, %v)", info, err)
	}
	if nodeCalls != 1 || pvCalls != 0 {
		t.Fatalf("after NodeGetInfo factories: node=%d pv=%d", nodeCalls, pvCalls)
	}
	if _, err := d.NodeGetInfo(ctx, &csipb.NodeGetInfoRequest{}); err != nil {
		t.Fatalf("second NodeGetInfo: %v", err)
	}
	if nodeCalls != 1 {
		t.Fatalf("node factory calls = %d, want 1", nodeCalls)
	}

	_, err = d.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: "opaque-volume"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("DeleteVolume code = %v err=%v, want Unavailable", status.Code(err), err)
	}
	if pvCalls != 1 {
		t.Fatalf("PV factory calls = %d, want 1", pvCalls)
	}
	if _, err := d.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: "opaque-volume"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("second DeleteVolume code = %v err=%v", status.Code(err), err)
	}
	if pvCalls != 1 {
		t.Fatalf("second DeleteVolume re-created the cached PV client: calls=%d", pvCalls)
	}
}

func TestStandaloneModeRequiresServiceAccountEnv(t *testing.T) {
	if os.Getenv("CURVINE_CSI_TEST_STANDALONE_CONFIG_HELPER") == "1" {
		t.Setenv(EnvStandaloneServiceAccount, "")
		t.Setenv("MOUNT_MODE", mountModeStandalone)
		NewDriver("unix:///tmp/curvine-standalone-config.sock", "node-config")
		os.Exit(0)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestStandaloneModeRequiresServiceAccountEnv$")
	cmd.Env = append(os.Environ(), "CURVINE_CSI_TEST_STANDALONE_CONFIG_HELPER=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatal("NewDriver succeeded in standalone mode without required service account env")
	}
	if !strings.Contains(string(out), EnvStandaloneServiceAccount) {
		t.Fatalf("NewDriver failure output = %q, want %s requirement", out, EnvStandaloneServiceAccount)
	}
}

func TestNodeInitializationFailureIsRetryable(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-retry.sock", "node-retry")
	attempts := 0
	fail := true
	d.embeddedNodeFactory = func(_ context.Context, nodeID string) (NodeServer, error) {
		attempts++
		if fail {
			return nil, errors.New("kube api unavailable")
		}
		return &nodeService{nodeID: nodeID}, nil
	}

	_, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeGetInfo code = %v err=%v, want Unavailable", status.Code(err), err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}

	fail = false
	info, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
	if err != nil || info == nil || info.NodeId != "node-retry" {
		t.Fatalf("retry NodeGetInfo = (%+v, %v)", info, err)
	}
	if attempts != 2 {
		t.Fatalf("attempts after retry = %d, want 2", attempts)
	}
	if _, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{}); err != nil {
		t.Fatalf("cached NodeGetInfo: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("successful init was not cached: attempts=%d", attempts)
	}
}

func TestConcurrentNodeInitializationRunsOnce(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-concurrent.sock", "node-concurrent")

	var calls int32
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	d.embeddedNodeFactory = func(_ context.Context, nodeID string) (NodeServer, error) {
		atomic.AddInt32(&calls, 1)
		startOnce.Do(func() { close(started) })
		<-release
		return &nodeService{nodeID: nodeID}, nil
	}

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			info, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
			if err != nil {
				errs <- err
				return
			}
			if info == nil || info.NodeId != "node-concurrent" {
				errs <- fmt.Errorf("unexpected NodeGetInfo response: %+v", info)
			}
		}()
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("node factory was not invoked")
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent NodeGetInfo: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("node factory calls = %d, want 1", got)
	}
}

func TestNodeInitializationUsesBoundedContext(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-bounded-ctx.sock", "node-bounded-ctx")

	var deadline time.Time
	var hasDeadline bool
	d.embeddedNodeFactory = func(ctx context.Context, nodeID string) (NodeServer, error) {
		deadline, hasDeadline = ctx.Deadline()
		return &nodeService{nodeID: nodeID}, nil
	}

	if _, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{}); err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}
	if !hasDeadline {
		t.Fatal("node factory context has no deadline")
	}
	if remaining := time.Until(deadline); remaining <= 0 || remaining > defaultNodeInitTimeout {
		t.Fatalf("node factory deadline remaining = %v, want within (0, %v]", remaining, defaultNodeInitTimeout)
	}
}

type stoppableNodeServer struct {
	NodeServer
	stopCh   chan struct{}
	stopOnce sync.Once
}

func (s *stoppableNodeServer) Stop() {
	s.stopOnce.Do(func() { close(s.stopCh) })
}

func TestNodeInitializationTimeoutIsRetryable(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-init-timeout.sock", "node-init-timeout")
	d.nodeInitTimeout = 50 * time.Millisecond

	var attempts atomic.Int32
	release := make(chan struct{})
	lateStop := make(chan struct{})
	lateServer := &stoppableNodeServer{
		NodeServer: &nodeService{nodeID: "node-init-timeout"},
		stopCh:     lateStop,
	}
	d.embeddedNodeFactory = func(ctx context.Context, nodeID string) (NodeServer, error) {
		if attempts.Add(1) == 1 {
			// Ignore ctx to simulate an API call that is slow to honour cancellation.
			<-release
			return lateServer, nil
		}
		return &nodeService{nodeID: nodeID}, nil
	}

	start := time.Now()
	_, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeGetInfo code = %v err=%v, want Unavailable", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timed-out initialization took %v, want promptly after 50ms timeout", elapsed)
	}
	close(release)
	select {
	case <-lateStop:
	case <-time.After(time.Second):
		t.Fatal("late node server was not stopped after initialization timeout")
	}

	info, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
	if err != nil || info == nil || info.NodeId != "node-init-timeout" {
		t.Fatalf("retry NodeGetInfo = (%+v, %v)", info, err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("node factory calls = %d, want 2", got)
	}
}

func TestDriverStopStopsNodeServer(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-stop.sock", "node-stop")
	stopCh := make(chan struct{})
	server := &stoppableNodeServer{
		NodeServer: &nodeService{nodeID: "node-stop"},
		stopCh:     stopCh,
	}
	d.embeddedNodeFactory = func(context.Context, string) (NodeServer, error) {
		return server, nil
	}
	if _, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{}); err != nil {
		t.Fatalf("NodeGetInfo: %v", err)
	}
	d.Stop()
	select {
	case <-stopCh:
	case <-time.After(time.Second):
		t.Fatal("Driver.Stop did not stop node server")
	}
}

func TestDriverStopStopsLateInitializedNodeServer(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-stop-late.sock", "node-stop-late")

	var attempts atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	stopCh := make(chan struct{})
	server := &stoppableNodeServer{
		NodeServer: &nodeService{nodeID: "node-stop-late"},
		stopCh:     stopCh,
	}
	d.embeddedNodeFactory = func(context.Context, string) (NodeServer, error) {
		attempts.Add(1)
		startOnce.Do(func() { close(started) })
		<-release
		return server, nil
	}

	done := make(chan error, 1)
	go func() {
		_, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("node factory was not invoked")
	}

	d.Stop()
	close(release)
	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("late NodeGetInfo code = %v err=%v, want Unavailable", status.Code(err), err)
		}
	case <-time.After(time.Second):
		t.Fatal("NodeGetInfo did not return after driver stop")
	}
	select {
	case <-stopCh:
	case <-time.After(time.Second):
		t.Fatal("late node server was not stopped after driver stop")
	}
	if _, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("NodeGetInfo after Stop code = %v err=%v, want Unavailable", status.Code(err), err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("node factory calls after stop = %d, want 1", got)
	}
}

func TestNodeInitializationWaiterHonorsCallerContext(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeEmbedded)
	d := NewDriver("unix:///tmp/curvine-lifecycle-waiter-cancel.sock", "node-waiter")
	d.nodeInitTimeout = 5 * time.Second

	var attempts atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	d.embeddedNodeFactory = func(ctx context.Context, nodeID string) (NodeServer, error) {
		attempts.Add(1)
		startOnce.Do(func() { close(started) })
		<-release
		return &nodeService{nodeID: nodeID}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		_, err := d.NodeGetInfo(ctx, &csipb.NodeGetInfoRequest{})
		firstDone <- err
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("node factory was not invoked")
	}
	cancel()
	select {
	case err := <-firstDone:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("cancelled NodeGetInfo code = %v err=%v, want Canceled", status.Code(err), err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled node RPC blocked behind initialization")
	}

	secondDone := make(chan error, 1)
	go func() {
		info, err := d.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
		if err == nil && (info == nil || info.NodeId != "node-waiter") {
			err = fmt.Errorf("unexpected NodeGetInfo response: %+v", info)
		}
		secondDone <- err
	}()
	close(release)
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second NodeGetInfo: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second node RPC did not finish after initialization completed")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("node factory calls = %d, want 1", got)
	}
}

func TestControllerPVClientIsLazyAndRetriesFailures(t *testing.T) {
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-lazy"},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       DriverName,
					VolumeHandle: "opaque-lazy",
				},
			},
		},
	}
	attempts := 0
	fail := true
	ctrl := &controllerService{
		pvClientInit: func() (*PVClient, error) {
			attempts++
			if fail {
				return nil, errors.New("no kube config")
			}
			return &PVClient{clientset: fake.NewSimpleClientset(pv)}, nil
		},
	}
	ctx := context.Background()

	if _, err := ctrl.ControllerGetCapabilities(ctx, &csipb.ControllerGetCapabilitiesRequest{}); err != nil {
		t.Fatalf("ControllerGetCapabilities: %v", err)
	}
	if attempts != 0 {
		t.Fatalf("capabilities initialized PV client: attempts=%d", attempts)
	}

	_, err := ctrl.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: "opaque-lazy"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("DeleteVolume (PV init failure) code=%v err=%v", status.Code(err), err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	if ctrl.pvClient != nil {
		t.Fatal("failed PV client initialization was cached")
	}

	fail = false
	_, err = ctrl.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: "opaque-lazy"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("DeleteVolume (no master-addrs) code=%v err=%v", status.Code(err), err)
	}
	if attempts != 2 {
		t.Fatalf("retry attempts = %d, want 2", attempts)
	}
	if ctrl.pvClient == nil {
		t.Fatal("successful PV client initialization was not cached")
	}
	gotPV, err := ctrl.pvClient.GetPVByVolumeHandle(ctx, "opaque-lazy")
	if err != nil || gotPV.Name != "pv-lazy" {
		t.Fatalf("GetPVByVolumeHandle = (%+v, %v)", gotPV, err)
	}
	if _, err := ctrl.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: "opaque-lazy"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("third DeleteVolume code=%v err=%v", status.Code(err), err)
	}
	if attempts != 2 {
		t.Fatalf("cached PV client reinitialized: attempts=%d", attempts)
	}
}

func TestUnaryInterceptorRecoversPanic(t *testing.T) {
	ctx := context.Background()
	info := &grpc.UnaryServerInfo{FullMethod: "/curvine.test.Service/Boom"}

	resp, err := logUnaryInterceptor(ctx, nil, info, func(context.Context, interface{}) (interface{}, error) {
		panic("secret panic detail")
	})
	if resp != nil {
		t.Fatalf("panic response = %+v, want nil", resp)
	}
	if status.Code(err) != codes.Internal {
		t.Fatalf("panic code = %v err=%v, want Internal", status.Code(err), err)
	}
	if strings.Contains(err.Error(), "secret panic detail") {
		t.Fatalf("interceptor leaked panic detail: %v", err)
	}
	if got := status.Convert(err).Message(); got != "internal server error" {
		t.Fatalf("panic message = %q, want generic internal server error", got)
	}

	want := &csipb.NodeGetCapabilitiesResponse{}
	resp, err = logUnaryInterceptor(ctx, nil, info, func(context.Context, interface{}) (interface{}, error) {
		return want, nil
	})
	if err != nil || resp != want {
		t.Fatalf("success passthrough = (%v, %v), want (%v, nil)", resp, err, want)
	}

	sentinel := status.Error(codes.InvalidArgument, "bad request")
	resp, err = logUnaryInterceptor(ctx, nil, info, func(context.Context, interface{}) (interface{}, error) {
		return nil, sentinel
	})
	if resp != nil || err != sentinel {
		t.Fatalf("error passthrough = (%v, %v), want (nil, %v)", resp, err, sentinel)
	}
}

func TestNewDriverDefaultsToEmbeddedMode(t *testing.T) {
	t.Setenv("MOUNT_MODE", "")
	d := NewDriver("unix:///tmp/curvine-default-embedded.sock", "node-default")
	if d.mountMode != mountModeEmbedded {
		t.Fatalf("default mountMode = %q, want %q", d.mountMode, mountModeEmbedded)
	}

	var embeddedCalls, standaloneCalls atomic.Int32
	d.mountMode = ""
	d.embeddedNodeFactory = func(context.Context, string) (NodeServer, error) {
		embeddedCalls.Add(1)
		return nil, errors.New("embedded factory probe")
	}
	d.standaloneNodeFactory = func(context.Context, string) (NodeServer, error) {
		standaloneCalls.Add(1)
		return &nodeServiceStandalone{nodeID: "unexpected-standalone"}, nil
	}
	_, err := d.getNodeServer(context.Background())
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("empty driver mode fallback code=%v err=%v, want Unavailable", status.Code(err), err)
	}
	if !strings.Contains(err.Error(), "embedded factory probe") {
		t.Fatalf("empty driver mode fallback err=%v, want embedded factory probe", err)
	}
	if got := embeddedCalls.Load(); got != 1 {
		t.Fatalf("embedded factory calls = %d, want 1", got)
	}
	if got := standaloneCalls.Load(); got != 0 {
		t.Fatalf("standalone factory calls = %d, want 0", got)
	}
}

func TestExplicitStandaloneModeStillSelectsStandalone(t *testing.T) {
	t.Setenv("MOUNT_MODE", mountModeStandalone)
	t.Setenv(EnvStandaloneServiceAccount, "curvine-csi-node-sa")
	d := NewDriver("unix:///tmp/curvine-explicit-standalone.sock", "node-standalone")
	if d.mountMode != mountModeStandalone {
		t.Fatalf("mountMode = %q, want %q", d.mountMode, mountModeStandalone)
	}

	var embeddedCalls, standaloneCalls atomic.Int32
	d.embeddedNodeFactory = func(context.Context, string) (NodeServer, error) {
		embeddedCalls.Add(1)
		return nil, errors.New("embedded factory must not run in standalone mode")
	}
	d.standaloneNodeFactory = func(_ context.Context, nodeID string) (NodeServer, error) {
		standaloneCalls.Add(1)
		return &nodeServiceStandalone{nodeID: nodeID}, nil
	}
	server, err := d.getNodeServer(context.Background())
	if err != nil {
		t.Fatalf("getNodeServer: %v", err)
	}
	if got := standaloneCalls.Load(); got != 1 {
		t.Fatalf("standalone factory calls = %d, want 1", got)
	}
	if got := embeddedCalls.Load(); got != 0 {
		t.Fatalf("embedded factory calls = %d, want 0", got)
	}
	if _, ok := server.(*nodeServiceStandalone); !ok {
		t.Fatalf("node server type = %T, want *nodeServiceStandalone", server)
	}
}
