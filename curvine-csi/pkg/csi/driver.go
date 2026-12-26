// Copyright 2025 OPPO.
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
	"fmt"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog"
)

const (
	// DriverName to be registered
	DriverName = "curvine"

	mountModeStandalone = "standalone"
	mountModeEmbedded   = "embedded"
	mountModeNone       = "none"

	defaultNodeInitTimeout = 30 * time.Second
)

// NodeServer interface for node service implementations
type NodeServer interface {
	csi.NodeServer
}

// controllerOnlyNodeServer serves a process that runs only controller RPCs.
// The controller Deployment shares this binary but must not initialize node
// mount state, which requires Secret access reserved for node plugins.
type controllerOnlyNodeServer struct{}

func errNodeServiceDisabled() error {
	return status.Error(codes.Unimplemented, "node service is disabled in controller-only mode")
}

func (controllerOnlyNodeServer) NodeStageVolume(context.Context, *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodeUnstageVolume(context.Context, *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodePublishVolume(context.Context, *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodeUnpublishVolume(context.Context, *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodeGetVolumeStats(context.Context, *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodeExpandVolume(context.Context, *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return nil, errNodeServiceDisabled()
}

func (controllerOnlyNodeServer) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return nil, errNodeServiceDisabled()
}

type nodeInitCall struct {
	done   chan struct{}
	server NodeServer
	err    error
}

type Driver struct {
	*controllerService
	nodeServer NodeServer

	srv       *grpc.Server
	endpoint  string
	nodeID    string
	mountMode string

	nodeMu                sync.Mutex
	nodeInit              *nodeInitCall
	nodeInitTimeout       time.Duration
	embeddedNodeFactory   func(context.Context, string) (NodeServer, error)
	standaloneNodeFactory func(context.Context, string) (NodeServer, error)
	stopped               bool

	controllerMu    sync.Mutex
	pvClientFactory func() (*PVClient, error)
}

// NewDriver creates a new driver. Node and controller services are initialized
// lazily on first RPC so controller paths never touch node state or host mounts,
// and transient initialization failures can be retried by kubelet requests.
func NewDriver(endpoint string, nodeID string) *Driver {
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, Initializing driver: %v version %v commit %v date %v",
		requestID, DriverName, driverVersion, gitCommit, buildDate)

	// Options: "embedded" (default, FUSE in CSI container), "standalone"
	// (independent standalone pod), or "none" (controller-only, node RPCs are disabled)
	mountMode := os.Getenv("MOUNT_MODE")
	if mountMode == "" {
		mountMode = mountModeEmbedded
	}
	switch mountMode {
	case mountModeStandalone:
		if os.Getenv(EnvStandaloneServiceAccount) == "" {
			klog.Fatalf("MOUNT_MODE=standalone requires %s to be set", EnvStandaloneServiceAccount)
		}
	case mountModeEmbedded, mountModeNone:
	default:
		klog.Fatalf("Invalid MOUNT_MODE: %s (expected: embedded, standalone, or none)", mountMode)
	}

	d := &Driver{
		endpoint:  endpoint,
		nodeID:    nodeID,
		mountMode: mountMode,
	}
	if mountMode == mountModeNone {
		klog.Infof("RequestID: %s, Using controller-only mode: node service is disabled", requestID)
		d.nodeServer = controllerOnlyNodeServer{}
		return d
	}

	klog.Infof("RequestID: %s, Deferring node service initialization (MOUNT_MODE=%s)", requestID, mountMode)
	return d
}

// getNodeServer returns the node service, creating it once on first use.
// Configuration errors are non-retryable; initialization failures are retryable.
func (d *Driver) getNodeServer(ctx context.Context) (NodeServer, error) {
	d.nodeMu.Lock()
	if d.stopped {
		d.nodeMu.Unlock()
		return nil, status.Error(codes.Unavailable, "node service is stopped")
	}
	if d.nodeServer != nil {
		server := d.nodeServer
		d.nodeMu.Unlock()
		return server, nil
	}
	if call := d.nodeInit; call != nil {
		d.nodeMu.Unlock()
		return waitNodeInit(ctx, call)
	}

	mode := d.mountMode
	if mode == "" {
		mode = mountModeEmbedded
	}
	var factory func(context.Context, string) (NodeServer, error)
	switch mode {
	case mountModeStandalone:
		factory = d.standaloneNodeFactory
		if factory == nil {
			factory = func(ctx context.Context, nodeID string) (NodeServer, error) {
				klog.Infof(
					"Resolved STANDALONE_HOST_MOUNT_BASE_DIR=%s; it must exist on the host at the same path inside this container, with the kubelet-root hostPath and Bidirectional propagation",
					ResolveStandaloneHostMountBaseDir(),
				)
				return newNodeServiceStandalone(ctx, nodeID)
			}
		}
	case mountModeEmbedded:
		factory = d.embeddedNodeFactory
		if factory == nil {
			factory = func(ctx context.Context, nodeID string) (NodeServer, error) {
				klog.Infof(
					"Resolved FUSE_STAGING_BASE_DIR=%s; it must be visible inside this container with the kubelet-root hostPath and Bidirectional propagation",
					ResolveFuseStagingBaseDir(),
				)
				return newNodeService(ctx, nodeID)
			}
		}
	case mountModeNone:
		d.nodeServer = controllerOnlyNodeServer{}
		server := d.nodeServer
		d.nodeMu.Unlock()
		return server, nil
	default:
		d.nodeMu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition,
			"invalid MOUNT_MODE: %s (expected: embedded, standalone, or none)", mode)
	}

	call := &nodeInitCall{done: make(chan struct{})}
	d.nodeInit = call
	d.nodeMu.Unlock()
	go d.runNodeInit(ctx, call, factory)
	return waitNodeInit(ctx, call)
}

func (d *Driver) runNodeInit(baseCtx context.Context, call *nodeInitCall, factory func(context.Context, string) (NodeServer, error)) {
	timeout := d.nodeInitTimeout
	if timeout <= 0 {
		timeout = defaultNodeInitTimeout
	}
	initCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), timeout)
	defer cancel()

	type initResult struct {
		server   NodeServer
		err      error
		panicErr error
	}
	resultCh := make(chan initResult, 1)
	go func() {
		var res initResult
		defer func() {
			if r := recover(); r != nil {
				klog.Errorf("Panic initializing node service: %v, Stack: %s", r, debug.Stack())
				res = initResult{panicErr: status.Error(codes.Internal, "panic initializing node service")}
			}
			resultCh <- res
		}()
		res.server, res.err = factory(initCtx, d.nodeID)
	}()

	var server NodeServer
	var err error
	select {
	case res := <-resultCh:
		switch {
		case res.panicErr != nil:
			err = res.panicErr
		case res.err != nil:
			err = status.Errorf(codes.Unavailable, "failed to initialize node service: %v", res.err)
		case res.server == nil:
			err = status.Error(codes.Unavailable, "failed to initialize node service: nil server")
		default:
			server = res.server
		}
	case <-initCtx.Done():
		err = status.Errorf(codes.Unavailable, "failed to initialize node service: %v", initCtx.Err())
		go func() {
			res := <-resultCh
			if stopper, ok := res.server.(interface{ Stop() }); ok {
				klog.Warningf("Stopping node service that finished after initialization timed out")
				stopper.Stop()
			}
		}()
	}

	d.nodeMu.Lock()
	stopped := d.stopped
	if err == nil && !stopped {
		d.nodeServer = server
	}
	if stopped && server != nil {
		err = status.Error(codes.Unavailable, "node service is stopped")
	}
	if d.nodeInit == call {
		d.nodeInit = nil
	}
	d.nodeMu.Unlock()
	if stopped && server != nil {
		if stopper, ok := server.(interface{ Stop() }); ok {
			klog.Warningf("Stopping node service that finished after driver stop")
			stopper.Stop()
		}
	}
	call.server = server
	call.err = err
	close(call.done)
}

func waitNodeInit(ctx context.Context, call *nodeInitCall) (NodeServer, error) {
	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return call.server, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (d *Driver) getControllerService() *controllerService {
	d.controllerMu.Lock()
	defer d.controllerMu.Unlock()
	if d.controllerService == nil {
		d.controllerService = &controllerService{pvClientInit: d.pvClientFactory}
	}
	return d.controllerService
}

// NodeStageVolume is a proxy method that delegates to the nodeServer
func (d *Driver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeStageVolume(ctx, req)
}

// NodeUnstageVolume is a proxy method that delegates to the nodeServer
func (d *Driver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeUnstageVolume(ctx, req)
}

// NodePublishVolume is a proxy method that delegates to the nodeServer
func (d *Driver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodePublishVolume(ctx, req)
}

// NodeUnpublishVolume is a proxy method that delegates to the nodeServer
func (d *Driver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeUnpublishVolume(ctx, req)
}

// NodeGetVolumeStats is a proxy method that delegates to the nodeServer
func (d *Driver) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeGetVolumeStats(ctx, req)
}

// NodeExpandVolume is a proxy method that delegates to the nodeServer
func (d *Driver) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeExpandVolume(ctx, req)
}

// NodeGetCapabilities is a proxy method that delegates to the nodeServer
func (d *Driver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeGetCapabilities(ctx, req)
}

// NodeGetInfo is a proxy method that delegates to the nodeServer
func (d *Driver) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	node, err := d.getNodeServer(ctx)
	if err != nil {
		return nil, err
	}
	return node.NodeGetInfo(ctx, req)
}

// CreateVolume is a proxy method that delegates to the embedded controllerService
func (d *Driver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	return d.getControllerService().CreateVolume(ctx, req)
}

// DeleteVolume is a proxy method that delegates to the embedded controllerService
func (d *Driver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	return d.getControllerService().DeleteVolume(ctx, req)
}

// ControllerPublishVolume is a proxy method that delegates to the embedded controllerService
func (d *Driver) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	return d.getControllerService().ControllerPublishVolume(ctx, req)
}

// ControllerUnpublishVolume is a proxy method that delegates to the embedded controllerService
func (d *Driver) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	return d.getControllerService().ControllerUnpublishVolume(ctx, req)
}

// ValidateVolumeCapabilities is a proxy method that delegates to the embedded controllerService
func (d *Driver) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	return d.getControllerService().ValidateVolumeCapabilities(ctx, req)
}

// ListVolumes is a proxy method that delegates to the embedded controllerService
func (d *Driver) ListVolumes(ctx context.Context, req *csi.ListVolumesRequest) (*csi.ListVolumesResponse, error) {
	return d.getControllerService().ListVolumes(ctx, req)
}

// GetCapacity is a proxy method that delegates to the embedded controllerService
func (d *Driver) GetCapacity(ctx context.Context, req *csi.GetCapacityRequest) (*csi.GetCapacityResponse, error) {
	return d.getControllerService().GetCapacity(ctx, req)
}

// ControllerGetCapabilities is a proxy method that delegates to the embedded controllerService
func (d *Driver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return d.getControllerService().ControllerGetCapabilities(ctx, req)
}

// CreateSnapshot is a proxy method that delegates to the embedded controllerService
func (d *Driver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	return d.getControllerService().CreateSnapshot(ctx, req)
}

// DeleteSnapshot is a proxy method that delegates to the embedded controllerService
func (d *Driver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	return d.getControllerService().DeleteSnapshot(ctx, req)
}

// ListSnapshots is a proxy method that delegates to the embedded controllerService
func (d *Driver) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	return d.getControllerService().ListSnapshots(ctx, req)
}

// ControllerExpandVolume is a proxy method that delegates to the embedded controllerService
func (d *Driver) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	return d.getControllerService().ControllerExpandVolume(ctx, req)
}

// ControllerGetVolume is a proxy method that delegates to the embedded controllerService
func (d *Driver) ControllerGetVolume(ctx context.Context, req *csi.ControllerGetVolumeRequest) (*csi.ControllerGetVolumeResponse, error) {
	return d.getControllerService().ControllerGetVolume(ctx, req)
}

func logUnaryInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
	reqID := generateRequestID()
	klog.Infof("RequestID: %s, GRPC call: %s, Request: %+v", reqID, info.FullMethod, req)

	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		if r := recover(); r != nil {
			klog.Errorf("RequestID: %s, GRPC panic: Method: %s, Panic: %v, Elapsed: %v, Stack: %s",
				reqID, info.FullMethod, r, elapsed, debug.Stack())
			resp = nil
			err = status.Error(codes.Internal, "internal server error")
			return
		}
		if err != nil {
			klog.Errorf("RequestID: %s, GRPC error: Method: %s, Error: %v, Elapsed: %v",
				reqID, info.FullMethod, err, elapsed)
		} else {
			klog.Infof("RequestID: %s, GRPC success: %s, Elapsed: %v",
				reqID, info.FullMethod, elapsed)
		}
	}()

	return handler(ctx, req)
}

func (d *Driver) Run() error {
	// Generate request ID for log tracking
	requestID := generateRequestID()
	klog.Infof("RequestID: %s, Starting driver at endpoint: %s", requestID, d.endpoint)

	scheme, addr, err := ParseEndpoint(d.endpoint)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to parse endpoint: %v", requestID, err)
		return err
	}

	listener, err := net.Listen(scheme, addr)
	if err != nil {
		klog.Errorf("RequestID: %s, Failed to listen: %v", requestID, err)
		return err
	}

	opts := []grpc.ServerOption{
		grpc.UnaryInterceptor(logUnaryInterceptor),
	}
	d.srv = grpc.NewServer(opts...)

	csi.RegisterIdentityServer(d.srv, d)
	csi.RegisterControllerServer(d.srv, d)
	csi.RegisterNodeServer(d.srv, d)

	klog.Infof("RequestID: %s, Listening for connections on address: %#v", requestID, listener.Addr())
	return d.srv.Serve(listener)
}

// Stop stops the driver gracefully
func (d *Driver) Stop() {
	klog.Infof("Stopping driver...")
	d.nodeMu.Lock()
	d.stopped = true
	node := d.nodeServer
	d.nodeMu.Unlock()
	if d.srv != nil {
		d.srv.GracefulStop()
	}
	if stopper, ok := node.(interface{ Stop() }); ok {
		stopper.Stop()
	}
	klog.Infof("Driver stopped")
}

func ParseEndpoint(endpoint string) (string, string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", "", fmt.Errorf("could not parse endpoint: %v", err)
	}

	addr := path.Join(u.Host, filepath.FromSlash(u.Path))

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "tcp":
	case "unix":
		addr = path.Join("/", addr)
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return "", "", fmt.Errorf("could not remove unix domain socket %q: %v", addr, err)
		}
	default:
		return "", "", fmt.Errorf("unsupported protocol: %s", scheme)
	}

	return scheme, addr, nil
}
