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
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestControllerOnlyMountModeSkipsNodeService(t *testing.T) {
	t.Setenv("MOUNT_MODE", "none")

	drv := NewDriver("unix:///tmp/csi-test.sock", "node-1")
	if _, ok := drv.nodeServer.(controllerOnlyNodeServer); !ok {
		t.Fatalf("node server = %T, want controllerOnlyNodeServer", drv.nodeServer)
	}
	_, err := drv.NodeGetInfo(context.Background(), &csipb.NodeGetInfoRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("NodeGetInfo error code = %v, want Unimplemented (err=%v)", status.Code(err), err)
	}
}
