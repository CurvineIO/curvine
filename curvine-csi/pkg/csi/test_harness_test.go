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
	"errors"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func newTestK8sClient() *K8sClient {
	return &K8sClient{
		clientset:  fake.NewSimpleClientset(),
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
}

func injectSecretUpdateFailure(t *testing.T, ms *MountState) *atomic.Bool {
	t.Helper()
	clientset, ok := ms.client.clientset.(*fake.Clientset)
	if !ok {
		t.Fatal("expected fake clientset")
	}
	var fail atomic.Bool
	clientset.PrependReactor("update", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		if fail.Swap(false) {
			return true, nil, errors.New("injected secret update failure")
		}
		return false, nil, nil
	})
	return &fail
}

func newSeamFuseManager(ms *MountState) *FuseManager {
	return &FuseManager{
		mountState:           ms,
		processes:            make(map[string]*FuseProcess),
		mountedInTable:       func(string) (bool, error) { return false, nil },
		lazyUnmount:          func(string) error { return nil },
		processAliveFn:       func(int) bool { return false },
		listFuseProcsFn:      func(string) []fuseProcInfo { return nil },
		killPIDFn:            func(int) error { return nil },
		reapUnmanagedFn:      func(int) {},
		probeMountRootFn:     func(string) error { return nil },
		mountIdentityFn:      func(string) (string, error) { return "", nil },
		exitReconcileTimeout: 0,
	}
}
