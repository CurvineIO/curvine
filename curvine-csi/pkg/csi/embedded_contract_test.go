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
	"encoding/json"
	"reflect"
	"testing"

	"k8s.io/client-go/kubernetes/fake"
)

func TestEmbeddedMountSecretSchemaGolden(t *testing.T) {
	ctx := context.Background()
	clientset := fake.NewSimpleClientset()
	client := &K8sClient{
		clientset:  clientset,
		namespace:  "curvine",
		nodeName:   "node-1",
		secretName: "curvine-csi-mount-node-1",
	}
	ms := newTestMountStateFrom(t, client)

	mount := &MountInfo{
		MntPath:     "/mnt/curvine",
		FSPath:      "/data",
		MasterAddrs: "m1:8995",
		ClusterID:   "72b342c5",
		FusePID:     42,
		RefCount:    2,
		Volumes:     []string{"vol-a", "vol-b"},
	}
	if err := ms.AddMount(mount); err != nil {
		t.Fatalf("AddMount: %v", err)
	}

	secret, err := client.GetSecret(ctx)
	if err != nil {
		t.Fatalf("GetSecret: %v", err)
	}
	if secret.Name != "curvine-csi-mount-node-1" || secret.Namespace != "curvine" {
		t.Fatalf("secret identity = %s/%s", secret.Namespace, secret.Name)
	}
	wantLabels := map[string]string{
		"app":                  "curvine-csi",
		"component":            "node",
		"curvine.io/node-name": "node-1",
	}
	for key, want := range wantLabels {
		if got := secret.Labels[key]; got != want {
			t.Fatalf("secret label %s = %q, want %q", key, got, want)
		}
	}

	raw, ok := secret.Data[SecretDataKeyMounts]
	if !ok {
		t.Fatalf("secret missing key %q", SecretDataKeyMounts)
	}
	const wantJSON = `{"mounts":[{"mnt-path":"/mnt/curvine","fs-path":"/data","master-addrs":"m1:8995","cluster-id":"72b342c5","fuse-pid":42,"ref-count":2,"volumes":["vol-a","vol-b"]}]}`
	if string(raw) != wantJSON {
		t.Fatalf("mounts.json =\n%s\nwant\n%s", raw, wantJSON)
	}

	var decoded struct {
		Mounts []*MountInfo `json:"mounts"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal mounts.json: %v", err)
	}
	if len(decoded.Mounts) != 1 || !reflect.DeepEqual(decoded.Mounts[0], mount) {
		t.Fatalf("decoded mounts = %+v, want %+v", decoded.Mounts, mount)
	}

	reloaded := newTestMountStateFrom(t, client)
	got, ok := reloaded.GetMount("/mnt/curvine", "72b342c5")
	if !ok || !reflect.DeepEqual(got, mount) {
		t.Fatalf("reloaded mount = %+v (ok=%v), want %+v", got, ok, mount)
	}
}
