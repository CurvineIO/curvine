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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

func TestApplyK8sRequestTimeout(t *testing.T) {
	config := &rest.Config{}
	applyK8sRequestTimeout(config)
	if config.Timeout != defaultK8sRequestTimeout {
		t.Fatalf("default Timeout = %v, want %v", config.Timeout, defaultK8sRequestTimeout)
	}

	explicit := &rest.Config{Timeout: 5 * time.Second}
	applyK8sRequestTimeout(explicit)
	if explicit.Timeout != 5*time.Second {
		t.Fatalf("explicit Timeout = %v, want 5s preserved", explicit.Timeout)
	}
}

func TestSplitK8sConfigsKeepsWatchUnbounded(t *testing.T) {
	request, watch := splitK8sConfigs(&rest.Config{})
	if request.Timeout != defaultK8sRequestTimeout {
		t.Fatalf("request Timeout = %v, want %v", request.Timeout, defaultK8sRequestTimeout)
	}
	if watch.Timeout != 0 {
		t.Fatalf("watch Timeout = %v, want 0", watch.Timeout)
	}

	explicitRequest, explicitWatch := splitK8sConfigs(&rest.Config{Timeout: 5 * time.Second})
	if explicitRequest.Timeout != 5*time.Second || explicitWatch.Timeout != 5*time.Second {
		t.Fatalf("explicit Timeouts = (%v, %v), want 5s preserved", explicitRequest.Timeout, explicitWatch.Timeout)
	}
}

func TestK8sClientWatchClientFallsBackToClientset(t *testing.T) {
	request := fake.NewSimpleClientset()
	watch := fake.NewSimpleClientset()
	client := &K8sClient{clientset: request}
	if client.watchClient() != request {
		t.Fatal("watchClient did not fall back to clientset")
	}
	client.watchClientset = watch
	if client.watchClient() != watch {
		t.Fatal("watchClient did not use watchClientset")
	}
}

type ctxBlockingClientset struct {
	kubernetes.Interface
	core typedcorev1.CoreV1Interface
}

func (c *ctxBlockingClientset) CoreV1() typedcorev1.CoreV1Interface { return c.core }

type ctxBlockingCoreV1 struct {
	typedcorev1.CoreV1Interface
	secrets typedcorev1.SecretInterface
}

func (c *ctxBlockingCoreV1) Secrets(string) typedcorev1.SecretInterface { return c.secrets }

type ctxBlockingSecrets struct {
	typedcorev1.SecretInterface
}

func (s *ctxBlockingSecrets) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Secret, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestNewMountStateWithContextBoundsSecretLoad(t *testing.T) {
	client := &K8sClient{
		clientset: &ctxBlockingClientset{
			core: &ctxBlockingCoreV1{secrets: &ctxBlockingSecrets{}},
		},
		namespace:  "curvine",
		nodeName:   "node-ctx",
		secretName: "curvine-csi-mount-node-ctx",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := newMountStateWithContext(ctx, client)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("newMountStateWithContext error = %v, want context deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("mount state load blocked past startup context: %v", elapsed)
	}
}
