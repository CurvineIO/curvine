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
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog"
)

// K8sClient wraps Kubernetes client for Secret operations
type K8sClient struct {
	clientset      kubernetes.Interface
	watchClientset kubernetes.Interface
	namespace      string
	nodeName       string
	secretName     string
}

// NewK8sClient creates a new Kubernetes client
func NewK8sClient(namespace, nodeName string) (*K8sClient, error) {
	var config *rest.Config
	var err error

	// Try in-cluster config first
	config, err = rest.InClusterConfig()
	if err != nil {
		// Fallback to kubeconfig file
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			kubeconfig = filepath.Join(os.Getenv("HOME"), ".kube", "config")
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create k8s config: %v", err)
		}
	}

	requestConfig, watchConfig := splitK8sConfigs(config)
	clientset, err := kubernetes.NewForConfig(requestConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s clientset: %v", err)
	}

	watchClientset, err := kubernetes.NewForConfig(watchConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s watch clientset: %v", err)
	}

	secretName := fmt.Sprintf("curvine-csi-mount-%s", nodeName)

	client := &K8sClient{
		clientset:      clientset,
		watchClientset: watchClientset,
		namespace:      namespace,
		nodeName:       nodeName,
		secretName:     secretName,
	}

	klog.Infof("Initialized K8s client: namespace=%s, nodeName=%s, secretName=%s", namespace, nodeName, secretName)
	return client, nil
}

func applyK8sRequestTimeout(config *rest.Config) {
	if config.Timeout == 0 {
		config.Timeout = defaultK8sRequestTimeout
	}
}

// splitK8sConfigs gives request clients a default response bound while leaving
// the informer/watch client without that default, since a watch stream
// legitimately stays open longer than a single request. Explicit timeouts are
// preserved on both configs.
func splitK8sConfigs(config *rest.Config) (*rest.Config, *rest.Config) {
	requestConfig := rest.CopyConfig(config)
	watchConfig := rest.CopyConfig(config)
	applyK8sRequestTimeout(requestConfig)
	return requestConfig, watchConfig
}

func (c *K8sClient) watchClient() kubernetes.Interface {
	if c.watchClientset != nil {
		return c.watchClientset
	}
	return c.clientset
}

// GetSecret retrieves the mount state Secret
func (c *K8sClient) GetSecret(ctx context.Context) (*corev1.Secret, error) {
	secret, err := c.clientset.CoreV1().Secrets(c.namespace).Get(ctx, c.secretName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return secret, nil
}

// CreateSecret creates the mount state Secret. It is only used when a read
// reported NotFound; callers treat AlreadyExists as a raced creation and retry
// the read-modify-write cycle. Updating here with a freshly built object would
// drop the resourceVersion and every other key.
func (c *K8sClient) CreateSecret(ctx context.Context, data map[string]string) error {
	_, err := c.createSecretWithRV(ctx, data)
	return err
}

func (c *K8sClient) createSecretWithRV(ctx context.Context, data map[string]string) (string, error) {
	secretData := make(map[string][]byte)
	for k, v := range data {
		secretData[k] = []byte(v)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      c.secretName,
			Namespace: c.namespace,
			Labels: map[string]string{
				"app":                  "curvine-csi",
				"component":            "node",
				"curvine.io/node-name": c.nodeName,
			},
		},
		Data: secretData,
	}

	created, err := c.clientset.CoreV1().Secrets(c.namespace).Create(ctx, secret, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return "", err
		}
		return "", fmt.Errorf("failed to create secret: %w", err)
	}
	klog.V(5).Infof("Created Secret: %s/%s", c.namespace, c.secretName)
	return created.ResourceVersion, nil
}

// DeleteSecret deletes the mount state Secret
func (c *K8sClient) DeleteSecret(ctx context.Context) error {
	err := c.clientset.CoreV1().Secrets(c.namespace).Delete(ctx, c.secretName, metav1.DeleteOptions{})
	if err != nil {
		return fmt.Errorf("failed to delete secret: %v", err)
	}
	klog.V(5).Infof("Deleted Secret: %s/%s", c.namespace, c.secretName)
	return nil
}

// GetSecretData retrieves data from Secret
func (c *K8sClient) GetSecretData(ctx context.Context, key string) (string, error) {
	secret, err := c.GetSecret(ctx)
	if err != nil {
		return "", err
	}

	if data, ok := secret.Data[key]; ok {
		return string(data), nil
	}

	return "", fmt.Errorf("key %s not found in secret", key)
}

const (
	defaultK8sRequestTimeout = 30 * time.Second
	maxSecretUpdateAttempts  = 5
)

// SecretDataMutator computes the next value of one Secret key from the latest
// value observed on each read-modify-write attempt. exists reports whether the
// key was present in the Secret; current is nil when it was absent.
type SecretDataMutator func(current []byte, exists bool) (next []byte, changed bool, err error)

// UpdateSecretData updates a specific key in Secret. The node shares one
// Secret across every mount, so concurrent Get+Update calls can lose on a
// resourceVersion conflict; retry those with a fresh read.
func (c *K8sClient) UpdateSecretData(ctx context.Context, key, value string) error {
	_, err := c.updateSecretDataWithRV(ctx, key, value)
	return err
}

func (c *K8sClient) updateSecretDataWithRV(ctx context.Context, key, value string) (string, error) {
	return c.mutateSecretDataWithRV(ctx, key, func([]byte, bool) ([]byte, bool, error) {
		return []byte(value), true, nil
	})
}

// MutateSecretData applies mutate to the latest value of key and retries on
// conflicts or raced Secret creation. Callers that merge concurrent state must
// use this instead of retrying a serialized snapshot, otherwise a retry would
// overwrite ownership written by another instance between attempts.
func (c *K8sClient) MutateSecretData(ctx context.Context, key string, mutate SecretDataMutator) error {
	_, err := c.mutateSecretDataWithRV(ctx, key, mutate)
	return err
}

func (c *K8sClient) mutateSecretDataWithRV(ctx context.Context, key string, mutate SecretDataMutator) (string, error) {
	var lastConflict error
	for attempt := 1; attempt <= maxSecretUpdateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		klog.Infof("Getting Secret %s/%s", c.namespace, c.secretName)
		secret, err := c.GetSecret(ctx)
		if err != nil {
			if apierrors.IsNotFound(err) {
				// Secret doesn't exist; create it with this data. Another writer
				// (a surge peer) may win the create, in which case retry the
				// read-modify-write cycle instead of failing the mount.
				next, changed, mutateErr := mutate(nil, false)
				if mutateErr != nil {
					return "", mutateErr
				}
				if !changed {
					return "", nil
				}
				klog.Infof("Secret %s/%s not found, creating it", c.namespace, c.secretName)
				rv, createErr := c.createSecretWithRV(ctx, map[string]string{key: string(next)})
				if createErr == nil {
					return rv, nil
				}
				if apierrors.IsAlreadyExists(createErr) {
					lastConflict = createErr
					klog.Warningf("Secret %s/%s was created concurrently, retrying", c.namespace, c.secretName)
					continue
				}
				return "", fmt.Errorf("failed to create secret: %w", createErr)
			}
			return "", fmt.Errorf("failed to get secret: %v", err)
		}

		var current []byte
		keyExists := false
		if secret.Data != nil {
			if raw, ok := secret.Data[key]; ok {
				keyExists = true
				current = append([]byte(nil), raw...)
			}
		}
		next, changed, mutateErr := mutate(current, keyExists)
		if mutateErr != nil {
			return "", mutateErr
		}
		if !changed {
			return secret.ResourceVersion, nil
		}
		if secret.Data == nil {
			secret.Data = make(map[string][]byte)
		}
		secret.Data[key] = next

		klog.Infof("Updating Secret %s/%s", c.namespace, c.secretName)
		updated, err := c.clientset.CoreV1().Secrets(c.namespace).Update(ctx, secret, metav1.UpdateOptions{})
		if err == nil {
			klog.Infof("Secret %s/%s updated successfully", c.namespace, c.secretName)
			return updated.ResourceVersion, nil
		}
		if apierrors.IsConflict(err) {
			lastConflict = err
			klog.Warningf("Secret %s/%s update conflict (attempt %d/%d), retrying: %v",
				c.namespace, c.secretName, attempt, maxSecretUpdateAttempts, err)
			continue
		}
		klog.Errorf("Failed to update secret data: %v", err)
		return "", fmt.Errorf("failed to update secret data: %v", err)
	}

	klog.Errorf("Failed to update secret data after %d attempts: %v", maxSecretUpdateAttempts, lastConflict)
	return "", fmt.Errorf("failed to update secret data after %d attempts: %v", maxSecretUpdateAttempts, lastConflict)
}

// DecodeBase64Data decodes base64 encoded data from Secret
func DecodeBase64Data(encoded string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(encoded)
}

// EncodeBase64Data encodes data to base64 for Secret storage
func EncodeBase64Data(data []byte) string {
	return base64.StdEncoding.EncodeToString(data)
}
