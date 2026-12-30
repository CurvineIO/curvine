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
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestValidateStorageClassParamsRejectsMntPath(t *testing.T) {
	params := map[string]string{
		"master-addrs": "m1:8995",
		"fs-path":      "/data",
		"mnt-path":     "/custom/mnt",
	}

	_, err := ValidateStorageClassParams(params, "test-req")
	if err == nil {
		t.Fatal("expected error for user-provided mnt-path")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", st.Code())
	}
}

func TestValidateStorageClassParamsCollectsPassthrough(t *testing.T) {
	params := map[string]string{
		"master-addrs": "m1:8995",
		"fs-path":      "/data",
		"io-threads":   "4",
	}

	got, err := ValidateStorageClassParams(params, "test-req")
	if err != nil {
		t.Fatalf("ValidateStorageClassParams() error = %v", err)
	}
	if got.Passthrough["io-threads"] != "4" {
		t.Fatalf("Passthrough = %#v, want io-threads=4", got.Passthrough)
	}
	if got.MasterAddrs != "m1:8995" || got.FSPath != "/data" {
		t.Fatalf("unexpected validated params: %#v", got)
	}
}

func TestValidateStorageClassParamsRejectsFSPathWithAtSign(t *testing.T) {
	params := map[string]string{
		"master-addrs": "m1:8995",
		"fs-path":      "/bad@path",
	}

	_, err := ValidateStorageClassParams(params, "test-req")
	if err == nil {
		t.Fatal("expected error for fs-path containing @")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", st.Code())
	}
}

func TestValidateFSPathRejectsAtSign(t *testing.T) {
	if _, err := ValidateFSPath("/data@vol"); err == nil {
		t.Fatal("expected error for fs-path with @")
	}
}

func TestValidateFSPathReturnsNormalizedPath(t *testing.T) {
	got, err := ValidateFSPath("/data//sub/")
	if err != nil {
		t.Fatalf("ValidateFSPath() error = %v", err)
	}
	if got != "/data/sub" {
		t.Fatalf("ValidateFSPath() = %q, want %q", got, "/data/sub")
	}
}

func TestIsStaticVolumeID(t *testing.T) {
	if !IsStaticVolumeID("my-existing-volume") {
		t.Fatal("expected unstructured volume handle to be static")
	}
	if IsStaticVolumeID(GenerateVolumeHandle("m1:8995", "/data", "pvc-a")) {
		t.Fatal("expected structured volume handle to be dynamic")
	}
}

func TestValidateStorageClassParamsNormalizesFSPath(t *testing.T) {
	tests := []struct {
		name   string
		fsPath string
		want   string
	}{
		{name: "trailing slash", fsPath: "/data/", want: "/data"},
		{name: "redundant slashes", fsPath: "/a//b/", want: "/a/b"},
		{name: "redundant root slashes", fsPath: "///", want: "/"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ValidateStorageClassParams(map[string]string{
				"master-addrs": "m1:8995",
				"fs-path":      tc.fsPath,
			}, "test-req")
			if err != nil {
				t.Fatalf("ValidateStorageClassParams(%q) error = %v", tc.fsPath, err)
			}
			if got.FSPath != tc.want {
				t.Fatalf("ValidateStorageClassParams(%q).FSPath = %q, want %q", tc.fsPath, got.FSPath, tc.want)
			}
		})
	}
}
