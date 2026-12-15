// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package repofile locates repository files that tests share with the other SDKs.
package repofile

import (
	"os"
	"path/filepath"
	"testing"
)

// Find returns the path of rel, relative to the repository root: two levels above the nearest
// go.mod when that module sits at sdk/go of a checkout whose root has .git. A missing file there
// fails the test. Any other layout, such as a standalone sdk/go copy or the module cache
// (sdk/go@vX.Y.Z) when a consumer runs go test all, lacks the file or its executable bits, so the
// test is skipped.
func Find(t *testing.T, rel string) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("cannot locate go.mod")
		}
		dir = parent
	}
	root := filepath.Dir(filepath.Dir(dir))
	// .git (a directory, or a file in a linked worktree) marks a checkout, not a copy at some sdk/go.
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil ||
		filepath.Base(dir) != "go" || filepath.Base(filepath.Dir(dir)) != "sdk" {
		t.Skipf("repository file %s is not available outside the repository checkout", rel)
	}
	candidate := filepath.Join(root, rel)
	if _, err := os.Stat(candidate); err != nil {
		t.Fatalf("cannot locate repository file %s: %v", rel, err)
	}
	return candidate
}
