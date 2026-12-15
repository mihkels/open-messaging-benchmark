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

// Find returns the path of rel, relative to the repository root, searching upward from the working
// directory. Inside the repository checkout a missing file fails the test. Outside it, as in the
// module cache when a consumer runs go test all, the file is not shipped and the test is skipped.
func Find(t *testing.T, rel string) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		candidate := filepath.Join(dir, rel)
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
		if _, err := os.Stat(filepath.Join(dir, "sdk", "go", "go.mod")); err == nil {
			t.Fatalf("cannot locate repository file %s", rel)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Skipf("repository file %s is not available outside the repository checkout", rel)
		}
		dir = parent
	}
}
