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

package omb_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	clauseRegex      = regexp.MustCompile(`\b(?:SEM|PROTO)-[A-Z]+-[0-9]+\b`)
	testCommentRegex = regexp.MustCompile(`(?m)((?:^[ \t]*//.*\n)+)[ \t]*func Test`)
)

func resolveRepoFile(t *testing.T, rel string) string {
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
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("cannot locate repo file %s", rel)
		}
		dir = parent
	}
}

// Verifies every normative SEM-* and PROTO-* clause in driver-protocol.md and
// driver-protocol-semantics.md is cited directly above a Test* function in sdk/go.
func TestEveryDefinedClauseIsCitedByGoTests(t *testing.T) {
	defined := make(map[string]struct{})
	for _, doc := range []string{
		filepath.Join("docs", "reference", "driver-protocol.md"),
		filepath.Join("docs", "reference", "driver-protocol-semantics.md"),
	} {
		raw, err := os.ReadFile(resolveRepoFile(t, doc))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range clauseRegex.FindAllString(string(raw), -1) {
			defined[m] = struct{}{}
		}
	}
	if len(defined) == 0 {
		t.Fatal("no clauses found in reference docs")
	}

	cited := make(map[string][]string)
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, "_test.go") || filepath.Base(path) == "clause_coverage_test.go" {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		content := strings.ReplaceAll(string(raw), "\r\n", "\n")
		for _, match := range testCommentRegex.FindAllStringSubmatch(content, -1) {
			for _, id := range clauseRegex.FindAllString(match[1], -1) {
				cited[id] = append(cited[id], path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	var uncovered []string
	for id := range defined {
		if len(cited[id]) == 0 {
			uncovered = append(uncovered, id)
		}
	}
	slices.Sort(uncovered)
	if len(uncovered) > 0 {
		t.Fatalf("clauses not cited by any Go test: %v", uncovered)
	}

	var unknown []string
	for id := range cited {
		if _, ok := defined[id]; !ok {
			unknown = append(unknown, id)
		}
	}
	slices.Sort(unknown)
	if len(unknown) > 0 {
		t.Fatalf("unknown clause IDs cited in Go tests: %v", unknown)
	}
}
