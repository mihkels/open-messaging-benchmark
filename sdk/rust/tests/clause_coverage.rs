/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Verifies that `sdk/rust` tests cite every `PROTO-*` and `SEM-*` clause defined in
//! `docs/reference/driver-protocol.md` and `docs/reference/driver-protocol-semantics.md`.

use std::collections::BTreeSet;
use std::path::Path;

const CANONICAL_CLAUSES: &[&str] = &[
    "PROTO-LAUNCH-01",
    "PROTO-LAUNCH-02",
    "PROTO-LAUNCH-03",
    "PROTO-LAUNCH-04",
    "PROTO-LAUNCH-05",
    "PROTO-LAUNCH-06",
    "PROTO-HTTP-01",
    "PROTO-HTTP-02",
    "PROTO-HTTP-03",
    "PROTO-HTTP-04",
    "PROTO-HTTP-05",
    "PROTO-HTTP-06",
    "SEM-RATE-01",
    "SEM-RATE-02",
    "SEM-RATE-03",
    "SEM-RATE-04",
    "SEM-RATE-05",
    "SEM-RATE-06",
    "SEM-RATE-07",
    "SEM-LAT-01",
    "SEM-LAT-02",
    "SEM-LAT-03",
    "SEM-LAT-04",
    "SEM-LAT-05",
    "SEM-LAT-06",
    "SEM-LAT-07",
    "SEM-LAT-08",
    "SEM-LAT-09",
    "SEM-LAT-10",
    "SEM-LAT-11",
    "SEM-VER-01",
    "SEM-VER-02",
    "SEM-VER-03",
    "SEM-VER-04",
    "SEM-VER-05",
    "SEM-VER-06",
    "SEM-VER-07",
    "SEM-VER-08",
    "SEM-MSG-01",
    "SEM-MSG-02",
    "SEM-MSG-03",
    "SEM-MSG-04",
    "SEM-MSG-05",
    "SEM-MSG-06",
    "SEM-MSG-07",
    "SEM-MSG-08",
    "SEM-MSG-09",
    "SEM-STAT-01",
    "SEM-STAT-02",
    "SEM-STAT-03",
    "SEM-STAT-04",
    "SEM-STAT-05",
    "SEM-STAT-06",
    "SEM-ERR-01",
    "SEM-ERR-02",
    "SEM-ERR-03",
    "SEM-ERR-04",
    "SEM-ERR-05",
    "SEM-ERR-06",
];

fn extract_clauses(text: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'P' && bytes[i] != b'S' {
            i += 1;
            continue;
        }
        let rest = &text[i..];
        let prefix = if rest.starts_with("PROTO-") {
            Some("PROTO-")
        } else if rest.starts_with("SEM-") {
            Some("SEM-")
        } else {
            None
        };
        if let Some(pfx) = prefix {
            let mut end = pfx.len();
            while end < rest.len() && rest.as_bytes()[end].is_ascii_uppercase() {
                end += 1;
            }
            if end > pfx.len() && end < rest.len() && rest.as_bytes()[end] == b'-' {
                end += 1;
                let digits_start = end;
                while end < rest.len() && rest.as_bytes()[end].is_ascii_digit() {
                    end += 1;
                }
                if end > digits_start
                    && (end == rest.len() || !rest.as_bytes()[end].is_ascii_alphanumeric())
                    && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
                {
                    found.insert(rest[..end].to_owned());
                    i += end;
                    continue;
                }
            }
        }
        i += 1;
    }
    found
}

fn collect_rust_test_sources(dir: &Path, out: &mut String) {
    for entry in std::fs::read_dir(dir).expect("read tests dir") {
        let path = entry.expect("dir entry").path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let file_name = path.file_name().unwrap().to_str().unwrap();
            if file_name != "clause_coverage.rs" {
                out.push_str(&std::fs::read_to_string(&path).expect("read test file"));
                out.push('\n');
            }
        }
    }
}

#[test]
fn sdk_rust_tests_cite_every_proto_and_sem_clause() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut expected: BTreeSet<String> = CANONICAL_CLAUSES.iter().map(|s| (*s).to_owned()).collect();

    // Cross-check against the normative reference markdown docs when checked out in the repo.
    for rel in ["../../docs/reference/driver-protocol.md", "../../docs/reference/driver-protocol-semantics.md"] {
        let doc_path = manifest_dir.join(rel);
        if doc_path.exists() {
            let content = std::fs::read_to_string(&doc_path).expect("read doc");
            let doc_clauses = extract_clauses(&content);
            assert!(!doc_clauses.is_empty(), "expected clauses in {}", doc_path.display());
            expected.extend(doc_clauses);
        }
    }

    let mut test_corpus = String::new();
    collect_rust_test_sources(&manifest_dir.join("tests"), &mut test_corpus);
    let cited = extract_clauses(&test_corpus);

    let missing: Vec<String> = expected.difference(&cited).cloned().collect();
    assert!(missing.is_empty(), "uncovered protocol/semantics clauses in sdk/rust/tests/: {missing:?}");
}
