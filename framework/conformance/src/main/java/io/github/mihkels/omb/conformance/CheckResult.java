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
package io.github.mihkels.omb.conformance;

import java.util.List;

/**
 * Result of a single conformance check.
 *
 * @param id stable check identifier
 * @param name human-readable check summary
 * @param clauses normative {@code PROTO-*} / {@code SEM-*} clause IDs covered by this check
 * @param passed whether the check passed
 * @param detail diagnostic detail when failed, or concise confirmation when passed
 */
public record CheckResult(
        String id, String name, List<String> clauses, boolean passed, String detail) {

    public CheckResult {
        clauses = List.copyOf(clauses);
    }

    /**
     * Creates a passing check result.
     *
     * @param id check identifier
     * @param name check name
     * @param clauses clause IDs covered
     * @param detail summary detail
     * @return passing result
     */
    public static CheckResult pass(String id, String name, List<String> clauses, String detail) {
        return new CheckResult(id, name, clauses, true, detail);
    }

    /**
     * Creates a failing check result.
     *
     * @param id check identifier
     * @param name check name
     * @param clauses clause IDs covered
     * @param detail failure reason
     * @return failing result
     */
    public static CheckResult fail(String id, String name, List<String> clauses, String detail) {
        return new CheckResult(id, name, clauses, false, detail);
    }
}
