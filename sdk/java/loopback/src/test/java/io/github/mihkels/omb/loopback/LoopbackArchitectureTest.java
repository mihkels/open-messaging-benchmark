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
package io.github.mihkels.omb.loopback;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.lang.ArchRule;
import io.github.mihkels.omb.arch.CommonArchitectureRules;
import io.github.mihkels.omb.arch.DriverArchitectureRules;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

class LoopbackArchitectureTest {
    private static final ArchRule NO_FRAMEWORK_DEPENDENCY =
            noClasses()
                    .should()
                    .dependOnClassesThat(
                            resideInAPackage("io.github.mihkels.omb..")
                                    .and(not(resideInAPackage("io.github.mihkels.omb.driver..")))
                                    .and(not(resideInAPackage("io.github.mihkels.omb.loopback.."))))
                    .because(
                            "loopback driver runs in an isolated process and may depend only on"
                                    + " sdk-java driver SPI, never on framework, worker, plugin,"
                                    + " utils, metrics, or tool classes");

    @TestFactory
    Stream<DynamicTest> loopbackModuleSatisfiesDriverAndCommonInvariants() {
        JavaClasses classes = DriverArchitectureRules.importDriverModule(LoopbackBenchmarkDriver.class);
        return Stream.of(
                DynamicTest.dynamicTest(
                        "NO_FRAMEWORK_DEPENDENCY", () -> NO_FRAMEWORK_DEPENDENCY.check(classes)),
                DynamicTest.dynamicTest(
                        "BENCHMARK_DRIVERS_SATISFY_SPI_CONTRACT",
                        () -> DriverArchitectureRules.BENCHMARK_DRIVERS_SATISFY_SPI_CONTRACT.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_PROMETHEUS_TYPES",
                        () -> DriverArchitectureRules.NO_PROMETHEUS_TYPES.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_DIRECT_YAML_MAPPER",
                        () -> DriverArchitectureRules.NO_DIRECT_YAML_MAPPER.check(classes)),
                DynamicTest.dynamicTest(
                        "BENCHMARK_DRIVERS_USE_DRIVER_CONFIGS",
                        () -> DriverArchitectureRules.BENCHMARK_DRIVERS_USE_DRIVER_CONFIGS.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_PROCESS_EXECUTION",
                        () -> DriverArchitectureRules.NO_PROCESS_EXECUTION.check(classes)),
                DynamicTest.dynamicTest(
                        "EVERY_PRODUCTION_PACKAGE_IS_NULL_MARKED",
                        () -> CommonArchitectureRules.EVERY_PRODUCTION_PACKAGE_IS_NULL_MARKED.check(classes)),
                DynamicTest.dynamicTest(
                        "SLF4J_LOGGING_ONLY", () -> CommonArchitectureRules.SLF4J_LOGGING_ONLY.check(classes)),
                DynamicTest.dynamicTest(
                        "JACKSON_3_ONLY", () -> CommonArchitectureRules.JACKSON_3_ONLY.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_TEST_LIBRARIES_IN_PRODUCTION_CODE",
                        () -> CommonArchitectureRules.NO_TEST_LIBRARIES_IN_PRODUCTION_CODE.check(classes)),
                DynamicTest.dynamicTest(
                        "LOGGERS_SHOULD_BE_PRIVATE_STATIC_FINAL",
                        () -> CommonArchitectureRules.LOGGERS_SHOULD_BE_PRIVATE_STATIC_FINAL.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_GUAVA_OR_APACHE_COMMONS",
                        () -> CommonArchitectureRules.NO_GUAVA_OR_APACHE_COMMONS.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_CONSOLE_OR_PROCESS_EXIT",
                        () -> CommonArchitectureRules.noConsoleOrProcessExit().check(classes)));
    }
}
