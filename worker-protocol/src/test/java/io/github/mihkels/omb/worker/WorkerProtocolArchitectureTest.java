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
package io.github.mihkels.omb.worker;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.junit.ArchTests;
import com.tngtech.archunit.lang.ArchRule;
import io.github.mihkels.omb.arch.CommonArchitectureRules;

/** Module-boundary and layering rules for {@code worker-protocol}. */
@AnalyzeClasses(
        packages = "io.github.mihkels.omb",
        importOptions = {
            ImportOption.DoNotIncludeTests.class,
            CommonArchitectureRules.DoNotIncludeArchRules.class
        })
class WorkerProtocolArchitectureTest {

    private static final String ROOT_PACKAGE = "io.github.mihkels.omb";
    private static final String DRIVER_API_PACKAGE = ROOT_PACKAGE + ".driver";
    private static final String PLUGIN_PACKAGE = ROOT_PACKAGE + ".plugin";
    private static final String METRICS_PACKAGE = ROOT_PACKAGE + ".metrics";
    private static final String UTILS_PACKAGE = ROOT_PACKAGE + ".utils";
    private static final String DISTRIBUTOR_PACKAGE = UTILS_PACKAGE + ".distributor";
    private static final String PAYLOAD_PACKAGE = UTILS_PACKAGE + ".payload";
    private static final String WORKER_PACKAGE = ROOT_PACKAGE + ".worker";
    private static final String COMMANDS_PACKAGE = WORKER_PACKAGE + ".commands";
    private static final String JACKSON_PACKAGE = WORKER_PACKAGE + ".jackson";

    @ArchTest
    static final ArchRule WORKER_PROTOCOL_RESIDES_IN_PROTOCOL_PACKAGES =
            classes()
                    .should()
                    .resideInAnyPackage(
                            WORKER_PACKAGE,
                            COMMANDS_PACKAGE + "..",
                            JACKSON_PACKAGE + "..",
                            UTILS_PACKAGE,
                            DISTRIBUTOR_PACKAGE + "..",
                            PAYLOAD_PACKAGE + "..")
                    .because(
                            "worker-protocol contains only protocol contracts, wire DTOs, Jackson codecs,"
                                    + " and shared worker/SDK utilities");

    @ArchTest
    static final ArchRule WORKER_PROTOCOL_DOES_NOT_DEPEND_ON_SDK_OR_FRAMEWORK =
            noClasses()
                    .should()
                    .dependOnClassesThat(
                            resideInAPackage(DRIVER_API_PACKAGE + "..")
                                    .or(resideInAPackage(PLUGIN_PACKAGE + ".."))
                                    .or(resideInAPackage(METRICS_PACKAGE + ".."))
                                    .or(resideInAPackage(ROOT_PACKAGE)))
                    .because("worker-protocol must not depend on sdk-java or benchmark-framework");

    @ArchTest
    static final ArchRule WORKER_PROTOCOL_DEPENDS_ONLY_ON_ALLOWED_LIBRARIES =
            classes()
                    .should()
                    .onlyDependOnClassesThat()
                    .resideInAnyPackage(
                            "java..",
                            "com.sun.management..",
                            WORKER_PACKAGE,
                            COMMANDS_PACKAGE + "..",
                            JACKSON_PACKAGE + "..",
                            UTILS_PACKAGE,
                            DISTRIBUTOR_PACKAGE + "..",
                            PAYLOAD_PACKAGE + "..",
                            "com.fasterxml.jackson.annotation..",
                            "tools.jackson..",
                            "org.HdrHistogram..",
                            "io.micrometer.core.instrument..",
                            "org.slf4j..",
                            "org.jspecify.annotations..")
                    .because(
                            "worker-protocol is a standalone wire and shared-utility layer for the"
                                    + " supervisor and SDKs, so it must stay free of framework, HTTP, and"
                                    + " driver dependencies");

    @ArchTest
    static final ArchRule WORKER_COMMANDS_DO_NOT_DEPEND_ON_JACKSON_MAPPERS =
            noClasses()
                    .that()
                    .resideInAPackage(COMMANDS_PACKAGE + "..")
                    .should()
                    .dependOnClassesThat()
                    .resideInAnyPackage(JACKSON_PACKAGE + "..", "tools.jackson..")
                    .because("wire DTOs must not depend on Jackson ObjectMapper wiring");

    @ArchTest
    static final ArchRule LEAF_WIRE_TYPES_DO_NOT_DEPEND_ON_COMMANDS_OR_JACKSON =
            noClasses()
                    .that()
                    .resideInAnyPackage(DISTRIBUTOR_PACKAGE + "..", PAYLOAD_PACKAGE + "..")
                    .should()
                    .dependOnClassesThat()
                    .resideInAnyPackage(COMMANDS_PACKAGE + "..", JACKSON_PACKAGE + "..")
                    .because("wire config types are leaf dependencies of worker.commands");

    @ArchTest
    static final ArchRule WORKER_PROTOCOL_HAS_NO_PACKAGE_CYCLES =
            slices().matching("io.github.mihkels.(**)").should().beFreeOfCycles();

    @ArchTest static final ArchTests COMMON_RULES = ArchTests.in(CommonArchitectureRules.class);

    @ArchTest
    static final ArchRule NO_GUAVA_OR_APACHE_COMMONS =
            CommonArchitectureRules.NO_GUAVA_OR_APACHE_COMMONS;

    @ArchTest
    static final ArchRule NO_CONSOLE_OR_PROCESS_EXIT =
            CommonArchitectureRules.noConsoleOrProcessExit();
}
