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
package io.github.mihkels.omb;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.core.importer.Location;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.junit.ArchTests;
import com.tngtech.archunit.lang.ArchRule;
import io.github.mihkels.omb.arch.CommonArchitectureRules;

/**
 * Module-boundary and layering rules for {@code sdk-java}.
 *
 * <p>{@code sdk-java} holds the driver SPI ({@code io.github.mihkels.omb.driver}) and the child
 * worker runtime ({@code io.github.mihkels.omb.worker}, {@code io.github.mihkels.omb.utils}), with
 * zero dependency on {@code benchmark-framework}, Javalin, Jetty, AsyncHttpClient, or Netty.
 */
@AnalyzeClasses(
        packages = "io.github.mihkels.omb",
        importOptions = {
            ImportOption.DoNotIncludeTests.class,
            CommonArchitectureRules.DoNotIncludeArchRules.class,
            JavaSdkArchitectureTest.DoNotIncludeShaded.class
        })
class JavaSdkArchitectureTest {

    static final class DoNotIncludeShaded implements ImportOption {
        @Override
        public boolean includes(Location location) {
            return !location.contains("/metrics/otlp/shaded/");
        }
    }

    private static final String ROOT_PACKAGE = "io.github.mihkels.omb";
    private static final String DRIVER_PACKAGE = ROOT_PACKAGE + ".driver";
    private static final String PLUGIN_PACKAGE = ROOT_PACKAGE + ".plugin";
    private static final String UTILS_PACKAGE = ROOT_PACKAGE + ".utils";
    private static final String WORKER_PACKAGE = ROOT_PACKAGE + ".worker";

    @ArchTest
    static final ArchRule SDK_DOES_NOT_DEPEND_ON_FRAMEWORK_OR_PLUGINS =
            noClasses()
                    .should()
                    .dependOnClassesThat(
                            resideInAPackage(ROOT_PACKAGE).or(resideInAPackage(PLUGIN_PACKAGE + "..")))
                    .because("sdk-java must never depend on benchmark-framework or plugin discovery");

    @ArchTest
    static final ArchRule SDK_DOES_NOT_DEPEND_ON_SUPERVISOR_OR_CLIENT_HTTP_STACKS =
            noClasses()
                    .should()
                    .dependOnClassesThat()
                    .resideInAnyPackage(
                            "io.javalin..",
                            "org.eclipse.jetty..",
                            "org.asynchttpclient..",
                            "io.netty..",
                            "com.networknt..",
                            "com.github.luben.zstd..",
                            "com.beust.jcommander..")
                    .because(
                            "sdk-java uses only the JDK loopback HTTP server and must not pull"
                                    + " supervisor or coordinator libraries into driver processes");

    @ArchTest
    static final ArchRule DRIVER_SPI_DOES_NOT_DEPEND_ON_WORKER_OR_METRICS_PACKAGES =
            noClasses()
                    .that()
                    .resideInAPackage(DRIVER_PACKAGE + "..")
                    .should()
                    .dependOnClassesThat()
                    .resideInAnyPackage(WORKER_PACKAGE + "..", ROOT_PACKAGE + ".metrics..")
                    .because("the driver SPI must not depend on worker internals or OTLP export");

    @ArchTest
    static final ArchRule SDK_HAS_NO_PACKAGE_CYCLES =
            slices().matching("io.github.mihkels.(**)").should().beFreeOfCycles();

    @ArchTest
    static final ArchRule SDK_RESIDES_IN_OWN_PACKAGES =
            classes()
                    .should()
                    .resideInAnyPackage(
                            DRIVER_PACKAGE,
                            WORKER_PACKAGE + "..",
                            UTILS_PACKAGE + "..",
                            ROOT_PACKAGE + ".metrics..")
                    .because("sdk-java classes must stay within driver, worker, and utils packages");

    @ArchTest static final ArchTests COMMON_RULES = ArchTests.in(CommonArchitectureRules.class);

    @ArchTest
    static final ArchRule NO_GUAVA_OR_APACHE_COMMONS =
            CommonArchitectureRules.NO_GUAVA_OR_APACHE_COMMONS;

    @ArchTest
    static final ArchRule NO_CONSOLE_OR_PROCESS_EXIT_OUTSIDE_DRIVER_MAIN =
            CommonArchitectureRules.noConsoleOrProcessExitOutside(
                    "io.github.mihkels.omb.worker.DriverProcessMain");
}
