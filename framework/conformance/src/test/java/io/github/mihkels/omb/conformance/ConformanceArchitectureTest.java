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

import static com.tngtech.archunit.core.domain.JavaAccess.Predicates.target;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo;
import static com.tngtech.archunit.core.domain.properties.HasName.Predicates.name;
import static com.tngtech.archunit.core.domain.properties.HasOwner.Predicates.With.owner;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import io.github.mihkels.omb.arch.CommonArchitectureRules;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

class ConformanceArchitectureTest {
    private static JavaClasses importConformanceClasses() {
        var codeSource =
                Objects.requireNonNull(ConformanceKit.class.getProtectionDomain().getCodeSource());
        try {
            Path classesDir = Path.of(codeSource.getLocation().toURI());
            return new ClassFileImporter()
                    .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                    .importPath(classesDir);
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    @TestFactory
    Stream<DynamicTest> conformanceModuleSatisfiesArchitectureInvariants() {
        JavaClasses classes = importConformanceClasses();
        ArchRule noSdkJava =
                noClasses()
                        .should()
                        .dependOnClassesThat()
                        .resideInAPackage("io.github.mihkels.omb.driver..")
                        .because("conformance runs drivers only as isolated descriptor v2 child processes");
        DescribedPredicate<JavaClass> notDriverChildProcess =
                new DescribedPredicate<>("not DriverChildProcess") {
                    @Override
                    public boolean test(JavaClass javaClass) {
                        return !javaClass.getFullName().equals(DriverChildProcess.class.getName())
                                && !javaClass.getFullName().startsWith(DriverChildProcess.class.getName() + "$");
                    }
                };
        ArchRule processExecutionConfined =
                noClasses()
                        .that(notDriverChildProcess)
                        .should()
                        .dependOnClassesThat()
                        .haveFullyQualifiedName(ProcessBuilder.class.getName())
                        .orShould()
                        .callMethodWhere(target(owner(assignableTo(Runtime.class))).and(target(name("exec"))))
                        .because("subprocess spawning is confined to DriverChildProcess");

        return Stream.of(
                DynamicTest.dynamicTest("NO_SDK_JAVA", () -> noSdkJava.check(classes)),
                DynamicTest.dynamicTest(
                        "PROCESS_EXECUTION_CONFINED", () -> processExecutionConfined.check(classes)),
                DynamicTest.dynamicTest(
                        "EVERY_PRODUCTION_PACKAGE_IS_NULL_MARKED",
                        () -> CommonArchitectureRules.EVERY_PRODUCTION_PACKAGE_IS_NULL_MARKED.check(classes)),
                DynamicTest.dynamicTest(
                        "SLF4J_LOGGING_ONLY", () -> CommonArchitectureRules.SLF4J_LOGGING_ONLY.check(classes)),
                DynamicTest.dynamicTest(
                        "JACKSON_3_ONLY", () -> CommonArchitectureRules.JACKSON_3_ONLY.check(classes)),
                DynamicTest.dynamicTest(
                        "NO_CLASS_FOR_NAME",
                        () ->
                                CommonArchitectureRules.NO_CLASS_FOR_NAME_OUTSIDE_CONFIGURED_CLASSES.check(
                                        classes)),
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
                        "NO_CONSOLE_OR_EXIT_OUTSIDE_CLI",
                        () ->
                                CommonArchitectureRules.noConsoleOrProcessExitOutside(
                                                ConformanceMain.class.getName())
                                        .check(classes)));
    }
}
