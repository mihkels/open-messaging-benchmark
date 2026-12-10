# syntax=docker/dockerfile:1.27@sha256:4edf897a3ffa55b89f906fc8cc78afdb3f1834cc9c7083565e611a8a7d5fe99e
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# OpenMessaging Benchmark image. Build from the repository root:
#
#   docker buildx bake local                                   # see docker-bake.hcl
#   docker build -f docker/Dockerfile .                        # every driver
#   docker build -f docker/Dockerfile --build-arg DRIVERS=kafka,pulsar .
#
# DRIVERS is "all" or a comma-separated list from docker/drivers.txt. By default the distribution
# is built with Maven inside the image build. CI builds it once on the runner instead and passes it
# with --build-arg DIST_SOURCE=prebuilt --build-context prebuilt=<dir containing dist.tar.gz>.
# Java: latest GA (27), the same release as maven.compiler.release in pom.xml.

ARG DIST_SOURCE=builder

# Build the distribution. Checks (tests, license, formatting, static analysis) run in CI, not here.
FROM maven:3-eclipse-temurin-27@sha256:6cf6dbf7adbc1b36134edad7a1f0f0b3c1b2426f0ad9d1816e8aced6cee814c8 AS builder
WORKDIR /src
COPY . .
ARG DRIVERS=all
RUN --mount=type=cache,target=/root/.m2 \
    set -eu; \
    maven_args=$(docker/select-drivers.sh maven-args "$DRIVERS"); \
    mvn -B --no-transfer-progress -DskipTests -Dlicense.skip -Dspotless.check.skip \
        -Dcheckstyle.skip -Dspotbugs.skip -Djacoco.skip $maven_args package; \
    cp package/target/openmessaging-benchmark-*-bin.tar.gz /dist.tar.gz

FROM ${DIST_SOURCE} AS dist

# Unpack, keep only the selected drivers and make everything read-only.
FROM amazoncorretto:27-al2023-headless@sha256:4c16a430540f081e441a336db2d062169d843bedb7339a767b8707d66875a792 AS extract
COPY docker/select-drivers.sh docker/drivers.txt /tools/
COPY --from=dist /dist.tar.gz /tmp/dist.tar.gz
ARG DRIVERS=all
RUN set -eu; \
    dnf install -y --setopt=install_weak_deps=False tar gzip; \
    mkdir /benchmark; \
    tar -xzf /tmp/dist.tar.gz -C /benchmark --strip-components=1; \
    /tools/select-drivers.sh prune "$DRIVERS" /benchmark; \
    if [ -d /benchmark/drivers/driver-jms ]; then mkdir -p /benchmark/drivers/driver-jms/ext; fi; \
    chmod -R a-w,a+rX /benchmark

FROM amazoncorretto:27-al2023-headless@sha256:4c16a430540f081e441a336db2d062169d843bedb7339a767b8707d66875a792 AS runtime
ARG DRIVERS=all
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.title="OpenMessaging Benchmark" \
      org.opencontainers.image.description="Coordinator and workers of the OpenMessaging Benchmark with driver plugins" \
      org.opencontainers.image.source="https://github.com/mihkels/open-messaging-benchmark" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      io.github.mihkels.omb.drivers="${DRIVERS}"

# Upgrades OS packages so Amazon Linux security fixes apply before the pinned Corretto image is
# rebuilt. releasever=latest moves past the AL2023 release the base image locks to, where the
# fixed packages land. skip_if_unavailable=False fails the build when a repository cannot be
# fetched, so a network failure cannot silently ship an image without the upgrades. shadow-utils
# provides useradd/groupadd and procps-ng provides ps and top for interactive sessions.
RUN dnf upgrade -y --releasever=latest --setopt=skip_if_unavailable=False --setopt=install_weak_deps=False \
    && dnf install -y --releasever=latest --setopt=skip_if_unavailable=False --setopt=install_weak_deps=False \
        shadow-utils procps-ng \
    && dnf clean all \
    && rm -rf /var/cache/dnf \
    && groupadd --system --gid 10001 omb \
    && useradd --system --uid 10001 --gid omb --home-dir /tmp --shell /usr/sbin/nologin omb \
    && mkdir -p /results \
    && chown 10001:10001 /results

COPY --from=extract --chown=root:root /benchmark /benchmark

USER 10001
# Logs go to OMB_LOG_DIR and results written without --output to OMB_RESULTS_DIR, so the root file
# system can be mounted read-only with /tmp and /results as writable volumes.
ENV HOME=/tmp \
    LANG=C.UTF-8 \
    OMB_HOME=/benchmark \
    OMB_LOG_DIR=/tmp \
    OMB_RESULTS_DIR=/results \
    PATH=/benchmark/bin:${PATH} \
    JAVA_TOOL_OPTIONS="-XX:+ExitOnOutOfMemoryError -XX:+DisableAttachMechanism -Djava.io.tmpdir=/tmp -Duser.home=/tmp"
WORKDIR /benchmark
EXPOSE 8080
STOPSIGNAL SIGTERM
CMD ["/bin/bash"]
