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

# Java 27 image used by the regression suite for the coordinator and both benchmark workers.
# The build context only contains the distribution tarball produced by the `package` module.
FROM amazoncorretto:27-al2023-headless@sha256:deee8795467374b955aaf04e2c6478f26ca90f7e65951cf12f357bb416a044fd

# Keep the user and tools in a layer independent of the distribution.
RUN dnf install -y --setopt=install_weak_deps=False shadow-utils tar gzip \
    && dnf clean all \
    && rm -rf /var/cache/dnf \
    && groupadd --system --gid 10001 omb \
    && useradd --system --uid 10001 --gid omb --home-dir /tmp --shell /usr/sbin/nologin omb \
    && mkdir /benchmark && chown 10001:10001 /benchmark

# Extract once as the worker user. Moving and recursively chowning a distribution
# from an earlier layer would copy every driver bundle into the image a second time.
USER 10001
ENV HOME=/tmp
WORKDIR /benchmark
RUN --mount=type=bind,source=openmessaging-benchmark-bin.tar.gz,target=/tmp/dist.tar.gz \
    tar -xzf /tmp/dist.tar.gz --strip-components=1 && mkdir -p drivers/driver-jms/ext
ENV OMB_HOME=/benchmark
CMD ["bin/benchmark-worker", "-p", "8080", "-sp", "8081"]
