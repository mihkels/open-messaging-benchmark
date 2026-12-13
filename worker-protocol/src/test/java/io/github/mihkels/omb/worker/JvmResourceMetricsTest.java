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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sun.management.OperatingSystemMXBean;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.lang.management.GarbageCollectorMXBean;
import java.util.List;
import org.junit.jupiter.api.Test;

class JvmResourceMetricsTest {
    @Test
    void reportsResourceUnitsWithoutChangingMessageMetrics() {
        var readings = new JvmResourceMetrics();
        var snapshot = readings.snapshot();
        assertThat(snapshot).containsEntry("pid", (double) ProcessHandle.current().pid());
        assertThat(snapshot.get("heap_used_bytes")).isPositive();
        assertThat(snapshot.get("heap_committed_bytes"))
                .isGreaterThanOrEqualTo(snapshot.get("heap_used_bytes"));
        assertThat(snapshot.get("platform_threads")).isPositive();
        if (snapshot.get("cpu_seconds") != null) {
            assertThat(readings.snapshot().get("cpu_seconds"))
                    .isGreaterThanOrEqualTo(snapshot.get("cpu_seconds"));
        }
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            readings.bindTo(registry, "driver");
            readings.bindTo(registry, "supervisor");
            assertThat(registry.scrape())
                    .contains("role=\"driver\"", "role=\"supervisor\"", "omb_resource_heap_used_bytes")
                    .doesNotContain("messages_sent");
        } finally {
            registry.close();
        }
    }

    @Test
    void reportsProcessCpuAndGcPauseFilteringConcurrentCollectors() {
        assertThat(JvmResourceMetrics.gcPauseMillis()).isGreaterThanOrEqualTo(0L);
        assertThat(JvmResourceMetrics.processCpuNanos()).isGreaterThanOrEqualTo(-1L);

        var sunOs = mock(OperatingSystemMXBean.class);
        when(sunOs.getProcessCpuTime()).thenReturn(1234L);
        assertThat(JvmResourceMetrics.processCpuNanos(sunOs)).isEqualTo(1234L);

        var genericOs = mock(java.lang.management.OperatingSystemMXBean.class);
        assertThat(JvmResourceMetrics.processCpuNanos(genericOs)).isEqualTo(-1L);

        var pauseGc = mock(GarbageCollectorMXBean.class);
        when(pauseGc.getName()).thenReturn("G1 Young Generation");
        when(pauseGc.getCollectionTime()).thenReturn(15L);
        var concurrentGc = mock(GarbageCollectorMXBean.class);
        when(concurrentGc.getName()).thenReturn("G1 Concurrent GC");
        var cyclesGc = mock(GarbageCollectorMXBean.class);
        when(cyclesGc.getName()).thenReturn("ZGC Cycles");
        assertThat(JvmResourceMetrics.gcPauseMillis(List.of(pauseGc, concurrentGc, cyclesGc)))
                .isEqualTo(15L);

        var unknownGc = mock(GarbageCollectorMXBean.class);
        when(unknownGc.getName()).thenReturn("Unknown");
        when(unknownGc.getCollectionTime()).thenReturn(-1L);
        assertThat(JvmResourceMetrics.gcPauseMillis(List.of(pauseGc, unknownGc))).isEqualTo(-1L);
    }

    @Test
    void reportsNullInSnapshotWhenOperatingSystemOrGcCountersAreUnavailable() {
        var sunOs = mock(OperatingSystemMXBean.class);
        when(sunOs.getProcessCpuTime()).thenReturn(-1L);
        var memory = mock(java.lang.management.MemoryMXBean.class);
        var heap = new java.lang.management.MemoryUsage(0, 10, 20, 30);
        when(memory.getHeapMemoryUsage()).thenReturn(heap);
        when(memory.getNonHeapMemoryUsage()).thenReturn(heap);
        var threads = mock(java.lang.management.ThreadMXBean.class);
        when(threads.getThreadCount()).thenReturn(1);
        var gc = mock(GarbageCollectorMXBean.class);
        when(gc.getCollectionCount()).thenReturn(-1L);
        when(gc.getCollectionTime()).thenReturn(-1L);
        var buffer = mock(java.lang.management.BufferPoolMXBean.class);
        when(buffer.getName()).thenReturn("mapped");

        var metrics = new JvmResourceMetrics(sunOs, memory, threads, List.of(gc), List.of(buffer));
        var snapshot = metrics.snapshot();
        assertThat(snapshot.get("cpu_seconds")).isNull();
        assertThat(snapshot.get("gc_count")).isNull();
        assertThat(snapshot.get("gc_collection_seconds")).isNull();
        assertThat(snapshot.get("direct_used_bytes")).isZero();

        var nonSunOs = mock(java.lang.management.OperatingSystemMXBean.class);
        var nonSunMetrics = new JvmResourceMetrics(nonSunOs, memory, threads, List.of(), List.of());
        assertThat(nonSunMetrics.snapshot().get("cpu_seconds")).isNull();
    }
}
