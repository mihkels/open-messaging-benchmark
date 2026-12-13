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

import com.sun.management.OperatingSystemMXBean;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.DoubleSupplier;

/** On-demand process telemetry, kept separate from message instruments and their labels. */
public final class JvmResourceMetrics {
    private final Map<String, DoubleSupplier> readings = new LinkedHashMap<>();

    public JvmResourceMetrics() {
        this(
                ManagementFactory.getOperatingSystemMXBean(),
                ManagementFactory.getMemoryMXBean(),
                ManagementFactory.getThreadMXBean(),
                ManagementFactory.getGarbageCollectorMXBeans(),
                ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class));
    }

    JvmResourceMetrics(
            java.lang.management.OperatingSystemMXBean operatingSystem,
            java.lang.management.MemoryMXBean memory,
            java.lang.management.ThreadMXBean threads,
            java.util.List<GarbageCollectorMXBean> collectors,
            java.util.List<BufferPoolMXBean> buffers) {
        readings.put("pid", () -> ProcessHandle.current().pid());
        readings.put(
                "cpu_seconds",
                () ->
                        operatingSystem instanceof OperatingSystemMXBean bean && bean.getProcessCpuTime() >= 0
                                ? bean.getProcessCpuTime() / 1e9
                                : Double.NaN);
        readings.put("heap_used_bytes", () -> memory.getHeapMemoryUsage().getUsed());
        readings.put("heap_committed_bytes", () -> memory.getHeapMemoryUsage().getCommitted());
        readings.put("nonheap_used_bytes", () -> memory.getNonHeapMemoryUsage().getUsed());
        readings.put(
                "direct_used_bytes",
                () ->
                        buffers.stream()
                                .filter(b -> "direct".equals(b.getName()))
                                .mapToLong(BufferPoolMXBean::getMemoryUsed)
                                .sum());
        readings.put("platform_threads", threads::getThreadCount);
        readings.put(
                "gc_count",
                () ->
                        collectors.stream().anyMatch(c -> c.getCollectionCount() < 0)
                                ? Double.NaN
                                : collectors.stream().mapToLong(GarbageCollectorMXBean::getCollectionCount).sum());
        readings.put(
                "gc_collection_seconds",
                () ->
                        collectors.stream().anyMatch(c -> c.getCollectionTime() < 0)
                                ? Double.NaN
                                : collectors.stream().mapToLong(GarbageCollectorMXBean::getCollectionTime).sum()
                                        / 1000.0);
    }

    /**
     * Process CPU time of this JVM.
     *
     * @return the CPU time in nanoseconds, or -1 when the platform does not report it
     */
    public static long processCpuNanos() {
        return processCpuNanos(ManagementFactory.getOperatingSystemMXBean());
    }

    static long processCpuNanos(java.lang.management.OperatingSystemMXBean osBean) {
        return osBean instanceof OperatingSystemMXBean bean ? bean.getProcessCpuTime() : -1;
    }

    /**
     * GC pause time of this JVM, leaving out collectors that run concurrently with the application.
     *
     * @return the pause time in milliseconds, or -1 when a collector does not report it
     */
    public static long gcPauseMillis() {
        return gcPauseMillis(ManagementFactory.getGarbageCollectorMXBeans());
    }

    static long gcPauseMillis(java.util.List<GarbageCollectorMXBean> collectors) {
        long total = 0;
        for (GarbageCollectorMXBean collector : collectors) {
            String name = collector.getName();
            // G1 Concurrent GC and ZGC/Shenandoah Cycles count background work, not pauses
            if (name.contains("Concurrent") || name.contains("Cycles")) {
                continue;
            }
            long time = collector.getCollectionTime();
            if (time < 0) {
                return -1;
            }
            total += time;
        }
        return total;
    }

    public void bindTo(MeterRegistry registry, String role) {
        readings.forEach((name, reading) ->
                Gauge.builder("omb_resource_" + name, reading, DoubleSupplier::getAsDouble)
                        .tag("role", role)
                        .strongReference(true)
                        .register(registry));
    }

    public Map<String, Double> snapshot() {
        Map<String, Double> result = new LinkedHashMap<>();
        readings.forEach((name, reading) -> {
            double value = reading.getAsDouble();
            result.put(name, Double.isFinite(value) ? value : null);
        });
        return result;
    }
}
