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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.mihkels.omb.driver.BenchmarkProducer;
import io.github.mihkels.omb.utils.UniformRateLimiter;
import io.github.mihkels.omb.worker.commands.PeriodStats;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class MessageProducerRateLimiterTest {

    // SEM-RATE-02: slot spacing uses half-up rounding of 1_000_000_000.0 / opsPerSec
    @Test
    void semRate02HalfUpSlotRounding() {
        // 1_000_000_000.0 / 1024.0 == 976562.5 (exact IEEE 754 .5 tie): half-up rounds to 976563
        assertThat(new UniformRateLimiter(1024.0).getIntervalNs()).isEqualTo(976_563L);
        assertThat(new UniformRateLimiter(2048.0).getIntervalNs()).isEqualTo(488_281L);
        assertThat(new UniformRateLimiter(3.0).getIntervalNs()).isEqualTo(333_333_333L);
        assertThat(new UniformRateLimiter(1.5).getIntervalNs()).isEqualTo(666_666_667L);
    }

    // SEM-RATE-04: late slots proceed without skipping or re-anchoring and preserve intendedSendTime
    @Test
    void semRate04LateSlotsDoNotSkipOrReanchorAndPreserveIntendedSendTime() throws Exception {
        UniformRateLimiter limiter = new UniformRateLimiter(1_000.0); // 1 ms interval
        long slot0 = limiter.acquire();
        // Let real monotonic time advance past several slots so subsequent slots are already late
        long targetNs = slot0 + TimeUnit.MILLISECONDS.toNanos(5);
        while (System.nanoTime() < targetNs) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }

        long slot1 = limiter.acquire();
        long slot2 = limiter.acquire();
        long slot3 = limiter.acquire();
        assertThat(slot1).isEqualTo(slot0 + 1_000_000L);
        assertThat(slot2).isEqualTo(slot0 + 2_000_000L);
        assertThat(slot3).isEqualTo(slot0 + 3_000_000L);

        // MessageProducer preserves the late intendedSendTime for delay/schedule latency calculations
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            WorkerStats stats = new WorkerStats(registry);
            RunCallbacks callbacks =
                    new RunCallbacks(
                            stats,
                            failure -> {
                                throw new AssertionError(failure);
                            });
            AtomicLong clock = new AtomicLong();
            MessageProducer messageProducer = new MessageProducer(clock::get, limiter, callbacks);
            BenchmarkProducer producer = mock(BenchmarkProducer.class);
            when(producer.sendAsync(any(), any()))
                    .thenAnswer(ignored -> {
                        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(2)); // 2 ms ack time
                        return CompletableFuture.completedFuture(null);
                    });

            long expectedIntendedSlot4 = slot0 + 4_000_000L;
            long simulatedSendNs = expectedIntendedSlot4 + TimeUnit.MILLISECONDS.toNanos(10);
            clock.set(simulatedSendNs);

            messageProducer.sendMessage(producer, Optional.empty(), new byte[8]);

            PeriodStats period = stats.toPeriodStats();
            assertThat(period.publishDelayLatency().getValueAtPercentile(100))
                    .isEqualTo(period.publishDelayLatency().highestEquivalentValue(10_000));
            assertThat(period.publishLatency().getValueAtPercentile(100))
                    .isEqualTo(period.publishLatency().highestEquivalentValue(2_000));
            assertThat(period.publishScheduleLatency().getValueAtPercentile(100))
                    .isEqualTo(period.publishScheduleLatency().highestEquivalentValue(12_000));
        } finally {
            registry.close();
        }
    }

    // SEM-RATE-06: already-acquired slot is kept across a rate change; unstarted stays lazy
    @Test
    void semRate06AlreadyAcquiredSlotIsKeptAcrossRateChange() throws Exception {
        // Unstarted limiter stays lazily unstarted across setRate before first acquire
        UniformRateLimiter lazyLimiter = new UniformRateLimiter(1.0);
        lazyLimiter.setRate(1_000.0);
        long lazyStart = System.nanoTime();
        long lazySlot0 = lazyLimiter.acquire();
        assertThat(lazySlot0).isGreaterThanOrEqualTo(lazyStart);

        // An already-acquired slot is kept when setPublishRate replaces the active schedule
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            WorkerStats stats = new WorkerStats(registry);
            RunCallbacks callbacks =
                    new RunCallbacks(
                            stats,
                            failure -> {
                                throw new AssertionError(failure);
                            });
            // 1 s interval leaves the new-schedule send a wide margin ahead of the kept slot
            UniformRateLimiter limiter = new UniformRateLimiter(1.0);
            MessageProducer messageProducer = new MessageProducer(limiter, callbacks);

            CountDownLatch slot0Sent = new CountDownLatch(1);
            CountDownLatch secondScheduleSent = new CountDownLatch(1);
            CountDownLatch keptSlotSent = new CountDownLatch(1);
            AtomicLong keptSlotSendTimeNs = new AtomicLong();
            AtomicLong secondScheduleSendTimeNs = new AtomicLong();

            BenchmarkProducer slot0Producer = mock(BenchmarkProducer.class);
            when(slot0Producer.sendAsync(any(), any()))
                    .thenAnswer(ignored -> {
                        slot0Sent.countDown();
                        return CompletableFuture.completedFuture(null);
                    });

            BenchmarkProducer keptSlotProducer = mock(BenchmarkProducer.class);
            when(keptSlotProducer.sendAsync(any(), any()))
                    .thenAnswer(ignored -> {
                        keptSlotSendTimeNs.set(System.nanoTime());
                        keptSlotSent.countDown();
                        return CompletableFuture.completedFuture(null);
                    });

            BenchmarkProducer fastScheduleProducer = mock(BenchmarkProducer.class);
            when(fastScheduleProducer.sendAsync(any(), any()))
                    .thenAnswer(ignored -> {
                        secondScheduleSendTimeNs.set(System.nanoTime());
                        secondScheduleSent.countDown();
                        return CompletableFuture.completedFuture(null);
                    });

            // Acquire slot 0 so the initial 1 op/s schedule is active
            long beforeSlot0 = System.nanoTime();
            messageProducer.sendMessage(slot0Producer, Optional.empty(), new byte[8]);
            assertThat(slot0Sent.await(1, TimeUnit.SECONDS)).isTrue();

            // Thread 1 acquires slot 1 (~beforeSlot0 + 1s) and blocks in interruptibleSleepNs
            Thread waiter =
                    Thread.ofVirtual()
                            .start(() -> {
                                try {
                                    messageProducer.sendMessage(keptSlotProducer, Optional.empty(), new byte[8]);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(e);
                                }
                            });
            // Wait briefly for the virtual thread to acquire slot 1 and park
            long parkDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (waiter.getState() != Thread.State.TIMED_WAITING && keptSlotSent.getCount() > 0) {
                if (System.nanoTime() >= parkDeadline) {
                    throw new AssertionError("Waiter did not park on slot 1");
                }
                Thread.onSpinWait();
            }

            // Replace schedule with 1_000 ops/s; new send runs immediately while Thread 1 keeps slot 1
            messageProducer.setPublishRate(1_000.0);
            messageProducer.sendMessage(fastScheduleProducer, Optional.empty(), new byte[8]);
            assertThat(secondScheduleSent.await(1, TimeUnit.SECONDS)).isTrue();

            assertThat(keptSlotSent.await(2, TimeUnit.SECONDS)).isTrue();
            waiter.join(1_000);
            assertThat(keptSlotSendTimeNs.get() - beforeSlot0)
                    .isGreaterThanOrEqualTo(TimeUnit.SECONDS.toNanos(1));
            assertThat(secondScheduleSendTimeNs.get()).isLessThan(keptSlotSendTimeNs.get());
        } finally {
            registry.close();
        }
    }
}
