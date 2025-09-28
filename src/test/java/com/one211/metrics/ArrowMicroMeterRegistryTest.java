package com.one211.metrics;

import com.one211.metrics.config.ArrowRegistryConfig;
import com.one211.metrics.service.ArrowMicroMeterRegistry;
import io.micrometer.core.instrument.*;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ArrowMicroMeterRegistryTest {

    private ArrowMicroMeterRegistry registry;

    @BeforeEach
    void setup() {
        ArrowRegistryConfig config = new ArrowRegistryConfig() {
            @Override
            public String get(String k) {
                if ("arrow.enabled".equals(k)) return "true";
                return null;
            }

            @Override
            public Duration step() {
                return Duration.ofSeconds(5);
            }
        };

        registry = new ArrowMicroMeterRegistry.Builder()
                .config(config)
                .endpoint("http://localhost:8080/arrow")
                .httpTimeout(Duration.ofSeconds(2))
                .clock(Clock.SYSTEM)
                .build();
    }

    @Test
    void ArrowMicroMeterRegistryFor_Counter_Gauge_TimerTest() throws Exception {
        Counter counter = Counter.builder("demo.counter")
                .description("demo counter")
                .tag("env", "dev")
                .register(registry);
        counter.increment(5.0);

        double[] gaugeState = new double[]{12.5};
        Gauge.builder("demo.gauge", gaugeState, a -> a[0])
                .description("demo gauge")
                .register(registry);

        Timer timer = Timer.builder("demo.timer")
                .publishPercentiles(0.5, 0.95)
                .description("demo timer")
                .register(registry);
        timer.record(Duration.ofMillis(150));
        timer.record(Duration.ofMillis(300));

        byte[] arrowBytes = invokeToArrowBytes(registry);

        assertNotNull(arrowBytes);
        assertTrue(arrowBytes.length > 0, "Arrow IPC bytes should not be empty");
    }

    @Test
    void postingAllRegistryToServerTest() throws Exception {
        Counter counter = Counter.builder("demo.counter")
                .description("demo counter")
                .tag("env", "dev")
                .register(registry);
        counter.increment(3.0);

        double[] gaugeState = new double[]{42.0};
        Gauge.builder("demo.gauge", gaugeState, a -> a[0])
                .description("demo gauge")
                .register(registry);

        Timer timer = Timer.builder("demo.timer")
                .publishPercentiles(0.5, 0.95)
                .description("demo timer")
                .register(registry);
        timer.record(Duration.ofMillis(100));
        timer.record(Duration.ofMillis(250));

        DistributionSummary summary = DistributionSummary.builder("demo.summary")
                .description("demo summary")
                .register(registry);
        summary.record(10);
        summary.record(20);

        LongTaskTimer longTaskTimer = LongTaskTimer.builder("demo.longtask")
                .description("demo long running task")
                .register(registry);
        LongTaskTimer.Sample sample = longTaskTimer.start();
        Thread.sleep(50); // simulate task duration
        sample.stop();

        AtomicLong functionCounterState = new AtomicLong(7);
        FunctionCounter.builder("demo.function.counter", functionCounterState,
                        AtomicLong::doubleValue)
                .description("function counter tracking state value")
                .register(registry);

        AtomicLong functionTimerCount = new AtomicLong(5);
        AtomicLong functionTimerTime = new AtomicLong(500); // milliseconds
        FunctionTimer.builder("demo.function.timer",
                        functionTimerCount,
                        AtomicLong::longValue,
                        obj -> functionTimerTime.doubleValue(),
                        TimeUnit.MILLISECONDS)
                .description("function timer tracking ops and time")
                .register(registry);

        byte[] arrowBytes = invokeToArrowBytes(registry);

        assertNotNull(arrowBytes);
        assertTrue(arrowBytes.length > 0, "Arrow IPC bytes should not be empty");
    }

    private byte[] invokeToArrowBytes(ArrowMicroMeterRegistry registry) throws Exception {
        var method = ArrowMicroMeterRegistry.class.getDeclaredMethod("toArrowBytes");
        method.setAccessible(true);
        return (byte[]) method.invoke(registry);
    }

    @AfterEach
    void tearDown() {
        registry.close();
    }
}
