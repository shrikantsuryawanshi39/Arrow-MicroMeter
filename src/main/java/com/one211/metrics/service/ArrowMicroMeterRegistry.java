package com.one211.metrics.service;

import com.one211.metrics.server.ArrowReceiverServer;
import com.one211.metrics.config.ArrowRegistryConfig;
import io.micrometer.core.instrument.*;
import io.micrometer.core.instrument.distribution.HistogramSnapshot;
import io.micrometer.core.instrument.step.StepMeterRegistry;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.config.NamingConvention;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.impl.UnionMapWriter;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.Timer;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * StepMeterRegistry implementation that converts metrics into Apache Arrow IPC stream
 * and POSTs the bytes to the configured HTTP endpoint.

 * - tags are exported as Arrow map<string, string>
 * - timers & distribution summaries use HistogramSnapshot to populate min/max/mean/total where available
 */
public class ArrowMicroMeterRegistry extends StepMeterRegistry {
    private static final Logger log = LoggerFactory.getLogger(ArrowMicroMeterRegistry.class);
    private final ArrowRegistryConfig arrowConfig;
    private final String endpoint;
    private final java.net.http.HttpClient httpClient;
    private final Duration httpTimeout;

    private ArrowMicroMeterRegistry(
            ArrowRegistryConfig config,
            Clock clock,
            ThreadFactory threadFactory,
            java.net.http.HttpClient httpClient,
            String endpoint,
            Duration httpTimeout) {
        super(config, clock);
        this.arrowConfig = config;
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.httpClient = (httpClient != null) ? httpClient : java.net.http.HttpClient.newHttpClient();
        this.httpTimeout = (httpTimeout != null) ? httpTimeout : Duration.ofSeconds(10);

        this.config().namingConvention(NamingConvention.dot);

        // thread that calls publisher
        start(threadFactory);
    }

    @Override
    protected void publish() {
        if (!arrowConfig.enabled()) {
            log.debug("Arrow registry disabled by config");
            return;
        }

        try {
            ArrowReceiverServer receiver = new ArrowReceiverServer(8080);
            receiver.start(); // dummy server start
            byte[] payload = toArrowBytes();
            int status = ArrowHttpPoster.postBytes(httpClient, payload, endpoint, httpTimeout);
            log.info("Published {} meters to {} (HTTP {})", getMeters().size(), endpoint, status);
            receiver.stop(0); // dummy server stop
        } catch (Exception e) {
            log.error("Error while publishing Arrow metrics: {}", e.toString(), e);
        }
    }

    @Override
    protected TimeUnit getBaseTimeUnit() {
        return TimeUnit.SECONDS;
    }

    /**
     * Convert all registered meters into an Arrow IPC stream (byte[]).
     * Schema: name:string, type:string, tags:map<string,string>, value:double, min:double, max:double, mean:double
     */
    private byte[] toArrowBytes() throws Exception {
        try (BufferAllocator allocator = new RootAllocator();
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {

            // <------- Fields of Schema ------->
            List<Field> schemaFields = new ArrayList<>();
            schemaFields.add(new Field("name", FieldType.notNullable(new ArrowType.Utf8()), null));
            schemaFields.add(new Field("type", FieldType.notNullable(new ArrowType.Utf8()), null));

            // <------- tags map<string, string> ------->
            Field keyField = new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null);
            Field valField = new Field("value", FieldType.nullable(new ArrowType.Utf8()), null);
            Field entriesStruct = new Field("entries",
                    FieldType.notNullable(new ArrowType.Struct()),
                    Arrays.asList(keyField, valField));
            // nullable tags field
            Field tagsField = new Field("tags",
                    FieldType.nullable(new ArrowType.Map(false)),
                    Collections.singletonList(entriesStruct));
            schemaFields.add(tagsField);

            // numeric fields, value, min, max, mean
            Field valueF = new Field("value", FieldType.notNullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            Field minF   = new Field("min",   FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            Field maxF   = new Field("max",   FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            Field meanF  = new Field("mean",  FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            schemaFields.addAll(Arrays.asList(valueF, minF, maxF, meanF));

            // <------- Creating Schema with schemaFields ------->
            Schema schema = new Schema(schemaFields);

            try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
                root.allocateNew();

                VarCharVector nameVec = (VarCharVector) root.getVector("name");
                VarCharVector typeVec = (VarCharVector) root.getVector("type");
                MapVector tagsVec = (MapVector) root.getVector("tags");

                Float8Vector valueVec = (Float8Vector) root.getVector("value");
                Float8Vector minVec = (Float8Vector) root.getVector("min");
                Float8Vector maxVec = (Float8Vector) root.getVector("max");
                Float8Vector meanVec = (Float8Vector) root.getVector("mean");

                int row = 0;

                try (UnionMapWriter mapWriter = (UnionMapWriter) tagsVec.getWriter()) {
                    List<Meter> meters = getMeters().stream()
                            .sorted(Comparator.comparing((Meter m) -> m.getId().getType().name())
                                    .thenComparing(m -> m.getId().getName()))
                            .collect(Collectors.toList());

                    for (Meter meter : meters) {
                        Meter.Id id = meter.getId();
                        String name = id.getName();
                        String mtype = id.getType().name().toLowerCase();
                        // tags
                        Map<String, String> tagsMap = new LinkedHashMap<>();
                        for (Tag t : id.getTags()) {
                            tagsMap.put(t.getKey(), t.getValue());
                        }

                        setString(nameVec, row, name);
                        setString(typeVec, row, mtype);

                        double value = Double.NaN;
                        Double min = null, max = null, mean = null;

                        if (meter instanceof Counter) {
                            value = ((Counter) meter).count();

                        } else if (meter instanceof Gauge) {
                            try {
                                value = ((Gauge) meter).value();
                            } catch (Exception ex) {
                                log.debug("Gauge read failed for {}: {}", name, ex.toString());
                            }

                        } else if (meter instanceof Timer) {
                            Timer t = (Timer) meter;
                            HistogramSnapshot snap = t.takeSnapshot();
                            value = snap.total(getBaseTimeUnit());

                            double[] values = Arrays.stream(snap.percentileValues())
                                    .mapToDouble(v -> v.value(getBaseTimeUnit()))
                                    .toArray();
                            if (values.length > 0) {
                                min = Arrays.stream(values).min().orElse(Double.NaN);
                                max = Arrays.stream(values).max().orElse(Double.NaN);
                                mean = Arrays.stream(values).average().orElse(Double.NaN);
                            }

                        } else if (meter instanceof DistributionSummary) {
                            DistributionSummary s = (DistributionSummary) meter;
                            HistogramSnapshot snap = s.takeSnapshot();
                            value = snap.total();

                            double[] values = Arrays.stream(snap.percentileValues())
                                    .mapToDouble(v -> v.value())
                                    .toArray();
                            if (values.length > 0) {
                                min = Arrays.stream(values).min().orElse(Double.NaN);
                                max = Arrays.stream(values).max().orElse(Double.NaN);
                                mean = Arrays.stream(values).average().orElse(Double.NaN);
                            }

                        } else if (meter instanceof LongTaskTimer) {
                            LongTaskTimer ltt = (LongTaskTimer) meter;
                            value = ltt.activeTasks(); // number of active tasks
                            double totalTime = ltt.duration(getBaseTimeUnit());
                            if (value > 0) {
                                mean = totalTime / value;
                            }
                            max = totalTime; // treat total duration as max

                        } else if (meter instanceof FunctionCounter) {
                            FunctionCounter fc = (FunctionCounter) meter;
                            value = fc.count();

                        } else if (meter instanceof FunctionTimer) {
                            FunctionTimer ft = (FunctionTimer) meter;
                            double count = ft.count();
                            double totalTime = ft.totalTime(getBaseTimeUnit());
                            value = count;
                            min = 0.0; // function timer doesn’t track min
                            max = totalTime;
                            if (count > 0) {
                                mean = totalTime / count;
                            }

                        } else {
                            // generic fallback
                            Iterable<Measurement> measurements = meter.measure();
                            double total = 0;
                            int count = 0;
                            for (Measurement m : measurements) {
                                total += m.getValue();
                                count++;
                            }
                            if (count > 0) {
                                value = total;
                                mean = total / count;
                            }
                        }

                        if (!Double.isNaN(value)) valueVec.setSafe(row, value); else valueVec.setNull(row);
                        if (min != null && !min.isNaN()) minVec.setSafe(row, min); else minVec.setNull(row);
                        if (max != null && !max.isNaN()) maxVec.setSafe(row, max); else maxVec.setNull(row);
                        if (mean != null && !mean.isNaN()) meanVec.setSafe(row, mean); else meanVec.setNull(row);

                        if (!tagsMap.isEmpty()) {
                            mapWriter.setPosition(row);
                            mapWriter.startMap();
                            for (java.util.Map.Entry<String, String> e : tagsMap.entrySet()) {
                                mapWriter.startEntry();
                                mapWriter.key().varChar().writeVarChar(e.getKey());
                                if (e.getValue() != null) {
                                    mapWriter.value().varChar().writeVarChar(e.getValue());
                                }
                                mapWriter.endEntry();
                            }
                            mapWriter.endMap();
                        }

                        row++;
                    }

                    root.setRowCount(row);
                    mapWriter.setValueCount(row);
                }

                try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
                    writer.start();
                    writer.writeBatch();
                    writer.end();
                }

                return out.toByteArray();
            }
        }
    }

    private static Double toNullableDouble(double v) {
        return Double.isNaN(v) ? null : v;
    }

    private static void setString(VarCharVector vec, int index, String s) {
        if (s == null) {
            vec.setNull(index);
            return;
        }
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        vec.setSafe(index, bytes, 0, bytes.length);
    }

    // -------- Builder ----------
    public static class Builder {
        private ArrowRegistryConfig config = new ArrowRegistryConfig() {
            @Override
            public String get(String k) { return null; }
        };

        private Clock clock = Clock.SYSTEM;
        private ThreadFactory threadFactory = r -> {
            Thread t = new Thread(r, "arrow-metrics-publisher");
            t.setDaemon(true);
            return t;
        };
        private java.net.http.HttpClient httpClient;
        private String endpoint;
        private Duration httpTimeout = Duration.ofSeconds(10);

        public Builder config(ArrowRegistryConfig cfg) { this.config = cfg; return this; }
        public Builder clock(Clock c) { this.clock = c; return this; }
        public Builder threadFactory(ThreadFactory tf) { this.threadFactory = tf; return this; }
        public Builder httpClient(java.net.http.HttpClient client) { this.httpClient = client; return this; }
        public Builder endpoint(String endpoint) { this.endpoint = endpoint; return this; }
        public Builder httpTimeout(Duration timeout) { this.httpTimeout = timeout; return this; }

        public ArrowMicroMeterRegistry build() {
            if (endpoint == null) throw new IllegalStateException("endpoint is required");
            return new ArrowMicroMeterRegistry(config, clock, threadFactory, httpClient, endpoint, httpTimeout);
        }
    }
}
