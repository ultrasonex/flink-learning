package learn.flink;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Map;

/** Shared helpers. Every chapter reads JSON strings from Kafka and turns them into POJOs. */
@Slf4j
public final class Common {
    private Common() {}

    /** Local run: Kafka Dev Studio's host port. Docker cluster: compose sets KAFKA_BROKERS=kds-broker-1:9092. */
    public static final String BROKERS = System.getenv().getOrDefault("KAFKA_BROKERS", "localhost:19092");

    private static final ObjectMapper JSON = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /** In the IDE/Maven this starts a MiniCluster (web UI on 8082+, so it never clashes with Docker's 8081).
     *  Inside the Docker cluster the same call returns the cluster's environment. */
    public static StreamExecutionEnvironment env() {
        Configuration conf = Configuration.fromMap(Map.of(
                "rest.bind-port", "8082-8090",
                "execution.checkpointing.dir", "file:///tmp/flink-checkpoints"));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(2);
        return env;
    }

    /** Kafka source of raw strings. Starts at the latest offset, so only messages you send after starting the job are read. */
    public static KafkaSource<String> kafkaSource(String topic, String groupId) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(BROKERS)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    public static KafkaSink<String> kafkaSink(String topic, DeliveryGuarantee guarantee) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(BROKERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(guarantee)
                // Only used for EXACTLY_ONCE: must be unique per job, and the timeout must be below the broker's 15 min max
                .setTransactionalIdPrefix("learn-flink-" + topic)
                .setProperty("transaction.timeout.ms", "600000")
                .build();
    }

    /** Orders from Kafka, no event time (processing time). Bad JSON is skipped, not fatal. Source parallelism 1 = one topic partition. */
    public static DataStream<Order> orders(StreamExecutionEnvironment env, String groupId) {
        return env.fromSource(kafkaSource("orders", groupId), WatermarkStrategy.noWatermarks(), "orders").setParallelism(1)
                .flatMap((String s, Collector<Order> out) -> { Order o = parse(s, Order.class); if (o != null) out.collect(o); })
                .returns(Order.class).name("parse-json").setParallelism(1); // same parallelism as the source = chained, no shuffle
    }

    /** Orders with event time taken from the "ts" field, allowing 5 s of out-of-order data.
     *  Watermarks are assigned right next to the source (parallelism 1). If they were assigned after a rebalance,
     *  each parallel copy would see only some timestamps and the overall (minimum) watermark would lag behind. */
    public static DataStream<Order> ordersWithEventTime(StreamExecutionEnvironment env, String groupId) {
        return orders(env, groupId).assignTimestampsAndWatermarks(orderWatermarks()).setParallelism(1);
    }

    public static WatermarkStrategy<Order> orderWatermarks() {
        return WatermarkStrategy.<Order>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((o, recordTs) -> o.getTs());
    }

    public static <T> T parse(String json, Class<T> type) {
        try {
            return JSON.readValue(json, type);
        } catch (Exception e) {
            log.warn("Skipping bad JSON: {}", json); // runs on the TaskManager: shows in its log
            return null;
        }
    }

    public static String toJson(Object o) {
        try {
            return JSON.writeValueAsString(o);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Flink POJO rules: public class, public no-arg constructor, and fields that are public or have getters/setters.
     * Lombok's @Data writes the getters/setters, equals and hashCode; @NoArgsConstructor gives Flink and Jackson their constructor.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Order {
        private String orderId;
        private String customer;
        private double amount;
        private long ts;

        @Override public String toString() { // short form, used in the course's expected output
            return "Order{" + orderId + ", " + customer + ", " + amount + ", ts=" + ts + "}";
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Payment {
        private String orderId;
        private String method;
        private long ts;

        @Override public String toString() { return "Payment{" + orderId + ", " + method + ", ts=" + ts + "}"; }
    }
}
