package learn.flink;

import learn.flink.ch03.EnrichOrder;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Chapter 3: read JSON from Kafka, enrich it, write JSON back to Kafka.
 *
 * Kafka Dev Studio: create topics "orders" (1 partition) and "orders-enriched". Send to "orders":
 *   {"orderId":"o1","customer":"alice","amount":42.5,"ts":1000}
 *   {"orderId":"o2","customer":"bob","amount":250,"ts":2000}
 * Then consume "orders-enriched": each order comes back with tier = "big" (amount >= 100) or "small".
 *
 * Offsets: Common.kafkaSource starts at latest(). Try OffsetsInitializer.earliest() to replay the whole topic,
 * or committedOffsets(...) to continue where this group id stopped.
 */
public class Ch03KafkaIO {
    static final double BIG_ORDER_AMOUNT = 1000;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();
        env.enableCheckpointing(10_000); // Kafka offsets are committed back to Kafka on each checkpoint

        Common.orders(env, "ch03")
              .map(new EnrichOrder(BIG_ORDER_AMOUNT)).name("enrich").uid("enrich")
              .sinkTo(Common.kafkaSink("orders-enriched", DeliveryGuarantee.AT_LEAST_ONCE)).name("to-kafka").uid("to-kafka");

        env.execute("ch03-kafka-io");
    }
}
