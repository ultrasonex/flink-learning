package learn.flink;

import learn.flink.Common.Order;
import learn.flink.Common.Payment;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Chapter 9a: combining streams. union (same type) and interval join (event time).
 * Interval join: match a payment to its order if payment.ts is within [order.ts, order.ts + 10 s].
 *
 * Kafka Dev Studio: topics "orders" and "payments" (1 partition each).
 *   orders:   {"orderId":"o1","customer":"alice","amount":42,"ts":1000}
 *   payments: {"orderId":"o1","method":"card","ts":5000}          -> PAID o1 ... (4 s after the order)
 *   orders:   {"orderId":"o2","customer":"bob","amount":7,"ts":2000}
 *   payments: {"orderId":"o2","method":"cash","ts":30000}         -> no match: 28 s is outside the interval
 * Joins wait for the watermark of BOTH inputs, so send on both topics.
 * The "union" lines show every event from both topics as one stream.
 */
public class Ch09Joins {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        DataStream<Order> orders = Common.ordersWithEventTime(env, "ch09");
        DataStream<Payment> payments = env
                .fromSource(Common.kafkaSource("payments", "ch09"), WatermarkStrategy.noWatermarks(), "payments").setParallelism(1)
                .map(s -> Common.parse(s, Payment.class)).setParallelism(1).filter(p -> p != null).setParallelism(1)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Payment>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((p, t) -> p.getTs())).setParallelism(1);

        // union: streams of the SAME type become one stream
        orders.map(o -> "order " + o.getOrderId()).union(payments.map(p -> "payment " + p.getOrderId())).print("union");

        // interval join: keyed on orderId, event-time bounded
        orders.keyBy(o -> o.getOrderId())
              .intervalJoin(payments.keyBy(p -> p.getOrderId()))
              .between(Duration.ZERO, Duration.ofSeconds(10))
              .process(new ProcessJoinFunction<Order, Payment, String>() {
                  @Override
                  public void processElement(Order o, Payment p, Context ctx, Collector<String> out) {
                      out.collect("PAID " + o.getOrderId() + " " + o.getCustomer() + " " + o.getAmount() + " by " + p.getMethod()
                              + " after " + (p.getTs() - o.getTs()) + " ms");
                  }
              })
              .print("join");

        env.execute("ch09-joins");
    }
}
