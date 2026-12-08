package learn.flink;

import learn.flink.Common.Order;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Chapter 9b: connect + broadcast state. A small "rules" stream is copied to EVERY parallel subtask
 * and changes how the big "orders" stream is processed, without restarting the job.
 *
 * Kafka Dev Studio: topics "orders" and "threshold" (1 partition each).
 *   threshold: 100
 *   orders:    {"orderId":"o1","customer":"alice","amount":150,"ts":1000}   -> FLAGGED
 *   threshold: 500
 *   orders:    {"orderId":"o2","customer":"alice","amount":150,"ts":2000}   -> ok
 */
public class Ch09Broadcast {
    static final MapStateDescriptor<String, Double> RULES = new MapStateDescriptor<>("rules", Types.STRING, Types.DOUBLE);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        BroadcastStream<Double> threshold = env
                .fromSource(Common.kafkaSource("threshold", "ch09b"), WatermarkStrategy.noWatermarks(), "threshold").setParallelism(1)
                .map(s -> Double.parseDouble(s.trim()))
                .broadcast(RULES);

        Common.orders(env, "ch09b")
              .keyBy(o -> o.getCustomer())
              .connect(threshold)
              .process(new KeyedBroadcastProcessFunction<String, Order, Double, String>() {
                  @Override
                  public void processElement(Order o, ReadOnlyContext ctx, Collector<String> out) throws Exception {
                      Double limit = ctx.getBroadcastState(RULES).get("limit");
                      if (limit == null) out.collect("no threshold yet, send a number to topic 'threshold'");
                      else out.collect((o.getAmount() > limit ? "FLAGGED " : "ok ") + o + " (limit " + limit + ")");
                  }

                  @Override
                  public void processBroadcastElement(Double limit, Context ctx, Collector<String> out) throws Exception {
                      ctx.getBroadcastState(RULES).put("limit", limit);
                      out.collect("threshold is now " + limit);
                  }
              })
              .print();

        env.execute("ch09-broadcast");
    }
}
