package learn.flink;

import learn.flink.Common.Order;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Chapter 5: event time and watermarks.
 * Watermark = "I believe no event older than W will still arrive" = max ts seen - 5 s out-of-orderness - 1 ms.
 *
 * Kafka Dev Studio: topic "orders". Send these ONE BY ONE and watch the watermark column.
 * (The watermark printed is the one before this record, because a watermark is emitted after records.)
 *   {"orderId":"a","customer":"alice","amount":1,"ts":10000}
 *   {"orderId":"b","customer":"alice","amount":1,"ts":20000}
 *   {"orderId":"c","customer":"alice","amount":1,"ts":17000}   <- out of order, but ahead of the watermark (14999): on time
 *   {"orderId":"d","customer":"alice","amount":1,"ts":30000}
 *   {"orderId":"e","customer":"alice","amount":1,"ts":15000}   <- behind watermark (24999): LATE
 * Watermarks are emitted every 200 ms (pipeline.auto-watermark-interval), so send slower than that.
 */
public class Ch05Watermarks {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();
        env.setParallelism(1); // one subtask, so the printed watermark is easy to follow

        Common.ordersWithEventTime(env, "ch05")
              .process(new ProcessFunction<Order, String>() {
                  @Override
                  public void processElement(Order o, Context ctx, Collector<String> out) {
                      long wm = ctx.timerService().currentWatermark();
                      String status = ctx.timestamp() <= wm ? "LATE" : "on time";
                      out.collect(String.format("event ts=%d  watermark=%s  -> %s", ctx.timestamp(),
                              wm == Long.MIN_VALUE ? "none yet" : String.valueOf(wm), status));
                  }
              })
              .print();

        env.execute("ch05-watermarks");
    }
}
