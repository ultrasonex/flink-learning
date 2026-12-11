package learn.flink;

import learn.flink.ch05.ClassifyLateness;
import learn.flink.ch05.OrderTiming;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Chapter 5: event time and watermarks.
 * Watermark = "I believe no event older than W will still arrive" = max ts seen - 5 s out-of-orderness - 1 ms.
 * The logic lives in learn.flink.ch05.ClassifyLateness; the watermark strategy in Common.orderWatermarks()
 * (shared with chapters 6 and 9).
 *
 * Kafka Dev Studio: topic "orders". Send these ONE BY ONE and watch the log lines and the two outputs.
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
        env.setParallelism(1); // one subtask, so there is one watermark to follow

        SingleOutputStreamOperator<OrderTiming> onTime = Common.orders(env, "ch05")
              .assignTimestampsAndWatermarks(Common.orderWatermarks()).name("watermarks").uid("watermarks") // right after the source
              .process(new ClassifyLateness()).name("classify-lateness").uid("classify-lateness");

        onTime.print("on-time").name("print-on-time");
        onTime.getSideOutput(ClassifyLateness.LATE).print("LATE").name("print-late");

        env.execute("ch05-watermarks");
    }
}
