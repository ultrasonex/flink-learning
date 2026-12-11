package learn.flink;

import learn.flink.Common.Order;
import learn.flink.ch06.DescribeWindow;
import learn.flink.ch06.SumCount;
import learn.flink.ch06.WindowTotal;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * Chapter 6: windows. Pick one with the first argument: tumbling (default), sliding, session.
 *   mvn -q compile exec:exec -Dmain=learn.flink.Ch06Windows -Dargs=sliding
 * The logic lives in learn.flink.ch06: SumCount (incremental aggregate), DescribeWindow (window metadata), WindowTotal (output).
 *
 * Kafka Dev Studio: topic "orders". Send one at a time:
 *   {"orderId":"1","customer":"alice","amount":10,"ts":1000}
 *   {"orderId":"2","customer":"alice","amount":20,"ts":4000}
 *   {"orderId":"3","customer":"bob","amount":5,"ts":8000}
 *   {"orderId":"4","customer":"alice","amount":30,"ts":12000}
 *   {"orderId":"5","customer":"alice","amount":1,"ts":16000}   <- watermark 10999: [0,10000) fires for alice and bob
 *   {"orderId":"6","customer":"alice","amount":7,"ts":6000}    <- late, but within 5 s allowed lateness: [0,10000) fires AGAIN, sum 37
 *   {"orderId":"7","customer":"alice","amount":1,"ts":30000}   <- watermark 24999: [10000,20000) fires
 *   {"orderId":"8","customer":"alice","amount":99,"ts":2000}   <- too late even with allowed lateness: side output
 */
public class Ch06Windows {
    static final Duration ALLOWED_LATENESS = Duration.ofSeconds(5);
    static final OutputTag<Order> TOO_LATE = new OutputTag<>("too-late") {};

    public static void main(String[] args) throws Exception {
        String type = args.length > 0 ? args[0] : "tumbling";
        StreamExecutionEnvironment env = Common.env();

        SingleOutputStreamOperator<WindowTotal> totals = Common.ordersWithEventTime(env, "ch06")
                .keyBy(Order::getCustomer)
                .window(windows(type))
                .allowedLateness(ALLOWED_LATENESS)      // keep window state 5 s past the end, re-fire on late orders
                .sideOutputLateData(TOO_LATE)           // later than that: side output instead of silently dropped
                .aggregate(new SumCount(), new DescribeWindow()).name("window-totals").uid("window-totals");

        totals.print("window").name("print-windows");
        totals.getSideOutput(TOO_LATE).print("too-late").name("print-too-late");

        env.execute("ch06-windows-" + type);
    }

    /** The window assigner decides which window(s) each order belongs to. */
    static WindowAssigner<Object, TimeWindow> windows(String type) {
        return switch (type) {
            case "sliding" -> SlidingEventTimeWindows.of(Duration.ofSeconds(10), Duration.ofSeconds(5)); // size 10 s, every 5 s
            case "session" -> EventTimeSessionWindows.withGap(Duration.ofSeconds(5));                   // closes after 5 s quiet
            default -> TumblingEventTimeWindows.of(Duration.ofSeconds(10));                               // fixed 10 s, no overlap
        };
    }
}
