package learn.flink;

import learn.flink.Common.Order;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * Chapter 6: windows. Pick one with the first argument: tumbling (default), sliding, session.
 *   mvn -q compile exec:java -Dexec.mainClass=learn.flink.Ch06Windows -Dexec.args=sliding
 *
 * Kafka Dev Studio: topic "orders". Send:
 *   {"orderId":"1","customer":"alice","amount":10,"ts":1000}
 *   {"orderId":"2","customer":"alice","amount":20,"ts":4000}
 *   {"orderId":"3","customer":"bob","amount":5,"ts":8000}
 *   {"orderId":"4","customer":"alice","amount":30,"ts":12000}
 *   {"orderId":"5","customer":"alice","amount":1,"ts":30000}   <- moves the watermark to 24999, windows up to 20 s fire
 *   {"orderId":"6","customer":"alice","amount":99,"ts":2000}   <- too late even with 5 s allowed lateness: side output
 * Tumbling 10 s expected: [0,10000) alice sum=30 count=2, bob sum=5 count=1, [10000,20000) alice sum=30 count=1.
 */
public class Ch06Windows {
    static final OutputTag<Order> LATE = new OutputTag<>("late") {};

    public static void main(String[] args) throws Exception {
        String type = args.length > 0 ? args[0] : "tumbling";
        StreamExecutionEnvironment env = Common.env();

        var keyed = Common.ordersWithEventTime(env, "ch06").keyBy(o -> o.getCustomer());
        var windowed = switch (type) {
            case "sliding" -> keyed.window(SlidingEventTimeWindows.of(Duration.ofSeconds(10), Duration.ofSeconds(5)));
            case "session" -> keyed.window(EventTimeSessionWindows.withGap(Duration.ofSeconds(5)));
            default -> keyed.window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)));
        };

        SingleOutputStreamOperator<String> result = windowed
                .allowedLateness(Duration.ofSeconds(5)) // window state kept 5 s past the end for late updates
                .sideOutputLateData(LATE)               // anything later than that goes here
                // aggregate() keeps one small accumulator per window (cheap);
                // the ProcessWindowFunction adds window metadata at fire time.
                .aggregate(new SumCount(), new Describe());

        result.print("window");
        result.getSideOutput(LATE).print("late");

        env.execute("ch06-windows-" + type);
    }

    /** Accumulator = {sum, count}. */
    static class SumCount implements AggregateFunction<Order, double[], double[]> {
        public double[] createAccumulator() { return new double[2]; }
        public double[] add(Order o, double[] acc) { acc[0] += o.getAmount(); acc[1]++; return acc; }
        public double[] getResult(double[] acc) { return acc; }
        public double[] merge(double[] a, double[] b) { return new double[]{a[0] + b[0], a[1] + b[1]}; } // needed by session windows
    }

    static class Describe extends ProcessWindowFunction<double[], String, String, TimeWindow> {
        @Override
        public void process(String key, Context ctx, Iterable<double[]> in, Collector<String> out) {
            double[] r = in.iterator().next();
            out.collect(String.format("[%d,%d) %s sum=%.1f count=%d", ctx.window().getStart(), ctx.window().getEnd(), key, r[0], (long) r[1]));
        }
    }
}
