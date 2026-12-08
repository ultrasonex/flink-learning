package learn.flink;

import learn.flink.Common.Order;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Chapter 7: KeyedProcessFunction = state + timers + side outputs. The lowest-level, most flexible operator.
 * Rule: a customer that places no order for 15 s gets an "inactive" alert (processing-time timer).
 * Orders of 1000 or more are also sent to a "big-orders" side output.
 *
 * Kafka Dev Studio: topic "orders". Send one order for alice, wait 15 s, see the alert.
 * Send again within 15 s and the timer is pushed back (the old one is deleted).
 *   {"orderId":"o1","customer":"alice","amount":10,"ts":1000}
 *   {"orderId":"o2","customer":"bob","amount":5000,"ts":2000}   <- also shows up as big-order
 */
public class Ch07ProcessFunction {
    static final OutputTag<Order> BIG = new OutputTag<>("big-orders") {};
    static final long TIMEOUT_MS = 15_000;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        SingleOutputStreamOperator<String> alerts = Common.orders(env, "ch07")
                .keyBy(o -> o.getCustomer())
                .process(new InactivityAlert());

        alerts.print("main");
        alerts.getSideOutput(BIG).print("big-order");

        env.execute("ch07-process-function");
    }

    static class InactivityAlert extends KeyedProcessFunction<String, Order, String> {
        private transient ValueState<Long> timer; // the timer we registered, so we can delete it

        @Override
        public void open(OpenContext ctx) {
            timer = getRuntimeContext().getState(new ValueStateDescriptor<>("timer", Types.LONG));
        }

        @Override
        public void processElement(Order o, Context ctx, Collector<String> out) throws Exception {
            if (o.getAmount() >= 1000) ctx.output(BIG, o);

            if (timer.value() != null) ctx.timerService().deleteProcessingTimeTimer(timer.value());
            long fireAt = ctx.timerService().currentProcessingTime() + TIMEOUT_MS;
            ctx.timerService().registerProcessingTimeTimer(fireAt);
            timer.update(fireAt);
            out.collect(ctx.getCurrentKey() + " ordered " + o.getAmount() + ", alert armed for +15s");
        }

        @Override
        public void onTimer(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
            out.collect("ALERT: " + ctx.getCurrentKey() + " inactive for 15s");
            timer.clear();
        }
    }
}
