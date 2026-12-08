package learn.flink;

import learn.flink.Common.Order;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Chapter 4: keyBy + keyed state. Each customer gets its own state, stored and checkpointed by Flink.
 *
 * Kafka Dev Studio: topic "orders". Send:
 *   {"orderId":"o1","customer":"alice","amount":10,"ts":1000}
 *   {"orderId":"o2","customer":"bob","amount":5,"ts":2000}
 *   {"orderId":"o3","customer":"alice","amount":20,"ts":3000}
 * Expected: alice total=30.0 last3=[10.0, 20.0], bob total=5.0 ...
 * Note the "1>" / "2>" prefix: the same customer always lands on the same subtask.
 */
public class Ch04KeyedState {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        Common.orders(env, "ch04")
              .keyBy(o -> o.getCustomer())
              .process(new RunningTotal())
              .print();

        env.execute("ch04-keyed-state");
    }

    static class RunningTotal extends KeyedProcessFunction<String, Order, String> {
        private transient ValueState<Double> total;     // one number per key
        private transient ListState<Double> lastAmounts; // a list per key

        @Override
        public void open(OpenContext ctx) {
            ValueStateDescriptor<Double> totalDesc = new ValueStateDescriptor<>("total", Types.DOUBLE);
            // TTL: forget a customer that has been quiet for 1 hour
            totalDesc.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofHours(1)).build());
            total = getRuntimeContext().getState(totalDesc);
            lastAmounts = getRuntimeContext().getListState(new ListStateDescriptor<>("last", Types.DOUBLE));
        }

        @Override
        public void processElement(Order o, Context ctx, Collector<String> out) throws Exception {
            // state.value() is automatically scoped to the current key (ctx.getCurrentKey())
            double t = (total.value() == null ? 0 : total.value()) + o.getAmount();
            total.update(t);

            lastAmounts.add(o.getAmount());
            java.util.List<Double> keep = new java.util.ArrayList<>();
            lastAmounts.get().forEach(keep::add);
            if (keep.size() > 3) keep = keep.subList(keep.size() - 3, keep.size());
            lastAmounts.update(keep);

            out.collect(ctx.getCurrentKey() + " total=" + t + " last3=" + keep);
        }
    }
}
