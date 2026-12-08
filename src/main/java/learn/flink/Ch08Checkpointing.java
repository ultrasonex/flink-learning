package learn.flink;

import learn.flink.Common.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Chapter 8: checkpoints, restarts and exactly-once.
 * Running totals per customer (keyed state) are checkpointed every 5 s. Results go to Kafka topic "totals"
 * with EXACTLY_ONCE: records become visible to read_committed consumers only when a checkpoint completes.
 *
 * Experiment 1 (works locally and in Docker): send a message with customer "crash". The job fails ONCE,
 * restarts from the last checkpoint, and the totals continue where the checkpoint left them.
 *   {"orderId":"o1","customer":"alice","amount":10,"ts":1000}
 *   {"orderId":"o2","customer":"alice","amount":10,"ts":2000}
 *   (wait > 5 s for a checkpoint)
 *   {"orderId":"x","customer":"crash","amount":0,"ts":3000}
 *   {"orderId":"o3","customer":"alice","amount":10,"ts":4000}   -> alice total=30.0, not 10.0
 *
 * Experiment 2 (Docker): docker compose kill one taskmanager while the job runs, then watch the UI restart it.
 * Experiment 3 (Docker): savepoint and resume. Commands are in README.md.
 */
public class Ch08Checkpointing {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();
        env.configure(Configuration.fromMap(Map.of(
                "restart-strategy.type", "fixed-delay",
                "restart-strategy.fixed-delay.attempts", "3",
                "restart-strategy.fixed-delay.delay", "2 s",
                // keep the last checkpoint when you cancel, so you can restart from it with -s
                "execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION")));
        env.enableCheckpointing(5_000); // exactly-once mode is the default

        Common.orders(env, "ch08")
              .keyBy(o -> o.getCustomer())
              .process(new TotalWithCrash())
              .sinkTo(Common.kafkaSink("totals", DeliveryGuarantee.EXACTLY_ONCE)) // transactional producer
              .name("totals-to-kafka");

        env.execute("ch08-checkpointing");
    }

    /** Fails on "crash" once per JVM (static flag), so the restarted job gets past the same message. */
    @Slf4j
    static class TotalWithCrash extends KeyedProcessFunction<String, Order, String> {
        static volatile boolean crashed = false;
        private transient ValueState<Double> total;

        @Override
        public void open(OpenContext ctx) {
            total = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Types.DOUBLE));
        }

        @Override
        public void processElement(Order o, Context ctx, Collector<String> out) throws Exception {
            if ("crash".equals(o.getCustomer()) && !crashed) {
                crashed = true;
                throw new RuntimeException("Boom! Simulated failure. Watch the job restart from the last checkpoint.");
            }
            double t = (total.value() == null ? 0 : total.value()) + o.getAmount();
            total.update(t);
            String line = o.getCustomer() + " total=" + t;
            log.info(line); // TaskManager log: web UI -> Task Managers -> Logs
            out.collect(line);
        }
    }
}
