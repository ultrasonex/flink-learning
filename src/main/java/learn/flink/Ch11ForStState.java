package learn.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Map;

/**
 * Chapter 11: Flink 2 disaggregated state. Same CustomerStats function as chapter 4, but on the ForSt state backend.
 * ForSt keeps the primary copy of state in a (remote) file system with a local cache, so TaskManagers
 * hold less on local disk and recover and rescale faster. Here the "remote" store is a local directory.
 *
 * Kafka Dev Studio: topic "orders", same messages as chapter 4. Then look in /tmp/flink-forst (or ./checkpoints in Docker).
 */
public class Ch11ForStState {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();
        env.configure(Configuration.fromMap(Map.of(
                "state.backend.type", "forst",
                "state.backend.forst.primary-dir", "file:///tmp/flink-checkpoints/forst")));
        env.enableCheckpointing(5_000);

        Common.orders(env, "ch11")
              .keyBy(o -> o.getCustomer())
              .process(new learn.flink.ch04.CustomerStats())
              .print();

        env.execute("ch11-forst-state");
    }
}
