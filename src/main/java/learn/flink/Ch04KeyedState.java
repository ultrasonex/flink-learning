package learn.flink;

import learn.flink.Common.Order;
import learn.flink.ch04.CustomerStats;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Chapter 4: keyBy + keyed state. Each customer gets its own ValueState, ListState and MapState,
 * stored and checkpointed by Flink. The logic lives in learn.flink.ch04.CustomerStats.
 *
 * Kafka Dev Studio: topic "orders". Send:
 *   {"orderId":"o1","customer":"alice","amount":10,"ts":1000}
 *   {"orderId":"o2","customer":"bob","amount":5,"ts":2000}
 *   {"orderId":"o3","customer":"alice","amount":20,"ts":3000}
 *   {"orderId":"o3","customer":"alice","amount":20,"ts":3000}   <- duplicate: dropped, WARN in the log
 * Expected: CustomerSummary(customer=alice, total=30.0, lastAmounts=[10.0, 20.0], asOfEventTs=3000, updatedAt=<now>) ...
 * Note the "1>" / "2>" prefix: the same customer always lands on the same subtask.
 */
public class Ch04KeyedState {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        Common.orders(env, "ch04")
              .keyBy(Order::getCustomer)                                   // same customer -> same subtask -> same state
              .process(new CustomerStats()).name("customer-stats").uid("customer-stats")
              .print().name("print");

        env.execute("ch04-keyed-state");
    }
}
