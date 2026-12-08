package learn.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

/**
 * Chapter 10: Flink SQL. The same tumbling window as chapter 6, as SQL.
 * The planner turns the query into the same kind of dataflow graph you built by hand.
 *
 * Kafka Dev Studio: topic "orders". Send the chapter 6 messages. Results print as +I rows when windows close.
 */
public class Ch10Sql {
    public static void main(String[] args) {
        TableEnvironment t = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        t.getConfig().set("parallelism.default", "1");
        t.getConfig().set("table.exec.source.idle-timeout", "5 s");

        t.executeSql("""
            CREATE TABLE orders (
              orderId  STRING,
              customer STRING,
              amount   DOUBLE,
              ts       BIGINT,
              et AS TO_TIMESTAMP_LTZ(ts, 3),
              WATERMARK FOR et AS et - INTERVAL '5' SECOND
            ) WITH (
              'connector' = 'kafka',
              'topic' = 'orders',
              'properties.bootstrap.servers' = '%s',
              'properties.group.id' = 'ch10',
              'scan.startup.mode' = 'latest-offset',
              'format' = 'json',
              'json.ignore-parse-errors' = 'true'
            )""".formatted(Common.BROKERS));

        t.executeSql("""
            CREATE TABLE window_totals (
              window_start TIMESTAMP(3), window_end TIMESTAMP(3), customer STRING, total DOUBLE, orders BIGINT
            ) WITH ('connector' = 'print')""");

        // See the plan the optimizer produced:
        System.out.println(t.explainSql("SELECT customer, SUM(amount) FROM orders GROUP BY customer"));

        t.executeSql("""
            INSERT INTO window_totals
            SELECT window_start, window_end, customer, SUM(amount), COUNT(*)
            FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(et), INTERVAL '10' SECOND))
            GROUP BY window_start, window_end, customer""");
    }
}
