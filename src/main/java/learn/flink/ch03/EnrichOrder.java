package learn.flink.ch03;

import learn.flink.Common;
import learn.flink.Common.Order;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;

/**
 * map: Order -> enriched JSON string with a "tier" field. This is the last step before the Kafka sink,
 * so its log lines show exactly what will be written.
 * The JSON is built by Jackson (Common.toJson), so names containing quotes or other special characters stay valid JSON.
 *
 * Logs go to the TaskManager log: web UI -> Task Managers -> (pick one) -> Logs, or: docker compose logs -f taskmanager
 * Per-record INFO logging is for learning; in production use DEBUG for per-record lines.
 */
@Slf4j
public class EnrichOrder extends RichMapFunction<Order, String> {

    private final double bigOrderAmount;
    private transient int subtask; // set in open(), on the TaskManager

    public EnrichOrder(double bigOrderAmount) {
        this.bigOrderAmount = bigOrderAmount;
    }

    @Override
    public void open(OpenContext ctx) {
        subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() + 1; // 1-based, like the "1>" print prefix
        log.info("[enrich {}] started, big order threshold = {}", subtask, bigOrderAmount);
    }

    @Override
    public String map(Order o) {
        // {} placeholders: the message is only built if the level is enabled (no string concatenation cost)
        log.info("[enrich {}] received {}", subtask, o);

        String tier = o.getAmount() >= bigOrderAmount ? "big" : "small";
        if ("big".equals(tier)) log.warn("[enrich {}] big order {} for {}: {}", subtask, o.getOrderId(), o.getCustomer(), o.getAmount());

        String json = Common.toJson(new EnrichedOrder(o.getOrderId(), o.getCustomer(), o.getAmount(), tier));
        log.info("[enrich {}] writing to orders-enriched: {}", subtask, json);
        return json;
    }

    /** Output shape written to "orders-enriched". Jackson writes it through the Lombok getters. */
    @Data
    @AllArgsConstructor
    public static class EnrichedOrder {
        private String orderId;
        private String customer;
        private double amount;
        private String tier;
    }
}
