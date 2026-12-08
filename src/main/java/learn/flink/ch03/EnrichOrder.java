package learn.flink.ch03;

import learn.flink.Common;
import learn.flink.Common.Order;
import lombok.AllArgsConstructor;
import lombok.Data;
import org.apache.flink.api.common.functions.MapFunction;

/**
 * map: Order -> enriched JSON string with a "tier" field.
 * The JSON is built by Jackson (Common.toJson), so names containing quotes or other special characters stay valid JSON.
 */
public class EnrichOrder implements MapFunction<Order, String> {
    private final double bigOrderAmount;

    public EnrichOrder(double bigOrderAmount) {
        this.bigOrderAmount = bigOrderAmount;
    }

    @Override
    public String map(Order o) {
        return Common.toJson(new EnrichedOrder(o.getOrderId(), o.getCustomer(), o.getAmount(), o.getAmount() >= bigOrderAmount ? "big" : "small"));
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
