package learn.flink.ch04;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/** Output of CustomerStats: one line per accepted order. A Flink POJO (public, no-arg constructor, getters/setters). */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CustomerSummary {
    private String customer;
    private double total;
    private List<Double> lastAmounts;
    private long asOfEventTs; // event time: ts of the order that produced this state (when it happened)
    private long updatedAt;   // processing time: wall clock when Flink updated the state (when it was computed)
}
