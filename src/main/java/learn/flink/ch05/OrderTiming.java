package learn.flink.ch05;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Output of ClassifyLateness: an order plus the three clocks that decided whether it was late. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderTiming {
    private String orderId;
    private String customer;
    private long eventTs;      // event time: when the order happened (its ts field)
    private Long watermark;    // event-time clock of the job when it arrived; null = no watermark yet
    private long processedAt;  // processing time: wall clock when Flink handled it
}
