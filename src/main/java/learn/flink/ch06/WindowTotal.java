package learn.flink.ch06;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * One window result. The window [windowStart, windowEnd) is the event-time period the total covers.
 * With allowedLateness the same (customer, windowStart) can be emitted again with a corrected total:
 * downstream should upsert by that pair, not append.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class WindowTotal {
    private String customer;
    private long windowStart;  // event time, inclusive
    private long windowEnd;    // event time, exclusive
    private double sum;
    private long count;
    private long watermark;    // event-time clock when the window fired
    private long emittedAt;    // processing time: wall clock when the result was produced
}
