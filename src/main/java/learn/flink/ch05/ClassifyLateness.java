package learn.flink.ch05;

import learn.flink.Common.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Compares each order's event time with the current watermark.
 * On-time orders go to the main output; late orders go to the LATE side output instead of being mixed in or lost.
 *
 * "Late" means: ts <= watermark, i.e. Flink already said "no more events at or before this time will come".
 * The watermark read here is the one in effect before this record (watermarks travel after records).
 * Logs go to the TaskManager log (web UI -> Task Managers -> Logs).
 */
@Slf4j
public class ClassifyLateness extends ProcessFunction<Order, Order> {

    /** Side output for late orders. Anonymous subclass ({}) so Flink can see the Order type at runtime. */
    public static final OutputTag<Order> LATE = new OutputTag<>("late-orders") {};

    private transient int subtask;

    @Override
    public void open(OpenContext ctx) {
        subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() + 1;
        log.info("[lateness {}] started", subtask);
    }

    @Override
    public void processElement(Order o, Context ctx, Collector<Order> out) {
        long eventTs = ctx.timestamp();                          // set by the WatermarkStrategy's timestamp assigner
        long watermark = ctx.timerService().currentWatermark();  // Long.MIN_VALUE until the first watermark

        if (watermark == Long.MIN_VALUE) {
            log.info("[lateness {}] {} ts={} watermark=none yet -> on time", subtask, o.getOrderId(), eventTs);
            out.collect(o);
        } else if (eventTs <= watermark) {
            log.warn("[lateness {}] {} ts={} watermark={} -> LATE by {} ms", subtask, o.getOrderId(), eventTs, watermark, watermark - eventTs);
            ctx.output(LATE, o);
        } else {
            log.info("[lateness {}] {} ts={} watermark={} -> on time, {} ms ahead", subtask, o.getOrderId(), eventTs, watermark, eventTs - watermark);
            out.collect(o);
        }
    }
}
