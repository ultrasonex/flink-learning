package learn.flink.ch06;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * Runs when a window fires. Receives the single SumCount result (not every order) and adds what only the
 * window knows: its key, start, end, and the clocks at fire time.
 * Logs go to the TaskManager log (web UI -> Task Managers -> Logs).
 */
@Slf4j
public class DescribeWindow extends ProcessWindowFunction<SumCount.Acc, WindowTotal, String, TimeWindow> {

    @Override
    public void process(String customer, Context ctx, Iterable<SumCount.Acc> results, Collector<WindowTotal> out) {
        SumCount.Acc r = results.iterator().next();        // with aggregate() there is exactly one element
        TimeWindow w = ctx.window();
        long watermark = ctx.currentWatermark();
        long emittedAt = ctx.currentProcessingTime();

        log.info("[window {}] {} [{},{}) sum={} count={} fired at watermark {}",
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() + 1,
                customer, w.getStart(), w.getEnd(), r.getSum(), r.getCount(), watermark);

        out.collect(new WindowTotal(customer, w.getStart(), w.getEnd(), r.getSum(), r.getCount(), watermark, emittedAt));
    }
}
