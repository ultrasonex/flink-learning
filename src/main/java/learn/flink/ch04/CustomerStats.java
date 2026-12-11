package learn.flink.ch04;

import learn.flink.Common.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Per-customer stats, one example of each keyed state type. Input must be keyed by customer.
 *   ValueState<Double>        total        - one value per key: the running total
 *   ListState<Double>         lastAmounts  - a list per key: the last LAST_N amounts
 *   MapState<String, Long>    seenOrders   - a map per key: orderId -> ts, to drop duplicate orders
 *
 * Every handle is scoped to the current key: while Flink processes alice, total.value() is alice's total.
 * Logs go to the TaskManager log (web UI -> Task Managers -> Logs).
 */
@Slf4j
public class CustomerStats extends KeyedProcessFunction<String, Order, CustomerSummary> {

    static final int LAST_N = 3;
    static final Duration STATE_TTL = Duration.ofHours(1); // forget customers that are quiet this long

    private transient ValueState<Double> total;
    private transient ListState<Double> lastAmounts;
    private transient MapState<String, Long> seenOrders;
    private transient int subtask;

    @Override
    public void open(OpenContext ctx) {
        // One TTL config for all three states: an entry expires STATE_TTL after its last write
        StateTtlConfig ttl = StateTtlConfig.newBuilder(STATE_TTL).build();

        ValueStateDescriptor<Double> totalDesc = new ValueStateDescriptor<>("total", Types.DOUBLE);
        totalDesc.enableTimeToLive(ttl);
        total = getRuntimeContext().getState(totalDesc);

        ListStateDescriptor<Double> lastDesc = new ListStateDescriptor<>("last-amounts", Types.DOUBLE);
        lastDesc.enableTimeToLive(ttl);
        lastAmounts = getRuntimeContext().getListState(lastDesc);

        MapStateDescriptor<String, Long> seenDesc = new MapStateDescriptor<>("seen-orders", Types.STRING, Types.LONG);
        seenDesc.enableTimeToLive(ttl); // in a MapState each entry expires on its own
        seenOrders = getRuntimeContext().getMapState(seenDesc);

        subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() + 1;
        log.info("[stats {}] started, keeping last {} amounts, state TTL {}", subtask, LAST_N, STATE_TTL);
    }

    @Override
    public void processElement(Order o, Context ctx, Collector<CustomerSummary> out) throws Exception {
        String customer = ctx.getCurrentKey();

        if (isDuplicate(o)) {
            log.warn("[stats {}] {}: duplicate order {} dropped", subtask, customer, o.getOrderId());
            return; // emit nothing, state unchanged
        }

        double newTotal = addToTotal(o.getAmount());
        List<Double> last = rememberAmount(o.getAmount());

        long updatedAt = ctx.timerService().currentProcessingTime();
        log.info("[stats {}] {}: +{} at ts={} -> total {}, last {}", subtask, customer, o.getAmount(), o.getTs(), newTotal, last);
        out.collect(new CustomerSummary(customer, newTotal, last, o.getTs(), updatedAt));
    }

    /** MapState: true if this customer already sent this orderId, otherwise remembers it. */
    private boolean isDuplicate(Order o) throws Exception {
        if (seenOrders.contains(o.getOrderId())) return true;
        seenOrders.put(o.getOrderId(), o.getTs());
        return false;
    }

    /** ValueState: read, change, write back. value() is null for a new (or expired) key. */
    private double addToTotal(double amount) throws Exception {
        Double current = total.value();
        double updated = (current == null ? 0 : current) + amount;
        total.update(updated);
        return updated;
    }

    /** ListState: get() is an Iterable, so copy, trim to the last LAST_N, and replace with update(). */
    private List<Double> rememberAmount(double amount) throws Exception {
        List<Double> amounts = new ArrayList<>();
        lastAmounts.get().forEach(amounts::add);
        amounts.add(amount);
        while (amounts.size() > LAST_N) amounts.remove(0); // drop the oldest
        lastAmounts.update(amounts);
        return amounts;
    }
}
