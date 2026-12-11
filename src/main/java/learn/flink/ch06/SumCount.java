package learn.flink.ch06;

import learn.flink.Common.Order;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Incremental aggregation: each window keeps ONE small accumulator (sum, count) and folds every order into it
 * as it arrives, instead of buffering all orders until the window fires.
 */
public class SumCount implements AggregateFunction<Order, SumCount.Acc, SumCount.Acc> {

    /** The accumulator, stored in window state. A Lombok POJO, so Flink serializes it efficiently. */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Acc {
        private double sum;
        private long count;
    }

    @Override
    public Acc createAccumulator() {           // called when the first order of a window arrives
        return new Acc();
    }

    @Override
    public Acc add(Order o, Acc acc) {         // called for every order
        acc.setSum(acc.getSum() + o.getAmount());
        acc.setCount(acc.getCount() + 1);
        return acc;
    }

    @Override
    public Acc getResult(Acc acc) {            // called when the window fires
        return acc;
    }

    @Override
    public Acc merge(Acc a, Acc b) {           // called when session windows merge
        return new Acc(a.getSum() + b.getSum(), a.getCount() + b.getCount());
    }
}
