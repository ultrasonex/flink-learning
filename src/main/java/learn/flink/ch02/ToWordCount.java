package learn.flink.ch02;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;

/** map: exactly one output per input, word -> (word, 1). A class with generic types needs no returns(...) hint. */
public class ToWordCount implements MapFunction<String, Tuple2<String, Integer>> {

    @Override
    public Tuple2<String, Integer> map(String word) {
        return Tuple2.of(word, 1);
    }
}
