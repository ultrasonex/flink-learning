package learn.flink.ch02;

import org.apache.flink.api.common.functions.FilterFunction;

/** filter: keep words with at least {@code min} characters. The setting travels with the function to every TaskManager. */
public class MinLength implements FilterFunction<String> {
    private final int min;

    public MinLength(int min) {
        this.min = min;
    }

    @Override
    public boolean filter(String word) {
        return word.length() >= min;
    }
}
