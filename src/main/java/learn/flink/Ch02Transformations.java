package learn.flink;

import learn.flink.ch02.MinLength;
import learn.flink.ch02.SplitWords;
import learn.flink.ch02.ToWordCount;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Chapter 2: stateless transformations (flatMap, filter, map) plus a first keyBy + sum: word count.
 * Laid out like a production job: main() only wires source -> logic -> sink, the logic lives in
 * wordCounts(), and each step is its own testable class in package learn.flink.ch02.
 *
 * Kafka Dev Studio: topic "words" (1 partition). Producer, Custom JSON tab, Start with interval 1000 ms:
 *   {"text":"{{sentence}}"}
 * Or send your own lines, as JSON or as plain text:
 *   {"text":"the quick brown fox"}
 *   the lazy dog
 * Expected output: running counts like (the,1) (the,2) (fox,2) ...
 * Words of 2 letters or less are filtered out.
 */
public class Ch02Transformations {
    static final int MIN_WORD_LENGTH = 3;

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        DataStream<String> lines = env
                .fromSource(Common.kafkaSource("words", "ch02"), WatermarkStrategy.noWatermarks(), "words")
                .setParallelism(1)
                .uid("words-source");

        wordCounts(lines).print().name("print");

        env.execute("ch02-transformations");
    }

    /**
     * The business logic, independent of where data comes from or goes to, so a test can feed it any stream.
     * uid() gives each operator a stable id: savepoints map state by uid, so keep it when you change the code.
     */
    public static DataStream<Tuple2<String, Integer>> wordCounts(DataStream<String> lines) {
        return lines
                .flatMap(new SplitWords()).name("split-words").uid("split-words")         // 1 line -> 0..n words
                .filter(new MinLength(MIN_WORD_LENGTH)).name("min-length").uid("min-length") // keep or drop
                .map(new ToWordCount()).name("to-pair").uid("to-pair")                     // word -> (word, 1)
                .keyBy(pair -> pair.f0)                                                     // same word -> same subtask
                .sum(1).name("count").uid("count");                                         // running count in state
    }
}
