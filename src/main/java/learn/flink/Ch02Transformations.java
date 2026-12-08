package learn.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

/**
 * Chapter 2: stateless transformations: map, filter, flatMap, and a first keyBy + sum (word count).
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
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        env.fromSource(Common.kafkaSource("words", "ch02"), WatermarkStrategy.noWatermarks(), "words").setParallelism(1)
           // flatMap: 1 line in -> 0..n words out
           .flatMap((String line, Collector<String> out) -> {
               String text = line;
               if (line.startsWith("{")) { Sentence s = Common.parse(line, Sentence.class); text = s == null || s.text == null ? "" : s.text; }
               for (String w : text.toLowerCase().split("\\W+")) out.collect(w);
           }).returns(Types.STRING).name("split")
           // filter: keep or drop
           .filter(w -> w.length() > 2).name("drop-short")
           // map: 1 in -> 1 out. Lambdas lose generic types, so tell Flink with returns(...)
           .map(w -> Tuple2.of(w, 1)).returns(Types.TUPLE(Types.STRING, Types.INT)).name("pair")
           // keyBy + sum: running count per word (this is stateful, more in chapter 4)
           .keyBy(t -> t.f0)
           .sum(1)
           .print();

        env.execute("ch02-transformations");
    }

    /** {"text": "..."}: the shape Kafka Dev Studio's Faker template produces. */
    public static class Sentence {
        public String text;
    }
}
