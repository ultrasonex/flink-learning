package learn.flink.ch02;

import learn.flink.Common;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * flatMap: one Kafka message in, zero or more lower-case words out.
 * Accepts {"text": "..."} (Kafka Dev Studio's Faker template) or a plain text line.
 * Bad JSON produces no words instead of failing the job.
 */
public class SplitWords implements FlatMapFunction<String, String> {

    @Override
    public void flatMap(String message, Collector<String> out) {
        for (String word : textOf(message).toLowerCase().split("\\W+")) {
            if (!word.isEmpty()) out.collect(word);
        }
    }

    private static String textOf(String message) {
        if (!message.startsWith("{")) return message;
        Sentence s = Common.parse(message, Sentence.class);
        return s == null || s.text == null ? "" : s.text;
    }

    /** Message shape: {"text": "..."}. */
    public static class Sentence {
        public String text;
    }
}
