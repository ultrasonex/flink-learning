package learn.flink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Chapter 1: your first job. No Kafka needed.
 * Shows: environment -> source -> transformation -> sink -> execute().
 * Nothing runs until execute(): the code above it only BUILDS the dataflow graph.
 *
 * Run locally: mvn -q compile exec:java -Dexec.mainClass=learn.flink.Ch01HelloFlink
 * Output lines look like "1> HELLO" and the number is the parallel subtask that printed it.
 */
public class Ch01HelloFlink {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = Common.env();

        DataStream<String> words = env.fromData("hello", "flink", "streams", "are", "fun");

        words.map(String::toUpperCase)
             .name("to-upper")
             .print();

        // Prints the job graph as JSON. Paste it into https://flink.apache.org/visualizer/ to see it.
        System.out.println(env.getExecutionPlan());

        env.execute("ch01-hello-flink");
    }
}
