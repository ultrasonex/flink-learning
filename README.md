# flink-learning

**Course site: https://ultrasonex.github.io/flink-learning/**

Hands-on Apache Flink **2.3.1** course in Java (Amazon Corretto 17). Each chapter in
[`src/main/java/learn/flink`](src/main/java/learn/flink) is a runnable job. The course site is in
[`docs/index.html`](docs/index.html) and is served by GitHub Pages, with an animation for every concept.

## Setup
```bash
sdk install java 17.0.21.1.2-amzn   # SDKMAN, or: brew install --cask corretto@17
brew install maven
```
Start Kafka Dev Studio (`kds start`, broker `localhost:19092`), then create the topics:
```bash
for t in orders orders-enriched words payments threshold totals; do
  docker exec kds-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic $t --partitions 1 --replication-factor 1
done
```

## Java version
Any JDK 17 or newer works (17, 21 and 25 tested). The build always produces Java 17 bytecode, so one jar runs everywhere.
```bash
sdk use java 25.0.5.1+2-tem            # switch your local JDK (SDKMAN); nothing else to change
FLINK_JAVA=21 docker compose up -d     # run the Docker cluster on Java 21 (17 or 21; default 17)
mvn -q package -Djava.release=21       # only if you want Java 21 language features; the cluster must then be 21 too
```

## Test data with Faker (Kafka Dev Studio)
Produce panel, **Custom JSON** tab, batch size 1, interval 1000 ms, **Start**:

| Topic | Template |
|---|---|
| `orders` | `{"orderId":"{{pick:o1,o2,o3,o4,o5}}","customer":"{{pick:alice,bob,carol}}","amount":"{{float:1-2000}}","ts":"{{ts}}"}` |
| `payments` | `{"orderId":"{{pick:o1,o2,o3,o4,o5}}","method":"{{pick:card,cash,paypal}}","ts":"{{ts}}"}` |
| `words` | `{"text":"{{sentence}}"}` |

`{{ts}}` is the current time, so Faker data is live event time. For exact watermark, lateness and crash
experiments, use the hand-written messages in each class's header, and restart the job between the two kinds of data.

## Run from IntelliJ
Open the folder, set the Project SDK to a JDK 17+, then click ▶ next to any chapter's `main()`.
The `ide` Maven profile turns on automatically in IntelliJ and puts the Flink jars on the classpath.
If you get `NoClassDefFoundError: org/apache/flink/...`, click **Reload All Maven Projects** in the Maven tool window.
The data classes use Lombok: keep the Lombok plugin enabled and accept "Enable annotation processing".
Web UI while running: http://localhost:8082. Build jars for Docker from a terminal (`mvn package`) to keep them slim.

## Run a chapter
Local MiniCluster (one JVM, web UI on http://localhost:8082):
```bash
mvn -q compile exec:exec -Dmain=learn.flink.Ch03KafkaIO
mvn -q compile exec:exec -Dmain=learn.flink.Ch06Windows -Dargs=sliding
```
Docker session cluster (JobManager + 2 TaskManagers, UI on http://localhost:8081):
```bash
docker compose up -d
mvn -q package
docker compose exec jobmanager flink run -d -c learn.flink.Ch03KafkaIO /opt/flink-learning/target/flink-learning.jar
docker compose logs -f taskmanager          # print() output
```

| Chapter | Class | Topics |
|---|---|---|
| 1 How a job runs | `Ch01HelloFlink` | none |
| 2 Transformations | `Ch02Transformations` | `words` |
| 3 Kafka in/out | `Ch03KafkaIO` | `orders` → `orders-enriched` |
| 4 Keyed state | `Ch04KeyedState` | `orders` |
| 5 Watermarks | `Ch05Watermarks` | `orders` |
| 6 Windows | `Ch06Windows` | `orders` |
| 7 Process functions | `Ch07ProcessFunction` | `orders` |
| 8 Checkpoints | `Ch08Checkpointing` | `orders` → `totals` |
| 9 Joins | `Ch09Joins`, `Ch09Broadcast` | `orders`, `payments`, `threshold` |
| 10 SQL | `Ch10Sql` | `orders` |
| 11 Flink 2 / ForSt | `Ch11ForStState` | `orders` |

Each class's header comment lists the messages to paste and the expected output.
