package bd31;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;

/**
 * Kafka Streams version of the benchmark query: trips-in -> TripTransform -> trips-out.
 * --threads N is the number of stream threads of this single JVM (the "instances" of the laptop set-up).
 * Delivery guarantee: at-least-once (Streams default), the same level as the Spark runs.
 */
public final class KafkaStreamsTripJob {
    public static void main(String[] argv) throws Exception {
        Args a = Args.parse(argv);
        String in = a.get("in-topic", "trips-in");
        String out = a.get("out-topic", "trips-out");
        long durationS = a.getLong("duration", 0);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, a.get("app-id", "bd31-kstreams"));
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, a.get("bootstrap", "kafka:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, a.getInt("threads", 1));
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, a.getInt("commit-interval-ms", 1000));
        props.put(StreamsConfig.STATE_DIR_CONFIG, a.get("state-dir", "/tmp/kstreams"));
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");

        StreamsBuilder builder = new StreamsBuilder();
        builder.<String, String>stream(in).mapValues(TripTransform::transform).to(out);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        CountDownLatch done = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(5));
            done.countDown();
        }));
        streams.setUncaughtExceptionHandler(e -> {
            e.printStackTrace();
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
        });
        streams.start();
        System.out.println("[bd31] started: engine=kafka-streams threads=" + props.get(StreamsConfig.NUM_STREAM_THREADS_CONFIG));
        if (durationS > 0) {
            Thread.sleep(durationS * 1000);
            streams.close(Duration.ofSeconds(5));
            System.out.println("[bd31] stopped");
        } else {
            done.await();
        }
    }
}
