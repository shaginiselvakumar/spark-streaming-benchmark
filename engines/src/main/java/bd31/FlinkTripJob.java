package bd31;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Flink version of the benchmark query: trips-in -> TripTransform -> trips-out.
 * Runs in Flink's local mini cluster inside one JVM; --parallelism N is the number of parallel
 * subtasks (the "instances" of the laptop set-up). Checkpointing is on so that the consumer
 * offsets are committed to Kafka and a restarted job continues where it stopped. The sink is
 * at-least-once, the same level as the Spark runs.
 */
public final class FlinkTripJob {
    /** Serializable wrapper around the shared query. */
    public static final class Transform implements MapFunction<String, String> {
        @Override
        public String map(String value) {
            return TripTransform.transform(value);
        }
    }

    public static void main(String[] argv) throws Exception {
        Args a = Args.parse(argv);
        String bootstrap = a.get("bootstrap", "kafka:9092");
        String in = a.get("in-topic", "trips-in");
        String out = a.get("out-topic", "trips-out");
        long durationS = a.getLong("duration", 0);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(a.getInt("parallelism", 1));
        env.enableCheckpointing(a.getLong("checkpoint-interval-ms", 1000));

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(in)
                .setGroupId(a.get("group-id", "bd31-flink"))
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperty("commit.offsets.on.checkpoint", "true")
                .build();

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(out)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-in")
                .map(new Transform());
        stream.sinkTo(sink);

        System.out.println("[bd31] started: engine=flink parallelism=" + env.getParallelism());
        if (durationS > 0) {
            JobClient client = env.executeAsync("bd31-flink");
            Thread.sleep(durationS * 1000);
            client.cancel().get();
            System.out.println("[bd31] stopped");
            System.exit(0);
        } else {
            env.execute("bd31-flink");
        }
    }
}
