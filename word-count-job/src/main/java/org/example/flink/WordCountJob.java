package org.example.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;

public class WordCountJob {

    private static final Logger LOG = LoggerFactory.getLogger(WordCountJob.class);

    public static void main(String[] args) throws Exception {
        // Parse command line arguments
        Map<String, String> parameters = parseArgs(args);
        String inputTopic = parameters.getOrDefault("input-topic", "input_topic");
        String outputTopic = parameters.getOrDefault("output-topic", "output_topic");
        String kafkaBrokers = parameters.getOrDefault("kafka-brokers", "localhost:9092");

        LOG.info("Starting WordCountJob with parameters:");
        LOG.info("  Input Topic: {}", inputTopic);
        LOG.info("  Output Topic: {}", outputTopic);
        LOG.info("  Kafka Brokers: {}", kafkaBrokers);

        // Pre-flight check: Verify Kafka connectivity
        checkKafkaConnectivity(kafkaBrokers);

        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Configure Kafka Source
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBrokers)
                .setTopics(inputTopic)
                .setGroupId("my-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Configure Kafka Sink
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(kafkaBrokers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(outputTopic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build())
                .build();

        // Create a DataStream from the Kafka source
        DataStream<String> kafkaStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

        // Apply the windowed word count logic
        DataStream<String> wordCounts = WindowedWordCount.applyWindowedWordCount(kafkaStream);

        // Add the Kafka sink
        wordCounts.sinkTo(sink).name("Kafka Sink");

        // Execute the Flink job
        env.execute("Windowed WordCount Kafka Job");
    }

    private static void checkKafkaConnectivity(String kafkaBrokers) {
        for (String broker : kafkaBrokers.split(",")) {
            String[] parts = broker.trim().split(":");
            if (parts.length == 2) {
                String host = parts[0];
                int port = Integer.parseInt(parts[1]);
                try (Socket socket = new Socket()) {
                    LOG.info("Checking connectivity to Kafka broker: {}:{}", host, port);
                    socket.connect(new InetSocketAddress(host, port), 5000);
                    LOG.info("Successfully connected to Kafka broker: {}:{}", host, port);
                } catch (IOException e) {
                    LOG.error("Failed to connect to Kafka broker: {}:{} - {}", host, port, e.getMessage());
                    throw new RuntimeException("Kafka connectivity check failed for " + broker, e);
                }
            }
        }
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> parameters = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--")) {
                String[] parts = arg.substring(2).split("=", 2);
                if (parts.length == 2) {
                    parameters.put(parts[0], parts[1]);
                }
            }
        }
        return parameters;
    }
}
