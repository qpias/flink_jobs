package org.example.flink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.SinkFunction;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class WindowedWordCountTest {

    // Test for the applyWindowedWordCount logic
    @Test
    public void testApplyWindowedWordCount() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // Set parallelism to 1 for reproducible order of results in tests

        // Create a DataStream from a collection of test input strings
        DataStream<String> input = env.fromElements(
                "hello world",
                "hello flink",
                "flink world");

        // Apply the windowed word count logic
        DataStream<String> result = WindowedWordCount.applyWindowedWordCount(input);

        // Collect the results into a static list
        CollectSink.clearOutput();
        result.addSink(new CollectSink());

        // Execute the Flink job
        env.execute();

        // Sort the collected results for deterministic assertion
        Collections.sort(CollectSink.OUTPUT);

        // Assert that the output matches the expected word counts
        // Note: The exact output order might vary slightly due to windowing and
        // parallelism,
        // but sorting helps ensure consistent comparison.
        // Also, due to event time and watermarking, all events are considered within
        // the same
        // window in this simple test scenario.
        List<String> expected = new ArrayList<>();
        expected.add("flink:2");
        expected.add("hello:2");
        expected.add("world:2");
        Collections.sort(expected); // Sort expected as well

        Assert.assertEquals(expected, CollectSink.OUTPUT);
    }

    // A simple sink function to collect results for testing
    private static class CollectSink implements SinkFunction<String> {

        // Must be static
        public static final List<String> OUTPUT = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void invoke(String value, SinkFunction.Context context) throws Exception {
            OUTPUT.add(value);
        }

        public static void clearOutput() {
            OUTPUT.clear();
        }
    }
}
