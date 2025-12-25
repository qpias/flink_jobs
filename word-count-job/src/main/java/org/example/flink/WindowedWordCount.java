package org.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.Collector;

import java.time.Duration;

public class WindowedWordCount {

    /**
     * Applies a windowed word count logic to the input DataStream.
     * Splits lines into words, groups them, and counts occurrences within tumbling windows.
     *
     * @param input The input DataStream of strings.
     * @return A DataStream of strings in "word:count" format.
     */
    public static DataStream<String> applyWindowedWordCount(DataStream<String> input) {
        return input
                // Assign watermarks to support event-time windowing
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                                .withTimestampAssigner((element, recordTimestamp) -> System.currentTimeMillis())) // Using current system time for simplicity in example
                .flatMap(new Tokenizer())
                .keyBy(WordCount::getWord)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(5))) // 5-second tumbling windows
                .reduce(new SummingReducer())
                .map(WordCount::toString);
    }

    /**
     * Implements the string tokenizer that splits sentences into words as a
     * FlatMapFunction.
     */
    public static final class Tokenizer implements FlatMapFunction<String, WordCount> {

        @Override
        public void flatMap(String value, Collector<WordCount> out) {
            // normalize and split the line
            String[] tokens = value.toLowerCase().split("\\W+");

            // emit the pairs
            for (String token : tokens) {
                if (token.length() > 0) {
                    out.collect(new WordCount(token, 1));
                }
            }
        }
    }

    /**
     * Implements a ReduceFunction for summing the counts of WordCount objects.
     */
    public static final class SummingReducer implements ReduceFunction<WordCount> {

        @Override
        public WordCount reduce(WordCount value1, WordCount value2) {
            return new WordCount(value1.getWord(), value1.getCount() + value2.getCount());
        }
    }
}
