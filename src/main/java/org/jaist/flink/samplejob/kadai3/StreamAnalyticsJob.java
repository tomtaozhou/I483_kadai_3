package org.jaist.flink.samplejob.kadai3;

import org.jaist.flink.samplejob.kadai3.common.Constants;
import org.jaist.flink.samplejob.kadai3.common.ParseAndValidate;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.Locale;
import java.util.Properties;
import java.util.regex.Matcher;

/**
 * I483 Kadai 3 - Task 1(a) + 1(b): Stream Analytics with Apache Flink.
 *
 * <p>For every primary sensor stream operated by the student, this job computes
 * the minimum, maximum, and average value over the last 5 minutes, refreshed
 * every 30 seconds. The three statistics are published to the Kafka envelope
 * topic {@code i483-fvtt} with payload {@code logical_topic,value}.</p>
 *
 * <h2>Data flow</h2>
 * <pre>
 *   KafkaSource(i483-allsensors)
 *       -> flatMap (parse + validate)  =>  Tuple3<topic, ts, value>
 *       -> keyBy(topic)
 *       -> SlidingProcessingTimeWindows.of(5 min, 30 s)
 *       -> ProcessWindowFunction (min, max, avg)  =>  String "logical_topic,value"
 *       -> KafkaSink(i483-fvtt)
 * </pre>
 *
 * <h2>Output topic naming</h2>
 * <pre>
 *   i483-sensors-{student}-analytics-{student}_{SENSOR}_{stat}-{data_type}
 *   stat in {min, max, avg}
 * </pre>
 * Example:
 * <pre>
 *   i483-sensors-s2510085-analytics-s2510085_SCD41_avg-co2
 * </pre>
 */
public class StreamAnalyticsJob {


    private static final String CONSUMER_GROUP =
        Constants.STUDENT_ID + "-kadai3-analytics";

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Modest parallelism; the assignment is single-student.
        env.setParallelism(1);

        // ------------------------------------------------------------------
        // 1. Kafka source: i483-allsensors
        // ------------------------------------------------------------------
        Properties consumerProps = new Properties();
        consumerProps.setProperty("auto.offset.reset", "latest");

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(Constants.KAFKA_BROKERS)
                .setTopics(Constants.INPUT_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperties(consumerProps)
                .build();

        DataStream<String> raw = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),    // Processing Time is acceptable for Kadai 3
                "kafka-source-allsensors"
        );

        // ------------------------------------------------------------------
        // 2. Parse + validate. flatMap (NOT map) so malformed records are skipped.
        // ------------------------------------------------------------------
        DataStream<Tuple3<String, Long, Double>> parsed = raw
                .flatMap(new ParseAndValidate(/*ownStudent*/ true, /*primaryOnly*/ true))
                .returns(org.apache.flink.api.common.typeinfo.TypeInformation.of(
                        new org.apache.flink.api.common.typeinfo.TypeHint<
                                Tuple3<String, Long, Double>>() {}))
                .name("parse-and-validate");

        // ------------------------------------------------------------------
        // 3. Group by topic and apply a 5-minute sliding window every 30 seconds.
        //    SlidingProcessingTimeWindows guarantees that a window is emitted
        //    every SLIDE_SECONDS, covering the latest WINDOW_SECONDS of data.
        // ------------------------------------------------------------------
        KeySelector<Tuple3<String, Long, Double>, String> byTopic = t -> t.f0;

        DataStream<String> analytics = parsed
                .keyBy(byTopic)
                .window(SlidingProcessingTimeWindows.of(
                        Time.seconds(Constants.WINDOW_SECONDS),
                        Time.seconds(Constants.SLIDE_SECONDS)))
                .process(new MinMaxAvgWindowFunction())
                .name("min-max-avg-windowed");

        // ------------------------------------------------------------------
        // 4. Sink to i483-fvtt. The process function already emits the
        //    "logical_topic,value" payload as a single String, so the sink
        //    serializer is trivial.
        // ------------------------------------------------------------------
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(Constants.KAFKA_BROKERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<String>builder()
                                .setTopic(Constants.OUTPUT_TOPIC)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        analytics.sinkTo(sink).name("kafka-sink-fvtt");

        env.execute("I483-Kadai3-StreamAnalytics-" + Constants.STUDENT_ID);
    }

    // ======================================================================
    //  Window function: compute min, max, avg per topic per window.
    //  Emits THREE String records ("logical_topic,value") per (topic, window).
    // ======================================================================
    public static class MinMaxAvgWindowFunction extends
            ProcessWindowFunction<Tuple3<String, Long, Double>, String, String, TimeWindow> {

        private static final long serialVersionUID = 1L;

        @Override
        public void process(
                String topic,
                Context ctx,
                Iterable<Tuple3<String, Long, Double>> events,
                Collector<String> out) {

            double min = Double.POSITIVE_INFINITY;
            double max = Double.NEGATIVE_INFINITY;
            double sum = 0.0;
            long n = 0L;

            for (Tuple3<String, Long, Double> r : events) {
                double v = r.f2;
                if (v < min) min = v;
                if (v > max) max = v;
                sum += v;
                n++;
            }
            if (n == 0L) {
                // Empty window: nothing to publish.
                return;
            }
            double avg = sum / (double) n;

            // Parse topic to extract student / sensor / data_type
            Matcher m = Constants.RAW_TOPIC_PATTERN.matcher(topic);
            if (!m.matches()) {
                // Should not happen because parse already validated.
                return;
            }
            String student = m.group(1);
            String sensor = m.group(2);
            String dtype = m.group(3);

            out.collect(envelope(student, sensor, "min", dtype, min));
            out.collect(envelope(student, sensor, "max", dtype, max));
            out.collect(envelope(student, sensor, "avg", dtype, avg));
        }

        /**
         * Build the "logical_topic,value" payload destined for i483-fvtt.
         * The logical topic follows the Kadai 3 output topic naming rule:
         *   i483-sensors-{student}-analytics-{student}_{SENSOR}_{stat}-{data_type}
         */
        private static String envelope(String student, String sensor, String stat,
                                       String dtype, double value) {
            String logicalTopic =
                    "i483-sensors-" + student + "-analytics-"
                            + student + "_" + sensor + "_" + stat + "-" + dtype;
            // 4 decimal digits is plenty for any of our sensors and keeps the
            // payload parsable as a double on the receiving side (Kadai 3 §6).
            String valueStr = String.format(Locale.ROOT, "%.4f", value);
            return logicalTopic + "," + valueStr;
        }
    }
}
