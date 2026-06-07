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
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Locale;
import java.util.Properties;
import java.util.regex.Matcher;

/**
 * I483 Kadai 3 - Task 1(a) + 1(b): Stream Analytics with Apache Flink.
 *
 * <p>For every primary sensor stream the job computes the minimum, maximum, and
 * average value over the last 5 minutes, refreshed every 30 seconds. The three
 * statistics are published to the Kafka envelope topic {@code i483-fvtt} with
 * payload {@code logical_topic,value}.</p>
 *
 * <p><b>Time semantics:</b> this version uses <b>Event Time</b> driven by the
 * sensor reading timestamp (Tuple3.f1) together with a bounded-out-of-orderness
 * watermark. Windows are therefore reproducible and independent of when/where
 * the job runs, unlike Processing Time.</p>
 *
 * <h2>Data flow</h2>
 * <pre>
 *   KafkaSource(i483-allsensors)
 *       -> flatMap (parse + validate)  =>  Tuple3<topic, ts, value>
 *       -> assignTimestampsAndWatermarks (event time = f1)
 *       -> keyBy(topic)
 *       -> SlidingEventTimeWindows.of(5 min, 30 s)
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

    /**
     * How much out-of-orderness the watermark tolerates. Sensor readings can
     * arrive slightly out of order due to network/broker buffering; 5 s is a
     * conservative starting point. Tune to the observed lateness of the data.
     */
    private static final Duration MAX_OUT_OF_ORDERNESS = Duration.ofSeconds(5);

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

        // No watermarks at the source: the raw record is still an unparsed
        // String here, so the event timestamp is not yet available. Watermarks
        // are assigned after parsing (step 2b).
        DataStream<String> raw = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "kafka-source-allsensors"
        );

        // ------------------------------------------------------------------
        // 2a. Parse + validate. flatMap (NOT map) so malformed records are skipped.
        // ------------------------------------------------------------------
        DataStream<Tuple3<String, Long, Double>> parsed = raw
                .flatMap(new ParseAndValidate(/*ownStudent*/ false, /*primaryOnly*/ true))
                .returns(org.apache.flink.api.common.typeinfo.TypeInformation.of(
                        new org.apache.flink.api.common.typeinfo.TypeHint<
                                Tuple3<String, Long, Double>>() {}))
                .name("parse-and-validate");

        // ------------------------------------------------------------------
        // 2b. Assign event-time timestamps + watermarks.
        //     The reading timestamp (f1) is the event time. Watermarks lag the
        //     max seen timestamp by MAX_OUT_OF_ORDERNESS so that moderately
        //     out-of-order readings are still placed in the correct window.
        // ------------------------------------------------------------------
        DataStream<Tuple3<String, Long, Double>> timed = parsed
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<Tuple3<String, Long, Double>>forBoundedOutOfOrderness(
                                        MAX_OUT_OF_ORDERNESS)
                                .withTimestampAssigner((event, recordTs) -> event.f1)
                                // If a key can go idle (no new readings), this
                                // prevents its inactivity from holding back the
                                // global watermark for other keys.
                                .withIdleness(Duration.ofMinutes(1)))
                .name("assign-event-time-watermarks");

        // ------------------------------------------------------------------
        // 3. Group by topic and apply a 5-minute sliding EVENT-TIME window
        //    every 30 seconds. A window fires when the watermark passes its end,
        //    so emission is driven by event time rather than the wall clock.
        // ------------------------------------------------------------------
        KeySelector<Tuple3<String, Long, Double>, String> byTopic = t -> t.f0;

        DataStream<String> analytics = timed
                .keyBy(byTopic)
                .window(SlidingEventTimeWindows.of(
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