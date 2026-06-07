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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;

/**
 * I483 Kadai 3 - Task 3(b): Room occupancy detection via Complex Event Processing.
 *
 * <p><b>Multi-room variant:</b> occupancy is computed independently for EVERY
 * student's room. The stream is keyed by student id, so each student's CO2 and
 * illumination signals form their own keyed window and produce their own
 * occupancy decision. The output logical topic carries the corresponding
 * student id, i.e. {@code i483-sensors-{student}-cep-room_occupancy}.</p>
 *
 * <p><b>Time semantics:</b> Event Time driven by the sensor reading timestamp
 * (Tuple3.f1) plus a bounded-out-of-orderness watermark. The 5-minute window
 * contents (and the CO2 half-vs-half trend, which sorts on f1) are therefore
 * reproducible and independent of when the job runs.</p>
 *
 * <h2>Rule (designed in Task 3(a))</h2>
 * Over a 5-minute sliding window refreshed every 30 seconds, per student:
 * <ol>
 *   <li>Compute average CO2 (from SCD41 co2 stream).</li>
 *   <li>Compute the CO2 trend: (avg of second half) - (avg of first half).</li>
 *   <li>Compute average illumination (BH1750 preferred, else RPR0521).</li>
 *   <li>Decide occupied / unoccupied / unknown.</li>
 * </ol>
 *
 * <h2>Pipeline</h2>
 * <pre>
 *   KafkaSource(i483-allsensors)
 *       -> flatMap (parse + validate; ALL students, primary sensors only)
 *       -> filter (keep only SCD41-co2 + BH1750/RPR0521-illumination)
 *       -> assignTimestampsAndWatermarks (event time = f1)
 *       -> keyBy(student)                          // one independent room per student
 *       -> SlidingEventTimeWindows(5 min, 30 s)
 *       -> ProcessWindowFunction (apply rule)
 *       -> KafkaSink(i483-fvtt)  payload="i483-sensors-{student}-cep-room_occupancy,{1|0|-1}"
 * </pre>
 */
public class RoomOccupancyCEPJob {

    private static final String CONSUMER_GROUP =
            Constants.STUDENT_ID + "-kadai3-cep-occupancy";

    /**
     * How much out-of-orderness the watermark tolerates. Sensor readings can
     * arrive slightly out of order due to network/broker buffering; 5 s is a
     * conservative starting point. Tune to the observed lateness of the data.
     */
    private static final Duration MAX_OUT_OF_ORDERNESS = Duration.ofSeconds(5);

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 1. Source: i483-allsensors -------------------------------------
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(Constants.KAFKA_BROKERS)
                .setTopics(Constants.INPUT_TOPIC)
                .setGroupId(CONSUMER_GROUP)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // No watermarks at the source: the raw record is still an unparsed
        // String here, so the event timestamp is not yet available. Watermarks
        // are assigned after parsing + filtering (step 3b).
        DataStream<String> raw = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "kafka-source-allsensors-cep"
        );

        // 2. Parse + validate (ALL students, primary sensors only) -------
        //    restrictToOwnStudent = false: we want every student's room.
        DataStream<Tuple3<String, Long, Double>> parsed = raw
                .flatMap(new ParseAndValidate(false, true))
                .returns(org.apache.flink.api.common.typeinfo.TypeInformation.of(
                        new org.apache.flink.api.common.typeinfo.TypeHint<
                                Tuple3<String, Long, Double>>() {}))
                .name("parse-and-validate-cep");

        // 3. Filter to CEP-relevant streams ------------------------------
        //    Keep: SCD41-co2, BH1750-illumination, RPR0521-illumination.
        DataStream<Tuple3<String, Long, Double>> cepStream = parsed
                .filter(RoomOccupancyCEPJob::isRelevantForOccupancy)
                .name("filter-cep-relevant");

        // 3b. Assign event-time timestamps + watermarks ------------------
        DataStream<Tuple3<String, Long, Double>> timed = cepStream
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<Tuple3<String, Long, Double>>forBoundedOutOfOrderness(
                                        MAX_OUT_OF_ORDERNESS)
                                .withTimestampAssigner((event, recordTs) -> event.f1)
                                .withIdleness(Duration.ofMinutes(1)))
                .name("assign-event-time-watermarks");

        // 4. keyBy student: each student's room is an independent stream --
        KeySelector<Tuple3<String, Long, Double>, String> byStudent = t -> {
            Matcher m = Constants.RAW_TOPIC_PATTERN.matcher(t.f0);
            return m.matches() ? m.group(1) : "unknown";   // group(1) = student
        };

        DataStream<String> occupancy = timed
                .keyBy(byStudent)
                .window(SlidingEventTimeWindows.of(
                        Time.seconds(Constants.WINDOW_SECONDS),
                        Time.seconds(Constants.SLIDE_SECONDS)))
                .process(new OccupancyDecisionFunction())
                .name("occupancy-decision");

        // 5. Sink: envelope into i483-fvtt -------------------------------
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(Constants.KAFKA_BROKERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<String>builder()
                                .setTopic(Constants.OUTPUT_TOPIC)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        occupancy.sinkTo(sink).name("kafka-sink-fvtt-cep");

        env.execute("I483-Kadai3-CEP-RoomOccupancy-" + Constants.STUDENT_ID);
    }

    /**
     * True iff the record belongs to a CEP-relevant sensor stream
     * (SCD41-co2, BH1750-illumination, or RPR0521-illumination), for ANY student.
     */
    private static boolean isRelevantForOccupancy(Tuple3<String, Long, Double> t) {
        Matcher m = Constants.RAW_TOPIC_PATTERN.matcher(t.f0);
        if (!m.matches()) {
            return false;
        }
        String sensor = m.group(2);
        String dtype = m.group(3);
        if ("SCD41".equals(sensor) && "co2".equals(dtype)) {
            return true;
        }
        if (("BH1750".equals(sensor) || "RPR0521".equals(sensor))
                && "illumination".equals(dtype)) {
            return true;
        }
        return false;
    }

    // ======================================================================
    //  Window function: apply the occupancy rule over the last 5 minutes,
    //  independently for each student (the window key).
    // ======================================================================
    public static class OccupancyDecisionFunction extends
            ProcessWindowFunction<Tuple3<String, Long, Double>, String, String, TimeWindow> {

        private static final long serialVersionUID = 1L;

        @Override
        public void process(
                String student,                 // window key = student id
                Context ctx,
                Iterable<Tuple3<String, Long, Double>> events,
                Collector<String> out) {

            List<Tuple3<String, Long, Double>> co2 = new ArrayList<>();
            List<Tuple3<String, Long, Double>> illBH = new ArrayList<>();
            List<Tuple3<String, Long, Double>> illRPR = new ArrayList<>();

            for (Tuple3<String, Long, Double> r : events) {
                Matcher m = Constants.RAW_TOPIC_PATTERN.matcher(r.f0);
                if (!m.matches()) continue;
                String sensor = m.group(2);
                String dtype = m.group(3);
                // All events here already belong to the same student (the key),
                // so we only need to separate by sensor/dtype.
                if ("SCD41".equals(sensor) && "co2".equals(dtype)) {
                    co2.add(r);
                } else if ("BH1750".equals(sensor) && "illumination".equals(dtype)) {
                    illBH.add(r);
                } else if ("RPR0521".equals(sensor) && "illumination".equals(dtype)) {
                    illRPR.add(r);
                }
            }

            String decision = decide(co2, illBH, illRPR);
            // Logical topic carries THIS student's id (not the hard-coded one).
            String logicalTopic =
                    "i483-sensors-" + student + "-cep-room_occupancy";
            out.collect(logicalTopic + "," + decision);
        }

        /**
         * Apply the room occupancy rule (multi-signal fusion).
         *
         * Returns one of: "1" (occupied), "0" (unoccupied), "-1" (unknown).
         * Numeric strings are used so the value is parseable by parseDouble
         * and can be stored in IoTDB / visualized in Grafana (per lecture 12).
         *
         * Design rationale:
         *   In this deployment the SCD41 CO2 reading is essentially flat
         *   (~353 ppm regardless of occupancy), so CO2 alone cannot indicate
         *   presence here. Illumination is therefore the primary signal
         *   (lights on => human activity), with CO2 absolute value / rising
         *   trend kept as auxiliary evidence for environments where CO2 is
         *   informative.
         */
        static String decide(List<Tuple3<String, Long, Double>> co2,
                             List<Tuple3<String, Long, Double>> illBH,
                             List<Tuple3<String, Long, Double>> illRPR) {

            // --- Illumination: prefer BH1750, else RPR0521 ----------------
            Double illAvg = null;
            if (!illBH.isEmpty()) {
                illAvg = avg(illBH);
            } else if (!illRPR.isEmpty()) {
                illAvg = avg(illRPR);
            }

            // --- CO2: average + half-vs-half trend (auxiliary) ------------
            Double co2Avg = null;
            double co2Trend = 0.0;
            if (co2.size() >= 2) {
                co2.sort(Comparator.comparingLong(t -> t.f1));
                co2Avg = avg(co2);
                int mid = co2.size() / 2;
                double co2First = avg(co2.subList(0, mid));
                double co2Second = avg(co2.subList(mid, co2.size()));
                co2Trend = co2Second - co2First;   // positive = rising
            }

            // Need at least one usable signal.
            if (illAvg == null && co2Avg == null) {
                return "-1";
            }

            // --- Rule: clearly OCCUPIED -----------------------------------
            // Primary: lights on => human activity present.
            if (illAvg != null && illAvg >= Constants.ILLUMINATION_ON_LUX) {
                return "1";
            }
            // Auxiliary: strong CO2 or a clear rising CO2 trend.
            if (co2Avg != null && co2Avg >= Constants.CO2_OCCUPIED_AVG_PPM) {
                return "1";
            }
            if (co2Avg != null && co2Trend >= Constants.CO2_TREND_RISE_PPM) {
                return "1";
            }

            // --- Rule: clearly UNOCCUPIED ---------------------------------
            // Dark room AND CO2 not elevated => nobody present.
            if (illAvg != null && illAvg < Constants.ILLUMINATION_DARK_LUX
                    && (co2Avg == null || co2Avg < Constants.CO2_OCCUPIED_AVG_PPM)) {
                return "0";
            }

            // --- Otherwise ambiguous (e.g. dim transitional light) --------
            return "-1";
        }

        private static double avg(List<Tuple3<String, Long, Double>> xs) {
            double s = 0.0;
            for (Tuple3<String, Long, Double> r : xs) s += r.f2;
            return s / xs.size();
        }
    }
}