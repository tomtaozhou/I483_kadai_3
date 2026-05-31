package org.jaist.flink.samplejob.kadai3.common;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.util.regex.Matcher;

/**
 * Parses messages from {@code i483-allsensors} into validated
 * {@code Tuple3<topic, timestamp, value>} records.
 *
 * <p>Implemented as a {@link FlatMapFunction} (not {@code map}) so that
 * malformed messages can be safely dropped by emitting zero records,
 * per the Kadai 3 supplement: "If a malformed message is sent, the
 * program must not crash. ... Use flatMap instead of map."</p>
 *
 * <p>The parser optionally filters records:
 * <ul>
 *   <li>By student id (only this student's data).</li>
 *   <li>By primary sensor (SCD41, BH1750, RPR0521, DPS310).</li>
 * </ul>
 * Either filter can be disabled by constructor flags.</p>
 */
public class ParseAndValidate
        implements FlatMapFunction<String, Tuple3<String, Long, Double>> {

    private static final long serialVersionUID = 1L;

    private final boolean restrictToOwnStudent;
    private final boolean restrictToPrimarySensors;

    public ParseAndValidate(boolean restrictToOwnStudent, boolean restrictToPrimarySensors) {
        this.restrictToOwnStudent = restrictToOwnStudent;
        this.restrictToPrimarySensors = restrictToPrimarySensors;
    }

    /** Default: restrict to own student AND only primary sensors. */
    public ParseAndValidate() {
        this(true, true);
    }

    @Override
    public void flatMap(String line, Collector<Tuple3<String, Long, Double>> out) {
        // 1. Empty / null guard
        if (line == null) {
            return;
        }
        line = line.trim();
        if (line.isEmpty()) {
            return;
        }

        // 2. Split: payload format is "topic,timestamp,value"
        //    Use limit=-1 so trailing empty fields are preserved (helps diagnose
        //    bad messages); we explicitly require exactly 3 fields.
        String[] parts = line.split(",", -1);
        if (parts.length != 3) {
            // Drop silently; do not crash.
            return;
        }

        String topic = parts[0].trim();
        String tsStr = parts[1].trim();
        String valStr = parts[2].trim();
        if (topic.isEmpty() || tsStr.isEmpty() || valStr.isEmpty()) {
            return;
        }

        // 3. Topic must match the canonical "i483-sensors-{student}-{SENSOR}-{dtype}" pattern
        Matcher m = Constants.RAW_TOPIC_PATTERN.matcher(topic);
        if (!m.matches()) {
            return;
        }
        String student = m.group(1);
        String sensor = m.group(2);

        if (restrictToOwnStudent && !student.equals(Constants.STUDENT_ID)) {
            return;
        }
        if (restrictToPrimarySensors && !Constants.PRIMARY_SENSORS.contains(sensor)) {
            return;
        }

        // 4. Timestamp must be a long (broker ingestion time, in ms)
        long ts;
        try {
            ts = Long.parseLong(tsStr);
        } catch (NumberFormatException e) {
            return;
        }
        if (ts <= 0L) {
            return;
        }

        // 5. Value must be a finite double
        double v;
        try {
            v = Double.parseDouble(valStr);
        } catch (NumberFormatException e) {
            return;
        }
        if (Double.isNaN(v) || Double.isInfinite(v)) {
            return;
        }

        // 6. Emit valid record
        out.collect(new Tuple3<>(topic, ts, v));
    }
}
