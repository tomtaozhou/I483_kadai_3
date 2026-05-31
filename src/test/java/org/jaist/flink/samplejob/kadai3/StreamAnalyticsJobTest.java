package org.jaist.flink.samplejob.kadai3;

import org.jaist.flink.samplejob.kadai3.common.Constants;
import org.jaist.flink.samplejob.kadai3.common.ParseAndValidate;

import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Lightweight unit tests. They exercise:
 *   1. ParseAndValidate: rejects malformed messages without crashing.
 *   2. OccupancyDecisionFunction.decide: returns the expected verdict.
 *
 * Run with: {@code mvn test}
 */
public class StreamAnalyticsJobTest {

    // ---------------------------------------------------------------
    //  ParseAndValidate
    // ---------------------------------------------------------------
    @Test
    public void parserAcceptsWellFormedLine() {
        List<Tuple3<String, Long, Double>> out = parseOne(
                "i483-sensors-" + Constants.STUDENT_ID + "-SCD41-co2,1710000000000,735.42");
        assertEquals(1, out.size());
        Tuple3<String, Long, Double> r = out.get(0);
        assertEquals("i483-sensors-" + Constants.STUDENT_ID + "-SCD41-co2", r.f0);
        assertEquals(Long.valueOf(1710000000000L), r.f1);
        assertEquals(735.42, r.f2, 1e-9);
    }

    @Test
    public void parserDropsEmpty() {
        assertEquals(0, parseOne("").size());
        assertEquals(0, parseOne(null).size());
    }

    @Test
    public void parserDropsWrongFieldCount() {
        assertEquals(0, parseOne("topic,only-two-fields").size());
        assertEquals(0, parseOne("topic,1,2,three").size());
    }

    @Test
    public void parserDropsBadTimestamp() {
        assertEquals(0, parseOne(
                "i483-sensors-" + Constants.STUDENT_ID + "-SCD41-co2,not-a-number,500").size());
    }

    @Test
    public void parserDropsBadValue() {
        assertEquals(0, parseOne(
                "i483-sensors-" + Constants.STUDENT_ID + "-SCD41-co2,1710000000000,SCD41:697 ppm").size());
    }

    @Test
    public void parserDropsForeignTopicShape() {
        assertEquals(0, parseOne("garbage,1,2").size());
        assertEquals(0, parseOne("i483/sensors/X/Y/Z,1,2").size());
    }

    @Test
    public void parserDropsNonPrimarySensor() {
        // Default constructor enforces "primary sensors only".
        assertEquals(0, parseOne(
                "i483-sensors-" + Constants.STUDENT_ID + "-BMP180-temperature,1710000000000,23.45").size());
    }

    @Test
    public void parserDropsOtherStudents() {
        assertEquals(0, parseOne(
                "i483-sensors-s9999999-SCD41-co2,1710000000000,735.42").size());
    }

    // ---------------------------------------------------------------
    //  Occupancy decision
    // ---------------------------------------------------------------
    @Test
    public void occupancyYesFromHighCO2Alone() {
        List<Tuple3<String, Long, Double>> co2 = co2Series(720, 750, 760, 780);
        String r = RoomOccupancyCEPJob.OccupancyDecisionFunction.decide(
                co2, Collections.emptyList(), Collections.emptyList());
        assertEquals("yes", r);
    }

    @Test
    public void occupancyYesFromRisingCO2WithLightsOn() {
        // Trend rises ~80 ppm; avg is ~620 (below the strong threshold)
        List<Tuple3<String, Long, Double>> co2 = co2Series(580, 590, 660, 680);
        List<Tuple3<String, Long, Double>> ill = illBH(120, 130, 140);
        String r = RoomOccupancyCEPJob.OccupancyDecisionFunction.decide(
                co2, ill, Collections.emptyList());
        assertEquals("yes", r);
    }

    @Test
    public void occupancyNoFromLowCO2AndDark() {
        List<Tuple3<String, Long, Double>> co2 = co2Series(450, 460, 450, 440);
        List<Tuple3<String, Long, Double>> ill = illBH(0.0, 1.5, 2.0);
        String r = RoomOccupancyCEPJob.OccupancyDecisionFunction.decide(
                co2, ill, Collections.emptyList());
        assertEquals("no", r);
    }

    @Test
    public void occupancyUnknownWhenAmbiguous() {
        List<Tuple3<String, Long, Double>> co2 = co2Series(600, 610, 605, 615);   // flat, mid
        List<Tuple3<String, Long, Double>> ill = illBH(30.0, 35.0);                // dim
        String r = RoomOccupancyCEPJob.OccupancyDecisionFunction.decide(
                co2, ill, Collections.emptyList());
        assertEquals("unknown", r);
    }

    @Test
    public void occupancyUnknownWithoutEnoughCO2() {
        String r = RoomOccupancyCEPJob.OccupancyDecisionFunction.decide(
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList());
        assertEquals("unknown", r);
    }

    // ---------------------------------------------------------------
    //  Helpers
    // ---------------------------------------------------------------
    private static List<Tuple3<String, Long, Double>> parseOne(String line) {
        ParseAndValidate parser = new ParseAndValidate();
        CollectingCollector cc = new CollectingCollector();
        parser.flatMap(line, cc);
        return cc.records;
    }

    private static List<Tuple3<String, Long, Double>> co2Series(double... values) {
        String topic = "i483-sensors-" + Constants.STUDENT_ID + "-SCD41-co2";
        List<Tuple3<String, Long, Double>> out = new ArrayList<>();
        long t = 1_700_000_000_000L;
        for (double v : values) {
            out.add(new Tuple3<>(topic, t, v));
            t += 15_000L;
        }
        return out;
    }

    private static List<Tuple3<String, Long, Double>> illBH(double... values) {
        String topic = "i483-sensors-" + Constants.STUDENT_ID + "-BH1750-illumination";
        List<Tuple3<String, Long, Double>> out = new ArrayList<>();
        long t = 1_700_000_000_000L;
        for (double v : values) {
            out.add(new Tuple3<>(topic, t, v));
            t += 15_000L;
        }
        return out;
    }

    private static final class CollectingCollector
            implements Collector<Tuple3<String, Long, Double>> {
        final List<Tuple3<String, Long, Double>> records = new ArrayList<>();
        @Override public void collect(Tuple3<String, Long, Double> r) { records.add(r); }
        @Override public void close() {}
    }
}
