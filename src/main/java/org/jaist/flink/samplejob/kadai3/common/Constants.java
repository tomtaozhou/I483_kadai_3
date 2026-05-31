package org.jaist.flink.samplejob.kadai3.common;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Project-wide constants and configuration for I483 Kadai 3.
 *
 * Adjust {@link #STUDENT_ID} to your own student ID (must start with a
 * lowercase 's', per the assignment specification).
 */
public final class Constants {

    private Constants() {}

    // ====================================================================
    // Student identity
    // ====================================================================

    /**
     * Student ID, used both for filtering input streams (we only process
     * our own data) and for naming output topics.
     *
     * NOTE: change this to your own student ID before submitting.
     * Must start with a lowercase 's'.
     */
    public static final String STUDENT_ID = "s2510085";

    // ====================================================================
    // Kafka infrastructure (per course slides)
    // ====================================================================

    public static final String KAFKA_BROKERS = "150.65.230.59:9092";

    /** Bundled raw-sensor input topic: payload = "topic,timestamp,value". */
    public static final String INPUT_TOPIC = "i483-allsensors";

    /**
     * Output envelope topic.
     * Payload format is "logical_topic,value"; the course infrastructure
     * forwards each value to its declared logical topic.
     */
    public static final String OUTPUT_TOPIC = "i483-fvtt";

    // ====================================================================
    // Sensor / topic conventions
    // ====================================================================

    /** Primary sensors the student is operating (Kadai 2 item 2(a)). */
    public static final Set<String> PRIMARY_SENSORS;
    static {
        Set<String> s = new HashSet<>(Arrays.asList(
            "SCD41",   // CO2, temperature, humidity
            "BH1750",  // illumination
            "RPR0521", // illumination, infrared_illumination
            "DPS310"   // air_pressure, temperature
        ));
        PRIMARY_SENSORS = Collections.unmodifiableSet(s);
    }

    /**
     * Pattern for raw sensor Kafka topics:
     *     i483-sensors-{student}-{SENSOR}-{data_type}
     * group(1)=student, group(2)=SENSOR, group(3)=data_type.
     */
    public static final Pattern RAW_TOPIC_PATTERN =
        Pattern.compile("^i483-sensors-([a-z0-9]+)-([A-Z0-9]+)-([a-z0-9_]+)$");

    // ====================================================================
    // Stream analytics window (Task 1)
    // ====================================================================

    /** Window length: latest 5 minutes. */
    public static final int WINDOW_SECONDS = 5 * 60;

    /** Slide interval: every 30 seconds. */
    public static final int SLIDE_SECONDS = 30;

    // ====================================================================
    // CEP thresholds (Task 3) -- justified in the report
    // ====================================================================

    /** SCD41 CO2 average above this strongly suggests human presence. */
    public static final double CO2_OCCUPIED_AVG_PPM = 700.0;

    /** SCD41 CO2 average below this suggests an empty room (ventilated). */
    public static final double CO2_UNOCCUPIED_AVG_PPM = 500.0;

    /** Trend threshold: CO2 must rise by this much within the window. */
    public static final double CO2_TREND_RISE_PPM = 30.0;

    /** Lights-on threshold (BH1750 / RPR0521 illumination in lux). */
    public static final double ILLUMINATION_ON_LUX = 50.0;

    /** Effective-darkness threshold. */
    public static final double ILLUMINATION_DARK_LUX = 10.0;

    /** CEP logical output topic. */
    public static final String CEP_LOGICAL_TOPIC =
        "i483-sensors-" + STUDENT_ID + "-cep-room_occupancy";
}
