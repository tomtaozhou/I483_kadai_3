# I483 課題3 — Flink Stream Analytics + Room Occupancy CEP

JAIST I483 スマート組込みシステム開発演習 / Assignment 3.
Student: **s2510085**

This is a self-contained Maven project (based on the course
`flink-java-template`). Unzip and run directly — no manual merge needed.

## What's inside

```
flink-java-template/
├── pom.xml                          Maven build (Flink 1.20.0, Java 11)
└── src/
    ├── main/java/org/jaist/flink/samplejob/
    │   ├── DataStreamJob.java                 (template demo — kept, unused)
    │   ├── ConsumerRecordDeserializer.java    (template demo — kept, unused)
    │   └── kadai3/
    │       ├── StreamAnalyticsJob.java        Task 1(a)+1(b)
    │       ├── RoomOccupancyCEPJob.java        Task 3(b)
    │       └── common/
    │           ├── Constants.java
    │           └── ParseAndValidate.java
    ├── main/resources/
    │   └── log4j2.properties
    └── test/java/org/jaist/flink/samplejob/
        ├── DataStreamJobTest.java             (template — @Disabled)
        └── kadai3/
            └── StreamAnalyticsJobTest.java    13 unit tests
```

## Build & test

Requires Java 11 and Maven. On the JAIST network (so Maven can fetch
Flink 1.20 from the network):

```bash
cd flink-java-template

mvn clean test       # compiles + runs the 13 unit tests
mvn clean package    # builds target/flink-java-template-1.0-SNAPSHOT.jar
```

## Run on the course Flink cluster

```bash
flink run -c org.jaist.flink.samplejob.kadai3.StreamAnalyticsJob \
  target/flink-java-template-1.0-SNAPSHOT.jar

flink run -c org.jaist.flink.samplejob.kadai3.RoomOccupancyCEPJob \
  target/flink-java-template-1.0-SNAPSHOT.jar
```

Both jobs read `i483-allsensors` and publish to `i483-fvtt`.

## Run locally from the IDE (VS Code / NetBeans / IntelliJ)

The Flink core dependencies are `provided` scope (not in the jar), so
`java -jar` will NOT work. To run locally, open the project in your IDE
and run the `main` method of `StreamAnalyticsJob` or `RoomOccupancyCEPJob`
directly — the IDE puts `provided` deps on the classpath automatically and
starts a local mini-cluster.

(Alternatively, temporarily remove the two `<scope>provided</scope>` lines
for `flink-streaming-java` and `flink-clients` in pom.xml and use
`mvn exec:java -Dexec.mainClass=...`. Put them back before packaging.)

## Output topics

Stream Analytics → envelope into `i483-fvtt` with payload `logical_topic,value`:

```
i483-sensors-s2510085-analytics-s2510085_SCD41_min-co2,612.3400
i483-sensors-s2510085-analytics-s2510085_SCD41_max-co2,901.0000
i483-sensors-s2510085-analytics-s2510085_SCD41_avg-co2,735.4210
... (min/max/avg for every primary sensor data type)
```

CEP → envelope into `i483-fvtt`:

```
i483-sensors-s2510085-cep-room_occupancy,yes
```

## Notes

- `StreamAnalyticsJob` and `RoomOccupancyCEPJob` are separate jobs so one
  failing does not affect the other.
- The template's `DataStreamJob` / `ConsumerRecordDeserializer` are kept
  unchanged for reference but are not part of the assignment logic.
- Window: 5-minute sliding window, refreshed every 30 seconds, processing time.
