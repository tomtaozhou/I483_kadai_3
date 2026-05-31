/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.jaist.flink.samplejob;

import java.util.regex.Pattern;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Skeleton for a Flink DataStream Job.
 *
 * <p>For a tutorial how to write a Flink application, check the
 * tutorials and examples on the <a href="https://flink.apache.org">Flink Website</a>.
 *
 * <p>To package your application into a JAR file for execution, run
 * 'mvn clean package' on the command line.
 *
 * <p>If you change the name of the main class (with the public static void main(String[] args))
 * method, change the respective entry in the POM.xml file (simply search for 'mainClass').
 */
public class DataStreamJob {

        @SuppressWarnings("ResultOfObjectAllocationIgnored")
	public static void main(String[] args) throws Exception {
            System.out.println("hello, world, from flink!");
		// Sets up the execution environment, which is the main entry point
		// to building Flink applications.
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

		new DataStreamJob(env);
	}
        
        final StreamExecutionEnvironment env;
        
        // The environment is provided to us, hopefully correctly configured.
        // Also usefull for test.
        public DataStreamJob(StreamExecutionEnvironment env) throws Exception {
            this.env = env;
            
            // 1. Setup our kafka source
            KafkaSource<String> ks = KafkaSource.<String>builder()
                    .setBootstrapServers("150.65.230.59:9092")
                    //.setTopics("i483-allsensors")
                    //.setValueOnlyDeserializer(new SimpleStringSchema())
                    // OR
                    .setTopicPattern(Pattern.compile("i483-sensors-[a-zA-Z0-9]+-[a-zA-Z0-9_]+-[a-zA-Z0-9_]+"))
                    .setDeserializer(new ConsumerRecordDeserializer())
                    .setStartingOffsets(OffsetsInitializer.latest())
                    .setProperty("properties.metadata.max.age.ms", "5000")
                    .build();
                 
            env.fromSource(ks, WatermarkStrategy.noWatermarks(), "all sensor data topic")
                    .print();
            /*
             * Here, you can start creating your execution plan for Flink.
             *
             * Start with getting some data from the environment, like
             * 	env.fromSequence(1, 10);
             *
             * then, transform the resulting DataStream<Long> using operations
             * like
             * 	.filter()
             * 	.flatMap()
             * 	.window()
             * 	.process()
             *
             * and many more.
             * Have a look at the programming guide:
             *
             * https://nightlies.apache.org/flink/flink-docs-stable/
             *
             */

		// Execute program, beginning computation.
            this.env.execute("Flink Java Job Template");
        }
}
