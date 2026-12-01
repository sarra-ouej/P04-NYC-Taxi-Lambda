package com.p04.mr1;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * MR1 Driver
 *
 * Aggregates taxi trips by:
 * PULocationID + Date + Hour
 *
 * Metrics:
 * Count, SumDuration, SumDistance
 */
public class MR1Driver {

    public static void main(String[] args) throws Exception {
System.out.println("DEBUG - Number of arguments: " + args.length);

for (int i = 0; i < args.length; i++) {
    System.out.println("DEBUG - args[" + i + "] = " + args[i]);
}
        // 1. Validate command-line arguments
        if (args.length != 2) {
            System.err.println(
                    "Usage: MR1Driver <input_path> <output_path>"
            );
            System.exit(1);
        }

        // 2. Hadoop configuration
        Configuration configuration = new Configuration();

        // 3. Create the MapReduce Job
        Job job = Job.getInstance(
                configuration,
                "P04-MR1-Taxi-Trip-Aggregation"
        );

        job.setJarByClass(MR1Driver.class);

        // 4. Mapper
            job.setMapperClass(MR1Mapper.class);

            // Map output types
            job.setMapOutputKeyClass(TripKey.class);
            job.setMapOutputValueClass(TripStats.class);

            // 5. Combiner
            job.setCombinerClass(MR1Combiner.class);


        // 6. Reducer
        job.setReducerClass(MR1Reducer.class);

        // 7. Output key and value types
        job.setOutputKeyClass(TripKey.class);
        job.setOutputValueClass(TripStats.class);

        // 8. Input and output formats
        FileInputFormat.addInputPath(
                job,
                new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
                job,
                new Path(args[1])
        );

        // 9. Launch the job
        System.out.println("Starting MR1...");
        System.out.println("Input: " + args[0]);
        System.out.println("Output: " + args[1]);

        boolean success = job.waitForCompletion(true);

        // 10. Exit status
        System.exit(success ? 0 : 1);
    }
}