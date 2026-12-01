
package com.p04.mr2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class MR2Driver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {

        if (args.length != 3) {
            System.err.println(
                    "Usage: MR2Driver <january_input> <february_input> <output>"
            );
            return 1;
        }

        Path januaryInput = new Path(args[0]);
        Path februaryInput = new Path(args[1]);
        Path outputPath = new Path(args[2]);

        Configuration conf = getConf();

        // 1. Validation des inputs
        FileSystem januaryFS = januaryInput.getFileSystem(conf);
        FileSystem februaryFS = februaryInput.getFileSystem(conf);

        if (!januaryFS.exists(januaryInput)) {
            System.err.println("ERROR: January input does not exist: "
                    + januaryInput);
            return 1;
        }

        if (!februaryFS.exists(februaryInput)) {
            System.err.println("ERROR: February input does not exist: "
                    + februaryInput);
            return 1;
        }

        // 2. Validation de l'output
        FileSystem outputFS = outputPath.getFileSystem(conf);

        if (outputFS.exists(outputPath)) {
            System.err.println("ERROR: Output path already exists: "
                    + outputPath);
            System.err.println("Choose a new output path.");
            return 1;
        }

        // 3. Création du Job
        Job job = Job.getInstance(conf, "P04-MR2-Historical-Profiles");

        job.setJarByClass(MR2Driver.class);

        // Mapper
        job.setMapperClass(MR2Mapper.class);

        // Combiner
        job.setCombinerClass(MR2Combiner.class);

        // Reducer
        job.setReducerClass(MR2Reducer.class);

        // Map output types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        // Final output types
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // One reducer
        job.setNumReduceTasks(1);

        // TRAIN inputs only: January + February 2025
        FileInputFormat.addInputPath(job, januaryInput);
        FileInputFormat.addInputPath(job, februaryInput);

        // Output
        FileOutputFormat.setOutputPath(job, outputPath);
        job.setOutputFormatClass(TextOutputFormat.class);
        // 4. Diagnostics
        System.out.println("======================================");
        System.out.println(" P04 - MR2 HISTORICAL PROFILES");
        System.out.println("======================================");
        System.out.println("January TRAIN : " + januaryInput);
        System.out.println("February TRAIN: " + februaryInput);
        System.out.println("Output       : " + outputPath);
        System.out.println("Reducers     : 1");
        System.out.println("======================================");
        System.out.println("Starting MR2...");

        // 5. Execution
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {

        int exitCode = ToolRunner.run(
                new Configuration(),
                new MR2Driver(),
                args
        );

        System.exit(exitCode);
    }
}
