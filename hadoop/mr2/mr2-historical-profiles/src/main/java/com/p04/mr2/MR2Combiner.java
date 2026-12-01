
package com.p04.mr2;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class MR2Combiner extends Reducer<Text, Text, Text, Text> {

    public enum CombinerCounters {
        INVALID_VALUES
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        long totalCount = 0;
        double totalDuration = 0.0;
        double totalDistance = 0.0;

        for (Text value : values) {

            String[] fields = value.toString().split("\\t", -1);

            if (fields.length != 3) {
                context.getCounter(CombinerCounters.INVALID_VALUES)
                        .increment(1);
                continue;
            }

            try {

                long count = Long.parseLong(fields[0]);
                double sumDuration = Double.parseDouble(fields[1]);
                double sumDistance = Double.parseDouble(fields[2]);

                if (count <= 0
                        || !Double.isFinite(sumDuration)
                        || sumDuration < 0
                        || !Double.isFinite(sumDistance)
                        || sumDistance < 0) {

                    context.getCounter(CombinerCounters.INVALID_VALUES)
                            .increment(1);
                    continue;
                }

                totalCount += count;
                totalDuration += sumDuration;
                totalDistance += sumDistance;

            } catch (NumberFormatException e) {

                context.getCounter(CombinerCounters.INVALID_VALUES)
                        .increment(1);
            }
        }

        if (totalCount == 0) {
            return;
        }

        String combinedValue = totalCount + "\t"
                + totalDuration + "\t"
                + totalDistance;

        context.write(key, new Text(combinedValue));
    }
}
