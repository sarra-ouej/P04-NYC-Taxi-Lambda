package com.p04.mr1;

import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * MR1 Reducer
 *
 * Aggregates all trips sharing the same:
 * PULocationID + Date + Hour
 *
 * Aggregated metrics:
 * - Count
 * - SumDuration
 * - SumDistance
 */
public class MR1Reducer
        extends Reducer<TripKey, TripStats, TripKey, TripStats> {

    public enum ReducerCounters {
        REDUCED_GROUPS
    }

    @Override
    protected void reduce(
            TripKey key,
            Iterable<TripStats> values,
            Context context
    ) throws IOException, InterruptedException {

        // Initialize aggregate statistics
        TripStats total = new TripStats();

        // Aggregate all values belonging to the same key
        for (TripStats stats : values) {
            total.merge(stats);
        }

        // Emit the aggregated result
        context.write(key, total);

        // Count processed aggregation groups
        context.getCounter(
                ReducerCounters.REDUCED_GROUPS
        ).increment(1);
    }
}