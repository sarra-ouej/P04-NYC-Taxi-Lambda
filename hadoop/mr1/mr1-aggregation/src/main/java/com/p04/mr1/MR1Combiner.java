package com.p04.mr1;

import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * MR1 Combiner
 *
 * Performs local aggregation before Shuffle.
 * Mathematically valid because all metrics are additive.
 */
public class MR1Combiner
        extends Reducer<TripKey, TripStats, TripKey, TripStats> {

    @Override
    protected void reduce(
            TripKey key,
            Iterable<TripStats> values,
            Context context
    ) throws IOException, InterruptedException {

        TripStats localTotal = new TripStats();

        for (TripStats stats : values) {
            localTotal.merge(stats);
        }

        context.write(key, localTotal);
    }
}