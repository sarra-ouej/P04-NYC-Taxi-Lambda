package com.p04.mr1;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Aggregated trip statistics for MR1.
 *
 * Fields:
 * - count: number of valid trips
 * - sumDuration: total trip duration in minutes
 * - sumDistance: total trip distance in miles
 */
public class TripStats implements Writable {

    private long count;
    private double sumDuration;
    private double sumDistance;

    // Required by Hadoop
    public TripStats() {
    }

    public TripStats(long count, double sumDuration, double sumDistance) {
        this.count = count;
        this.sumDuration = sumDuration;
        this.sumDistance = sumDistance;
    }

    /**
     * Add one valid trip.
     */
    public void addTrip(double durationMinutes, double distanceMiles) {
        this.count++;
        this.sumDuration += durationMinutes;
        this.sumDistance += distanceMiles;
    }

    /**
     * Merge another TripStats object.
     * This operation is mathematically associative,
     * so it can be used by a Combiner.
     */
    public void merge(TripStats other) {
        this.count += other.count;
        this.sumDuration += other.sumDuration;
        this.sumDistance += other.sumDistance;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeDouble(sumDuration);
        out.writeDouble(sumDistance);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        sumDuration = in.readDouble();
        sumDistance = in.readDouble();
    }

    public long getCount() {
        return count;
    }

    public double getSumDuration() {
        return sumDuration;
    }

    public double getSumDistance() {
        return sumDistance;
    }

    @Override
    public String toString() {
        return count + "\t" + sumDuration + "\t" + sumDistance;
    }
}