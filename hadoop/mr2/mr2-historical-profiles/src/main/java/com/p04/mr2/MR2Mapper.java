
package com.p04.mr2;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.time.LocalDate;
import java.time.DayOfWeek;
import java.time.format.DateTimeParseException;

public class MR2Mapper extends Mapper<LongWritable, Text, Text, Text> {

    private static final int EXPECTED_FIELDS = 6;

    private static final LocalDate TRAIN_START =
            LocalDate.of(2025, 1, 1);

    private static final LocalDate TRAIN_END =
            LocalDate.of(2025, 2, 28);

    public enum MR2Counters {
        INPUT_RECORDS,
        VALID_RECORDS,
        REJECTED_RECORDS,
        MALFORMED_RECORDS,
        INVALID_DATE,
        OUT_OF_TRAIN_PERIOD,
        INVALID_HOUR,
        INVALID_LOCATION,
        INVALID_COUNT,
        INVALID_DURATION,
        INVALID_DISTANCE
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        context.getCounter(MR2Counters.INPUT_RECORDS).increment(1);

        String line = value.toString().trim();

        if (line.isEmpty()) {
            reject(context, MR2Counters.MALFORMED_RECORDS);
            return;
        }

        String[] fields = line.split("\\t", -1);

        if (fields.length != EXPECTED_FIELDS) {
            reject(context, MR2Counters.MALFORMED_RECORDS);
            return;
        }

        int locationId;
        LocalDate date;
        int hour;
        long count;
        double sumDuration;
        double sumDistance;

        try {
            locationId = Integer.parseInt(fields[0]);
        } catch (NumberFormatException e) {
            reject(context, MR2Counters.INVALID_LOCATION);
            return;
        }

        try {
            date = LocalDate.parse(fields[1]);
        } catch (DateTimeParseException e) {
            reject(context, MR2Counters.INVALID_DATE);
            return;
        }

        // TRAIN protection: January and February 2025 only
        if (date.isBefore(TRAIN_START) || date.isAfter(TRAIN_END)) {
            reject(context, MR2Counters.OUT_OF_TRAIN_PERIOD);
            return;
        }

        try {
            hour = Integer.parseInt(fields[2]);
        } catch (NumberFormatException e) {
            reject(context, MR2Counters.INVALID_HOUR);
            return;
        }

        try {
            count = Long.parseLong(fields[3]);
        } catch (NumberFormatException e) {
            reject(context, MR2Counters.INVALID_COUNT);
            return;
        }

        try {
            sumDuration = Double.parseDouble(fields[4]);
        } catch (NumberFormatException e) {
            reject(context, MR2Counters.INVALID_DURATION);
            return;
        }

        try {
            sumDistance = Double.parseDouble(fields[5]);
        } catch (NumberFormatException e) {
            reject(context, MR2Counters.INVALID_DISTANCE);
            return;
        }

        if (locationId <= 0) {
            reject(context, MR2Counters.INVALID_LOCATION);
            return;
        }

        if (hour < 0 || hour > 23) {
            reject(context, MR2Counters.INVALID_HOUR);
            return;
        }

        if (count <= 0) {
            reject(context, MR2Counters.INVALID_COUNT);
            return;
        }

        if (!Double.isFinite(sumDuration) || sumDuration < 0) {
            reject(context, MR2Counters.INVALID_DURATION);
            return;
        }

        if (!Double.isFinite(sumDistance) || sumDistance < 0) {
            reject(context, MR2Counters.INVALID_DISTANCE);
            return;
        }

        DayOfWeek dayOfWeek = date.getDayOfWeek();

        String profileKey = locationId + "\t"
                + dayOfWeek.getValue() + "\t"
                + hour;

        String profileValue = count + "\t"
                + sumDuration + "\t"
                + sumDistance;

        context.write(new Text(profileKey), new Text(profileValue));

        context.getCounter(MR2Counters.VALID_RECORDS).increment(1);
    }

    private void reject(Context context, MR2Counters counter)
            throws IOException, InterruptedException {

        context.getCounter(MR2Counters.REJECTED_RECORDS).increment(1);
        context.getCounter(counter).increment(1);
    }
}
