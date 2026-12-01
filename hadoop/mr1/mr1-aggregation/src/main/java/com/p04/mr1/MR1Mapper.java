package com.p04.mr1;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class MR1Mapper
        extends Mapper<LongWritable, Text, TripKey, TripStats> {

    private static final DateTimeFormatter TIMESTAMP_FORMAT =
            DateTimeFormatter.ISO_LOCAL_DATE_TIME;

    // Hadoop Counters
    public enum TripCounters {
        INPUT_RECORDS,
        VALID_TRIPS,
        REJECTED_TOTAL,
        MALFORMED_RECORD,
        INVALID_TIMESTAMP,
        INVALID_LOCATION,
        INVALID_DISTANCE,
        NON_POSITIVE_DURATION,
        DURATION_OVER_24H,
        LONG_TRIP_OVER_12H
    }

    @Override
    protected void map(
            LongWritable key,
            Text value,
            Context context
    ) throws IOException, InterruptedException {

        context.getCounter(TripCounters.INPUT_RECORDS).increment(1);

        String line = value.toString().trim();

        // 1. Vérifier la structure CSV
        String[] fields = line.split(",", -1);

        if (fields.length != 4) {
            reject(context, TripCounters.MALFORMED_RECORD);
            return;
        }

        // 2. Extraire les champs
        String pickupText = fields[0].trim();
        String dropoffText = fields[1].trim();
        String locationText = fields[2].trim();
        String distanceText = fields[3].trim();

        LocalDateTime pickup;
        LocalDateTime dropoff;

        // 3. Valider les timestamps
        try {
            pickup = LocalDateTime.parse(
                    pickupText,
                    TIMESTAMP_FORMAT
            );

            dropoff = LocalDateTime.parse(
                    dropoffText,
                    TIMESTAMP_FORMAT
            );

        } catch (Exception e) {
            reject(context, TripCounters.INVALID_TIMESTAMP);
            return;
        }

        // 4. Valider PULocationID
        int puLocationID;

        try {
            puLocationID = Integer.parseInt(locationText);

            if (puLocationID <= 0) {
                reject(context, TripCounters.INVALID_LOCATION);
                return;
            }

        } catch (NumberFormatException e) {
            reject(context, TripCounters.INVALID_LOCATION);
            return;
        }

        // 5. Valider trip_distance
        double distance;

        try {
            distance = Double.parseDouble(distanceText);

            if (!Double.isFinite(distance) || distance < 0) {
                reject(context, TripCounters.INVALID_DISTANCE);
                return;
            }

        } catch (NumberFormatException e) {
            reject(context, TripCounters.INVALID_DISTANCE);
            return;
        }

        // 6. Calculer la durée
        Duration tripDuration = Duration.between(
                pickup,
                dropoff
        );

        if (tripDuration.isZero() || tripDuration.isNegative()) {
            reject(context, TripCounters.NON_POSITIVE_DURATION);
            return;
        }

        // 7. Rejeter les trajets dépassant 24 heures
        if (tripDuration.compareTo(Duration.ofHours(24)) > 0) {
            reject(context, TripCounters.DURATION_OVER_24H);
            return;
        }

        // Conversion précise en minutes
        double durationMinutes =
                tripDuration.getSeconds() / 60.0
                + tripDuration.getNano() / 60_000_000_000.0;

        // 8. Signaler les trajets longs (> 12h), mais les conserver
        if (tripDuration.compareTo(Duration.ofHours(12)) > 0) {
            context.getCounter(
                    TripCounters.LONG_TRIP_OVER_12H
            ).increment(1);
        }

        // 9. Construire la clé composite
        String date = pickup.toLocalDate().toString();
        int hour = pickup.getHour();

        TripKey outputKey = new TripKey(
                puLocationID,
                date,
                hour
        );

        // 10. Créer les statistiques du trajet
        TripStats outputValue = new TripStats(
                1,
                durationMinutes,
                distance
        );

        // 11. Envoyer au Shuffle/Sort
        context.write(outputKey, outputValue);

        context.getCounter(
                TripCounters.VALID_TRIPS
        ).increment(1);
    }

    // Méthode centralisée pour gérer les rejets
    private void reject(
            Context context,
            TripCounters reason
    ) {

        context.getCounter(
                TripCounters.REJECTED_TOTAL
        ).increment(1);

        context.getCounter(reason).increment(1);
    }
}