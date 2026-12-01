
package com.p04.mr2;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.time.DayOfWeek;
import java.time.LocalDate;

public class MR2Reducer extends Reducer<Text, Text, Text, Text> {

    private static final LocalDate TRAIN_START = LocalDate.of(2025, 1, 1);
    private static final LocalDate TRAIN_END = LocalDate.of(2025, 2, 28);

    private final int[] weekdayOccurrences = new int[8];

    public enum MR2ReducerCounters {
        REDUCED_PROFILES,
        INVALID_KEYS,
        INVALID_VALUES,
        NUMERIC_OVERFLOW
    }

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {

        calculateWeekdayOccurrences();
    }

    private void calculateWeekdayOccurrences() {

        LocalDate current = TRAIN_START;

        while (!current.isAfter(TRAIN_END)) {

            int dayOfWeek = current.getDayOfWeek().getValue();

            weekdayOccurrences[dayOfWeek]++;

            current = current.plusDays(1);
        }
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        // 1. Validation de la clé
        String[] keyFields = key.toString().split("\\t", -1);

        if (keyFields.length != 3) {
            context.getCounter(MR2ReducerCounters.INVALID_KEYS).increment(1);
            return;
        }

        int locationId;
        int dayOfWeek;
        int hour;

        try {

            locationId = Integer.parseInt(keyFields[0]);
            dayOfWeek = Integer.parseInt(keyFields[1]);
            hour = Integer.parseInt(keyFields[2]);

        } catch (NumberFormatException e) {

            context.getCounter(MR2ReducerCounters.INVALID_KEYS).increment(1);
            return;
        }

        if (locationId <= 0
                || dayOfWeek < 1 || dayOfWeek > 7
                || hour < 0 || hour > 23) {

            context.getCounter(MR2ReducerCounters.INVALID_KEYS).increment(1);
            return;
        }

        // 2. Initialisation des totaux
        long totalTrips = 0;
        double totalDuration = 0.0;
        double totalDistance = 0.0;

        // 3. Agrégation des valeurs
        for (Text value : values) {

            String[] fields = value.toString().split("\\t", -1);

            if (fields.length != 3) {

                context.getCounter(MR2ReducerCounters.INVALID_VALUES)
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

                    context.getCounter(MR2ReducerCounters.INVALID_VALUES)
                            .increment(1);
                    continue;
                }

                // Protection contre les débordements numériques
                long candidateTrips = Math.addExact(totalTrips, count);

                double candidateDuration = totalDuration + sumDuration;
                double candidateDistance = totalDistance + sumDistance;

                if (!Double.isFinite(candidateDuration)
                        || !Double.isFinite(candidateDistance)) {

                    context.getCounter(MR2ReducerCounters.NUMERIC_OVERFLOW)
                            .increment(1);
                    continue;
                }

                totalTrips = candidateTrips;
                totalDuration = candidateDuration;
                totalDistance = candidateDistance;

            } catch (NumberFormatException e) {

                context.getCounter(MR2ReducerCounters.INVALID_VALUES)
                        .increment(1);

            } catch (ArithmeticException e) {

                context.getCounter(MR2ReducerCounters.NUMERIC_OVERFLOW)
                        .increment(1);
            }
        }

        // 4. Protection contre un profil vide
        if (totalTrips <= 0) {
            return;
        }

        // 5. Occurrences calendaires du jour de semaine
        int calendarOccurrences = weekdayOccurrences[dayOfWeek];

        if (calendarOccurrences <= 0) {
            return;
        }

        // 6. Calcul des statistiques historiques
        double expectedDemand =
                (double) totalTrips / calendarOccurrences;

        double averageDuration =
                totalDuration / totalTrips;

        double averageDistance =
                totalDistance / totalTrips;

        // 7. Validation finale des statistiques
        if (!Double.isFinite(expectedDemand)
                || !Double.isFinite(averageDuration)
                || !Double.isFinite(averageDistance)) {

            context.getCounter(MR2ReducerCounters.NUMERIC_OVERFLOW)
                    .increment(1);
            return;
        }

        // 8. Construction du profil historique
        String profileValue = totalTrips + "\t"
                + calendarOccurrences + "\t"
                + expectedDemand + "\t"
                + totalDuration + "\t"
                + averageDuration + "\t"
                + totalDistance + "\t"
                + averageDistance;

        // 9. Écriture du profil
        context.write(key, new Text(profileValue));

        context.getCounter(MR2ReducerCounters.REDUCED_PROFILES)
                .increment(1);
    }
}
