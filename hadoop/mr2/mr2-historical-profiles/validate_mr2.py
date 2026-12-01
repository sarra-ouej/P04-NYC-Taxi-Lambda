
import sys
import math
from datetime import date, timedelta

EXPECTED_COLUMNS = 10
EXPECTED_PROFILES = 36429

TRAIN_START = date(2025, 1, 1)
TRAIN_END = date(2025, 2, 28)

REL_TOL = 1e-9
ABS_TOL = 1e-9


def close(a, b):
    return math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)


def calculate_weekday_occurrences():
    occurrences = [0] * 8

    current = TRAIN_START

    while current <= TRAIN_END:
        weekday = current.isoweekday()  # Monday=1, Sunday=7
        occurrences[weekday] += 1
        current += timedelta(days=1)

    return occurrences


def validate_file(path):
    total_lines = 0
    valid_lines = 0

    errors = []
    duplicate_keys = 0
    unique_keys = set()

    weekday_occurrences = calculate_weekday_occurrences()

    with open(path, "r", encoding="utf-8") as file:
        for line_number, raw_line in enumerate(file, start=1):
            total_lines += 1
            line = raw_line.rstrip("\n\r")

            if not line:
                errors.append(f"Line {line_number}: empty line")
                continue

            fields = line.split("\t")

            if len(fields) != EXPECTED_COLUMNS:
                errors.append(
                    f"Line {line_number}: expected 10 columns, "
                    f"found {len(fields)}"
                )
                continue

            try:
                location = int(fields[0])
                weekday = int(fields[1])
                hour = int(fields[2])
                trips = int(fields[3])
                occurrences = int(fields[4])

                expected_demand = float(fields[5])
                total_duration = float(fields[6])
                average_duration = float(fields[7])
                total_distance = float(fields[8])
                average_distance = float(fields[9])

            except ValueError:
                errors.append(f"Line {line_number}: invalid numeric value")
                continue

            numeric_values = [
                expected_demand,
                total_duration,
                average_duration,
                total_distance,
                average_distance
            ]

            if not all(math.isfinite(v) for v in numeric_values):
                errors.append(
                    f"Line {line_number}: non-finite numeric value"
                )
                continue

            line_errors = []

            # Basic validation
            if location <= 0:
                line_errors.append("invalid LocationID")

            if not 1 <= weekday <= 7:
                line_errors.append("invalid DayOfWeek")

            if not 0 <= hour <= 23:
                line_errors.append("invalid Hour")

            if trips <= 0:
                line_errors.append("TotalTrips must be > 0")

            if occurrences <= 0:
                line_errors.append("CalendarOccurrences must be > 0")

            if total_duration < 0:
                line_errors.append("negative TotalDuration")

            if average_duration < 0:
                line_errors.append("negative AverageDuration")

            if total_distance < 0:
                line_errors.append("negative TotalDistance")

            if average_distance < 0:
                line_errors.append("negative AverageDistance")

            # Duplicate key validation
            key = (location, weekday, hour)

            if key in unique_keys:
                duplicate_keys += 1
                line_errors.append(
                    f"duplicate profile key {key}"
                )
            else:
                unique_keys.add(key)

            # CalendarOccurrences validation
            if 1 <= weekday <= 7:
                expected_occurrences = weekday_occurrences[weekday]

                if occurrences != expected_occurrences:
                    line_errors.append(
                        f"CalendarOccurrences mismatch: "
                        f"expected {expected_occurrences}, "
                        f"found {occurrences}"
                    )

            # ExpectedDemand validation
            if trips > 0 and occurrences > 0:
                calculated_expected = trips / occurrences

                if not close(expected_demand, calculated_expected):
                    line_errors.append(
                        "ExpectedDemand inconsistency"
                    )

            # AverageDuration validation
            if trips > 0:
                calculated_avg_duration = total_duration / trips

                if not close(
                    average_duration,
                    calculated_avg_duration
                ):
                    line_errors.append(
                        "AverageDuration inconsistency"
                    )

            # AverageDistance validation
            if trips > 0:
                calculated_avg_distance = total_distance / trips

                if not close(
                    average_distance,
                    calculated_avg_distance
                ):
                    line_errors.append(
                        "AverageDistance inconsistency"
                    )

            if line_errors:
                for error in line_errors:
                    errors.append(
                        f"Line {line_number}: {error}"
                    )
            else:
                valid_lines += 1

    # Summary
    print("=" * 60)
    print("MR2 GLOBAL STATISTICAL AUDIT")
    print("=" * 60)

    print(f"Total profiles read : {total_lines}")
    print(f"Valid profiles     : {valid_lines}")
    print(f"Invalid profiles   : {total_lines - valid_lines}")
    print(f"Expected profiles  : {EXPECTED_PROFILES}")
    print(f"Unique profile keys: {len(unique_keys)}")
    print(f"Duplicate keys    : {duplicate_keys}")
    print(f"Errors detected   : {len(errors)}")

    print("\nTRAIN CALENDAR OCCURRENCES")
    print("-" * 40)

    for weekday in range(1, 8):
        print(
            f"Day {weekday}: "
            f"{weekday_occurrences[weekday]} occurrences"
        )

    # Global checks
    if total_lines != EXPECTED_PROFILES:
        errors.append(
            f"Profile count mismatch: expected "
            f"{EXPECTED_PROFILES}, found {total_lines}"
        )

    if len(unique_keys) != total_lines:
        errors.append(
            "Global uniqueness check failed"
        )

    if duplicate_keys > 0:
        errors.append(
            f"{duplicate_keys} duplicate profile keys found"
        )

    print("\n" + "=" * 60)

    if errors:
        print("VALIDATION FAILED")
        print(f"Total audit errors: {len(errors)}")

        print("\nFirst 20 errors:")

        for error in errors[:20]:
            print("-", error)

        return 1

    print("VALIDATION PASSED")
    print("All MR2 profiles passed the statistical audit.")
    print("Profile keys are unique.")
    print("CalendarOccurrences are correct.")
    print("All formulas are consistent.")

    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python validate_mr2.py <profiles_file>")
        sys.exit(1)

    sys.exit(validate_file(sys.argv[1]))
