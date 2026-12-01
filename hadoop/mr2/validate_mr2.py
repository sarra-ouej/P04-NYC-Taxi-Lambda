import sys
import math

EXPECTED_COLUMNS = 10
EXPECTED_PROFILES = 36429

REL_TOL = 1e-9
ABS_TOL = 1e-9

def close(a, b):
    return math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)

def validate_file(path):
    total_lines = 0
    valid_lines = 0
    errors = []

    with open(path, "r", encoding="utf-8") as file:
        for line_number, raw_line in enumerate(file, start=1):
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

            total_lines += 1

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
                errors.append(f"Line {line_number}: non-finite numeric value")
                continue

            if location <= 0:
                errors.append(f"Line {line_number}: invalid LocationID")

            if not 1 <= weekday <= 7:
                errors.append(f"Line {line_number}: invalid DayOfWeek")

            if not 0 <= hour <= 23:
                errors.append(f"Line {line_number}: invalid Hour")

            if trips <= 0:
                errors.append(f"Line {line_number}: TotalTrips must be > 0")

            if occurrences <= 0:
                errors.append(
                    f"Line {line_number}: CalendarOccurrences must be > 0"
                )

            if total_duration < 0:
                errors.append(f"Line {line_number}: negative TotalDuration")

            if average_duration < 0:
                errors.append(f"Line {line_number}: negative AverageDuration")

            if total_distance < 0:
                errors.append(f"Line {line_number}: negative TotalDistance")

            if average_distance < 0:
                errors.append(f"Line {line_number}: negative AverageDistance")

            if trips > 0 and occurrences > 0:
                calculated_expected = trips / occurrences

                if not close(expected_demand, calculated_expected):
                    errors.append(
                        f"Line {line_number}: ExpectedDemand inconsistency"
                    )

            if trips > 0:
                calculated_avg_duration = total_duration / trips
                calculated_avg_distance = total_distance / trips

                if not close(average_duration, calculated_avg_duration):
                    errors.append(
                        f"Line {line_number}: AverageDuration inconsistency"
                    )

                if not close(average_distance, calculated_avg_distance):
                    errors.append(
                        f"Line {line_number}: AverageDistance inconsistency"
                    )

            if not any(
                error.startswith(f"Line {line_number}:")
                for error in errors
            ):
                valid_lines += 1

    print("=" * 60)
    print("MR2 GLOBAL VALIDATION")
    print("=" * 60)

    print(f"Total profiles read : {total_lines}")
    print(f"Valid profiles     : {valid_lines}")
    print(f"Invalid profiles   : {total_lines - valid_lines}")
    print(f"Expected profiles  : {EXPECTED_PROFILES}")

    if total_lines != EXPECTED_PROFILES:
        errors.append(
            f"Profile count mismatch: expected {EXPECTED_PROFILES}, "
            f"found {total_lines}"
        )

    print(f"Errors detected    : {len(errors)}")

    if errors:
        print("\nVALIDATION FAILED")
        print("\nFirst 20 errors:")

        for error in errors[:20]:
            print("-", error)

        return 1

    print("\nVALIDATION PASSED")
    print("All MR2 profiles are valid.")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python validate_mr2.py <profiles_file>")
        sys.exit(1)

    sys.exit(validate_file(sys.argv[1]))