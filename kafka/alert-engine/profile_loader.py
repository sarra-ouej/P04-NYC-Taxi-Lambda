import math
from pathlib import Path


class ProfileLoader:
    EXPECTED_COLUMNS = 10

    def __init__(self, profile_path):
        self.profile_path = Path(profile_path)
        self.profiles = {}

    def load(self):
        if not self.profile_path.exists():
            raise FileNotFoundError(
                f"MR2 profile file not found: {self.profile_path}"
            )

        profiles = {}
        valid_rows = 0
        rejected_rows = 0

        with self.profile_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                line = line.strip()

                if not line:
                    continue

                fields = line.split("\t")

                if len(fields) != self.EXPECTED_COLUMNS:
                    rejected_rows += 1
                    continue

                try:
                    location_id = int(fields[0])
                    day_of_week = int(fields[1])
                    hour = int(fields[2])

                    total_trips = int(fields[3])
                    calendar_occurrences = int(fields[4])

                    expected_demand = float(fields[5])
                    total_duration = float(fields[6])
                    average_duration = float(fields[7])

                    total_distance = float(fields[8])
                    average_distance = float(fields[9])

                except (ValueError, TypeError):
                    rejected_rows += 1
                    continue

                numeric_values = (
                    expected_demand,
                    total_duration,
                    average_duration,
                    total_distance,
                    average_distance,
                )

                if (
                    location_id <= 0
                    or not 1 <= day_of_week <= 7
                    or not 0 <= hour <= 23
                    or total_trips <= 0
                    or calendar_occurrences <= 0
                    or any(not math.isfinite(v) for v in numeric_values)
                    or any(v < 0 for v in numeric_values)
                ):
                    rejected_rows += 1
                    continue

                key = (location_id, day_of_week, hour)

                if key in profiles:
                    rejected_rows += 1
                    continue

                profiles[key] = {
                    "total_trips": total_trips,
                    "calendar_occurrences": calendar_occurrences,
                    "expected_demand": expected_demand,
                    "total_duration": total_duration,
                    "average_duration": average_duration,
                    "total_distance": total_distance,
                    "average_distance": average_distance,
                }

                valid_rows += 1

        if not profiles:
            raise ValueError("No valid MR2 historical profiles loaded.")

        self.profiles = profiles

        return {
            "profiles": profiles,
            "valid_rows": valid_rows,
            "rejected_rows": rejected_rows,
            "profile_count": len(profiles),
        }

    def get_profile(self, location_id, day_of_week, hour):
        key = (location_id, day_of_week, hour)
        return self.profiles.get(key)


if __name__ == "__main__":
    profile_path = (
        r"C:\P04\hadoop\mr2\mr2-historical-profiles"
        r"\mr2-profiles.tsv"
    )

    loader = ProfileLoader(profile_path)
    result = loader.load()

    print("===== MR2 PROFILE LOADER =====")
    print(f"Profiles loaded : {result['profile_count']}")
    print(f"Valid rows    : {result['valid_rows']}")
    print(f"Rejected rows : {result['rejected_rows']}")

    sample_key = next(iter(result["profiles"]))
    print(f"Sample key    : {sample_key}")
    print(f"Sample profile : {result['profiles'][sample_key]}")
