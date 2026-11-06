import sys
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

# EU summer time starts and ends at 01:00 UTC (Directive 2000/84/EC, articles 2 and 3); checking
# one minute either side of both 2026 switches catches a missing or outdated tz database.
WARSAW = ZoneInfo("Europe/Warsaw")
EXPECTED_OFFSETS = {
    datetime(2026, 3, 29, 0, 59, tzinfo=UTC): timedelta(hours=1),
    datetime(2026, 3, 29, 1, 0, tzinfo=UTC): timedelta(hours=2),
    datetime(2026, 10, 25, 0, 59, tzinfo=UTC): timedelta(hours=2),
    datetime(2026, 10, 25, 1, 0, tzinfo=UTC): timedelta(hours=1),
}


def find_wrong_offsets() -> list[str]:
    problems = []
    for instant, expected in EXPECTED_OFFSETS.items():
        actual = instant.astimezone(WARSAW).utcoffset()
        if actual != expected:
            problems.append(f"{instant.isoformat()}: expected {expected}, got {actual}")
    return problems


def main() -> int:
    problems = find_wrong_offsets()
    for problem in problems:
        sys.stderr.write(f"Europe/Warsaw offset wrong at {problem}\n")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
