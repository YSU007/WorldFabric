"""Sample admission for the opt-in causal clock capacity fixture."""

from dataclasses import dataclass


RAW_RESOURCES = "resource-samples-raw.jsonl"


@dataclass(frozen=True)
class SampleWindow:
    guaranteed: tuple[int, int]
    possible: tuple[int, int]
    marker_unix_ns: int

    def __post_init__(self):
        for interval in (self.guaranteed, self.possible):
            if (type(interval) is not tuple or len(interval) != 2 or
                    any(type(stamp) is not int for stamp in interval) or
                    not 0 < interval[0] < interval[1] < 1 << 63):
                raise ValueError("invalid causal sample window interval")
        if (not self.possible[0] <= self.guaranteed[0] < self.guaranteed[1] <= self.possible[1] or
                type(self.marker_unix_ns) is not int or not 0 < self.marker_unix_ns < 1 << 63):
            raise ValueError("inconsistent causal sample window")

    def contains(self, row):
        start, end = self.guaranteed
        left, right = self._monotonic_interval(row)
        return start <= left and right <= end

    def overlaps(self, row):
        start, end = self.possible
        left, right = self._monotonic_interval(row)
        return left <= end and start <= right

    def relative_interval(self, row):
        left, right = self._monotonic_interval(row)
        return left - self.guaranteed[0], right - self.guaranteed[0]

    @staticmethod
    def _monotonic_interval(row):
        left, right = row["started_monotonic_ns"], row["ended_monotonic_ns"]
        if type(left) is not int or type(right) is not int or not 0 < left <= right < 1 << 63:
            raise ValueError("invalid local sampling clock interval")
        return left, right

    def manifest(self):
        return {"guaranteed_monotonic_ns": list(self.guaranteed), "possible_monotonic_ns": list(self.possible),
                "windows_marker_unix_ns": self.marker_unix_ns}
