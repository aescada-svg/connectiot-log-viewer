from datetime import datetime, timedelta
from typing import Any

BUCKET_MINUTES = 5
BUCKET_SECONDS = BUCKET_MINUTES * 60
WINDOW_MINUTES = 120


def _parse_timestamp(ts_value: Any) -> datetime:
    """Parse log timestamp or fall back to current local time."""
    if isinstance(ts_value, datetime):
        return ts_value
    if isinstance(ts_value, str) and ts_value.strip():
        text = ts_value.strip()
        # Support common formats like "2026-11-29 17:03:39.250" or "17:03:39.250"
        now = datetime.now()
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
            try:
                return datetime.strptime(text, fmt)
            except ValueError:
                pass
        for fmt in ("%H:%M:%S.%f", "%H:%M:%S"):
            try:
                parsed_time = datetime.strptime(text, fmt).time()
                return datetime.combine(now.date(), parsed_time)
            except ValueError:
                pass
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            pass
    return datetime.now()


def _bucket_start(dt: datetime) -> datetime:
    """Floor a datetime down to its 5-minute bucket start."""
    floored_minute = (dt.minute // BUCKET_MINUTES) * BUCKET_MINUTES
    return dt.replace(minute=floored_minute, second=0, microsecond=0)


class RollingStats:
    """In-memory 5-minute bucket stats per manager over a rolling 1-hour window."""

    def __init__(self, window_minutes: int = WINDOW_MINUTES) -> None:
        self.window_minutes = window_minutes
        # Keyed by (bucket_iso, manager_id) -> {"total": int, "errors": int, "warnings": int}
        self._buckets: dict[tuple[str, str], dict[str, int]] = {}
        self._managers: set[str] = set()

    def prune(self, now: datetime | None = None) -> None:
        ref = now or datetime.now()
        cutoff = _bucket_start(ref) - timedelta(minutes=self.window_minutes)
        expired_keys = [
            key for key in self._buckets
            if datetime.fromisoformat(key[0]) < cutoff
        ]
        for key in expired_keys:
            del self._buckets[key]

    def record_entry(self, entry: dict[str, Any]) -> None:
        dt = _parse_timestamp(entry.get("ts"))
        self.prune(dt)

        bucket_dt = _bucket_start(dt)
        bucket_key = bucket_dt.isoformat()
        manager = str(entry.get("manager_id") or "Orphan")
        level = str(entry.get("level") or "").upper()

        self._managers.add(manager)
        cell = self._buckets.setdefault(
            (bucket_key, manager),
            {"total": 0, "errors": 0, "warnings": 0},
        )
        cell["total"] += 1
        if level == "ERROR":
            cell["errors"] += 1
        elif level in ("WARN", "WARNING"):
            cell["warnings"] += 1

    def get_snapshot(self, manager: str = "ALL", now: datetime | None = None) -> dict[str, Any]:
        ref = now or datetime.now()
        self.prune(ref)

        current_bucket = _bucket_start(ref)
        first_bucket = current_bucket - timedelta(minutes=self.window_minutes - BUCKET_MINUTES)

        # Build all 12 five-minute buckets in the last hour
        buckets: list[datetime] = []
        cursor = first_bucket
        while cursor <= current_bucket:
            buckets.append(cursor)
            cursor += timedelta(minutes=BUCKET_MINUTES)

        labels = [b.strftime("%H:%M") for b in buckets]
        totals: list[int] = []
        warnings: list[int] = []
        errors: list[int] = []

        selected_mgr = (manager or "ALL").strip()
        target_managers = (
            sorted(self._managers)
            if selected_mgr == "ALL"
            else [selected_mgr]
        )

        for b in buckets:
            b_key = b.isoformat()
            b_total = 0
            b_warn = 0
            b_err = 0
            for mgr in target_managers:
                cell = self._buckets.get((b_key, mgr))
                if cell:
                    b_total += cell["total"]
                    b_warn += cell["warnings"]
                    b_err += cell["errors"]
            totals.append(b_total)
            warnings.append(b_warn)
            errors.append(b_err)

        return {
            "window_minutes": self.window_minutes,
            "bucket_minutes": BUCKET_MINUTES,
            "manager": selected_mgr,
            "managers": sorted(self._managers),
            "labels": labels,
            "total": totals,
            "warnings": warnings,
            "errors": errors,
            "summary": {
                "total": sum(totals),
                "warnings": sum(warnings),
                "errors": sum(errors),
            },
        }