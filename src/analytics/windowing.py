from datetime import datetime, timezone
from typing import Union


def window_start_utc(event_time: Union[str, datetime]) -> str:
    """Converts a timezone-aware ISO-8601 timestamp to UTC and floors it to a 1-minute window.

    Output format: YYYY-MM-DDTHH:MM:00Z

    Raises:
        ValueError: If event_time is naive (lacks timezone) or malformed.
    """
    if isinstance(event_time, str):
        raw = event_time.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as err:
            raise ValueError(f"Malformed ISO-8601 timestamp '{event_time}': {err}") from err
    elif isinstance(event_time, datetime):
        dt = event_time
    else:
        raise TypeError(f"Expected str or datetime, got {type(event_time).__name__}")

    if dt.tzinfo is None or dt.tzinfo.utcoffset(dt) is None:
        raise ValueError(f"Timestamp '{event_time}' is naive. Timezone information is strictly required.")

    dt_utc = dt.astimezone(timezone.utc).replace(second=0, microsecond=0)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:00Z")
