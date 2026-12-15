from datetime import datetime, timezone
from typing import Optional


def build_s3_key(
    topic: str,
    partition: int,
    offset: int,
    event_time: Optional[str] = None,
) -> str:
    """Builds deterministic S3 object key according to data contract:

    raw/topic=<topic>/dt=<UTC-event-date>/partition=<partition>/offset=<zero-padded-offset>.json
    If event_time is missing or invalid, stores under unknown/ prefix.
    """
    offset_padded = f"{offset:020d}"
    invalid_key = f"raw/invalid/topic={topic}/partition={partition}/offset={offset_padded}.json"

    if not event_time:
        return invalid_key

    try:
        time_str = event_time.strip()
        if time_str.endswith("Z"):
            time_str = time_str[:-1] + "+00:00"
        dt_utc = datetime.fromisoformat(time_str).astimezone(timezone.utc)
    except (ValueError, TypeError):
        return invalid_key

    return (
        f"raw/topic={topic}/dt={dt_utc.strftime('%Y-%m-%d')}/"
        f"partition={partition}/offset={offset_padded}.json"
    )
