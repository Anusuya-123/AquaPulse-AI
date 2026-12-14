from datetime import datetime, timedelta
from typing import Optional, Tuple

from app.utils.timeutils import aware, utcnow


def time_range(start: Optional[datetime], end: Optional[datetime]) -> Tuple[datetime, datetime]:
    end_ = aware(end) or utcnow()
    start_ = aware(start) or end_ - timedelta(hours=24)
    return start_, end_
