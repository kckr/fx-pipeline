"""TARGET business-day calendar (no third-party dependency).

The ECB publishes euro reference rates on TARGET business days: Monday to Friday except
1 January, Good Friday, Easter Monday, 1 May, 25 December and 26 December. These six closing days
have applied since 2002, which covers every date this pipeline loads by default.
"""

from __future__ import annotations

from datetime import date, timedelta


def easter_sunday(year: int) -> date:
    """Gregorian Easter Sunday (anonymous Gregorian algorithm, Meeus/Jones/Butcher)."""
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    weekday_shift = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * weekday_shift) // 451
    month, day = divmod(h + weekday_shift - 7 * m + 114, 31)
    return date(year, month, day + 1)


def target_holidays(year: int) -> dict[date, str]:
    """The six TARGET closing days of a year, keyed by date."""
    easter = easter_sunday(year)
    return {
        date(year, 1, 1): "New Year's Day",
        easter - timedelta(days=2): "Good Friday",
        easter + timedelta(days=1): "Easter Monday",
        date(year, 5, 1): "Labour Day",
        date(year, 12, 25): "Christmas Day",
        date(year, 12, 26): "Boxing Day",
    }


def is_business_day(day: date) -> bool:
    return day.weekday() < 5 and day not in target_holidays(day.year)


def business_days_between(after: date, before: date) -> list[date]:
    """TARGET business days strictly after `after` and strictly before `before`."""
    days = []
    current = after + timedelta(days=1)
    while current < before:
        if is_business_day(current):
            days.append(current)
        current += timedelta(days=1)
    return days
