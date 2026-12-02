"""Dates de référence des rendements et des dépenses publiés."""


def common_close(rows):
    return next((row for row in reversed(rows)
                 if row.get("date") and row["date"] == row.get("fund_date")
                 and row.get("account") is not None and row.get("world") is not None), {})


def chart_rows(rows):
    for row in rows:
        if not row.get("fund_date") or row["fund_date"] != row["date"]:
            yield {**row, "world": None, "matched": None}
        else:
            yield row


def expense_dates(performance, usage):
    start = min((day for day, _ in performance.get("flows", [])), default=performance.get("start"))
    end = performance.get("end")
    days = [day for day, amount in usage.get("daily_project_eur", {}).items()
            if amount is not None and start and end and start <= day <= end]
    return (min(days), max(days)) if days else (None, None)
