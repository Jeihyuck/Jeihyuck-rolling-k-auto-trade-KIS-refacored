"""One exact hard-stop predicate shared by canonical and read-only paths."""


def hard_stop_reached(pnl_pct: float, hard_stop: float) -> bool:
    return pnl_pct <= -hard_stop
