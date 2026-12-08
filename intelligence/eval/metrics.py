"""Precision and recall for risk levels against fraud labels."""
from dataclasses import dataclass
from typing import Iterable

FLAG_LEVELS = {
    "MEDIUM or HIGH": {"MEDIUM", "HIGH"},
    "HIGH only": {"HIGH"},
}


@dataclass(frozen=True)
class Confusion:
    flagged: int
    true_positives: int
    total: int
    total_fraud: int

    @property
    def precision(self) -> float:
        """Of the transactions flagged, the share that were fraud."""
        return self.true_positives / self.flagged if self.flagged else 0.0

    @property
    def recall(self) -> float:
        """Of the fraud, the share that was flagged."""
        return self.true_positives / self.total_fraud if self.total_fraud else 0.0

    @property
    def base_rate(self) -> float:
        """Precision from flagging at random."""
        return self.total_fraud / self.total if self.total else 0.0

    @property
    def lift(self) -> float:
        """How many times better than random the precision is."""
        return self.precision / self.base_rate if self.base_rate else 0.0

    @property
    def flag_rate(self) -> float:
        return self.flagged / self.total if self.total else 0.0


def confusion(pairs: Iterable[tuple[bool, bool]]) -> Confusion:
    """pairs: (flagged, is_fraud) for each transaction."""
    flagged = tp = total = fraud = 0
    for is_flagged, is_fraud in pairs:
        total += 1
        fraud += is_fraud
        flagged += is_flagged
        tp += is_flagged and is_fraud
    return Confusion(flagged, tp, total, fraud)
