"""The sweep scores by cells; that must give exactly what the rules give."""
from fractions import Fraction

from intelligence.eval import reference_rules, sweep
from intelligence.tests.test_eval_replay import SCENARIO

EDGES = [None, *sweep.RATIOS, Fraction(1), Fraction(29, 10), Fraction(31, 10), Fraction(100)]


def test_cell_score_matches_the_rules_for_every_setting():
    for th in sweep.grid():
        for ratio in EDGES:
            for same_day in range(0, 13):
                for new in (False, True):
                    f = reference_rules.Features(ratio, same_day, new, 5)
                    assert sweep.score_cell(sweep.cell_of(f), th) == reference_rules.score_features(f, th).score


def test_default_thresholds_are_the_engines():
    assert reference_rules.DEFAULT in set(sweep.grid())


def test_features_then_score_equals_score_all():
    feats = reference_rules.features_all(SCENARIO)
    assert {k: reference_rules.score_features(f) for k, f in feats.items()} == reference_rules.score_all(SCENARIO)
