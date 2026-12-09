"""The acceptance measurement uses the scorer's own eligibility query."""

from app.services.scoring import _ELIGIBLE_INSTRUMENT_IDS_SQL
from app.workers.scheduler import _ELIGIBLE_INSTRUMENT_IDS_SQL as scheduler_eligibility_query
from scripts.measure_3850_acceptance import _ELIGIBLE_SQL
from scripts.measure_3903_acceptance import _ELIGIBLE_SQL as pe_measurement_eligibility_query


def test_3850_measurement_reuses_scoring_eligibility_query() -> None:
    """A scoring-gate change must also change its dependent populations."""
    assert _ELIGIBLE_SQL is _ELIGIBLE_INSTRUMENT_IDS_SQL
    assert pe_measurement_eligibility_query is _ELIGIBLE_INSTRUMENT_IDS_SQL
    assert scheduler_eligibility_query is _ELIGIBLE_INSTRUMENT_IDS_SQL
