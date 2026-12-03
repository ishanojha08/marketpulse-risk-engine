import pytest
from marketpulse.generator import Workload, generate_events

@pytest.fixture
def small_events():
    return list(generate_events(Workload(ticks=1000, seed=7, late_probability=0.1,
                                         duplicate_probability=0.05)))
