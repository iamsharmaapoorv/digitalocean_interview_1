import pytest

from jobqueue.admission import Admission, Overload


def test_hysteresis_staleness_quota_and_reserved_capacity():
    now = [0.0]
    gate = Admission(2, 4, concurrency=1, rate=1, burst=2, clock=lambda: now[0])

    def rejected(owner, status):
        with pytest.raises(Overload) as err, gate.admit(owner):
            pytest.fail("unexpected admission")
        assert err.value.status == status

    rejected("a", 503)
    gate.observe(0)
    with gate.admit("a"):
        rejected("b", 503)
    with gate.admit("a"):
        pass
    rejected("a", 429)
    gate.observe(4)
    gate.observe(3)
    rejected("b", 503)
    gate.observe(2)
    now[0] += 1
    with gate.admit("a"):
        pass
    now[0] += 6
    rejected("b", 503)
