import pytest

from kiln.queue.state import (
    TERMINAL_STATUSES,
    TRANSITIONS,
    InvalidStateTransitionError,
    JobStatus,
    assert_transition,
    new_uuid7,
)


def test_allowed_transitions_succeed() -> None:
    for current, targets in TRANSITIONS.items():
        for target in targets:
            assert_transition(current, target)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (current, target)
        for current in JobStatus
        for target in JobStatus
        if target not in TRANSITIONS[current]
    ],
)
def test_illegal_transitions_raise(current: JobStatus, target: JobStatus) -> None:
    with pytest.raises(InvalidStateTransitionError) as exc_info:
        assert_transition(current, target)
    assert exc_info.value.current is current
    assert exc_info.value.target is target


def test_terminal_statuses_have_expected_transitions() -> None:
    expected = frozenset({JobStatus.SUCCEEDED, JobStatus.DEAD, JobStatus.CANCELLED})
    assert expected == TERMINAL_STATUSES
    for status in JobStatus:
        with pytest.raises(InvalidStateTransitionError):
            assert_transition(JobStatus.SUCCEEDED, status)
        with pytest.raises(InvalidStateTransitionError):
            assert_transition(JobStatus.CANCELLED, status)


def test_new_uuid7_returns_version_7() -> None:
    first = new_uuid7()
    second = new_uuid7()
    assert first.version == 7
    assert second.version == 7
    assert first != second
