from src.worker_supervisor import MAX_AUTORESTARTS, Recovery


def test_connected_but_stalled_after_epoch_change_gets_bounded_restarts():
    state = Recovery()
    state.observe_epoch('old')
    assert not state.result(0) and not state.result(0)  # Don't kill an ordinarily busy worker.
    state.observe_epoch('new')
    assert not state.result(-1, child_exited=True)  # Don't churn while Redis is unreachable.
    for attempt in range(MAX_AUTORESTARTS):
        assert not state.result(0)
        assert state.result(0)
        state.restarted()
        assert state.restarts == attempt + 1
    assert not state.result(0) and not state.result(0, child_exited=True)


def test_successful_reconnect_clears_recovery_need():
    state = Recovery()
    state.observe_epoch('first')
    state.observe_epoch('second')
    assert not state.result(1)
    for _ in range(4):
        assert not state.result(0)
    assert state.result(0, child_exited=True)
