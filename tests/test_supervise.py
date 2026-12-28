"""The stream supervisor restarts a failed query on its own, without stopping the others."""

import threading

from spark_jobs.run_stream import supervise


class FakeQuery:
    def __init__(self, fail_after_polls=None, error="boom"):
        self.polls, self.fail_after, self.error, self.stopped = 0, fail_after_polls, error, False

    @property
    def isActive(self):
        self.polls += 1
        return not self.stopped and (self.fail_after is None or self.polls <= self.fail_after)

    def exception(self):
        return RuntimeError(self.error)

    def stop(self):
        self.stopped = True


def run(starters, stop_after_s=None, **kw):
    stop = threading.Event()
    if stop_after_s is not None:
        threading.Timer(stop_after_s, stop.set).start()
    return supervise(starters, stop, backoff_s=0, poll_s=0.01, **kw)


def test_failed_query_restarts_alone():
    started = {"bronze": [], "mule": []}

    def make(name, fail):
        def start():
            q = FakeQuery(fail_after_polls=fail if not started[name] else None)  # fails once, then fine
            started[name].append(q)
            return q
        return start

    result = run({"bronze": make("bronze", None), "mule": make("mule", 2)}, stop_after_s=0.3)
    assert result is None                              # stopped on request, nothing gave up
    assert len(started["mule"]) == 2                   # mule was restarted once
    assert len(started["bronze"]) == 1                 # bronze was never touched
    assert all(q.stopped for qs in started.values() for q in qs if q.fail_after is None)


def test_gives_up_after_max_restarts_and_stops_the_rest():
    bronze = []

    def start_bronze():
        bronze.append(FakeQuery())
        return bronze[-1]

    result = run({"bronze": start_bronze, "mule": lambda: FakeQuery(fail_after_polls=0, error="bad")},
                 max_restarts=2)
    assert result[0] == "mule" and "bad" in str(result[1])
    assert len(bronze) == 1 and bronze[0].stopped      # the healthy query is stopped cleanly at the end


def test_restart_count_resets_after_a_healthy_run():
    # fails 5 times in total, but each time after running "long enough": never gives up
    attempts = []

    def start():
        attempts.append(FakeQuery(fail_after_polls=1 if len(attempts) < 5 else None))
        return attempts[-1]

    result = run({"mule": start}, stop_after_s=0.4, max_restarts=2, healthy_s=0)
    assert result is None and len(attempts) == 6
