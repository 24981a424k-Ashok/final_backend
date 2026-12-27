"""Deterministic clock jumps, no changes to the host clock."""
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

from apscheduler.schedulers.background import BackgroundScheduler
from src.scheduler.clock_guard import ScheduleClock


def check():
    times = [10000.0, 100.0]
    clock = ScheduleClock(lambda: times[0], lambda: times[1])
    scheduler = BackgroundScheduler(timezone=timezone.utc)
    scheduler.start(paused=True)
    try:
        start = datetime.now(timezone.utc) + timedelta(minutes=15)
        job = scheduler.add_job(lambda: None, "interval", minutes=15, next_run_time=start,
                                id="full_news_cycle", coalesce=True, max_instances=1)
        daily = scheduler.add_job(lambda: None, "cron", hour=8)
        original = daily.next_run_time
        scheduler.wakeup = Mock(wraps=scheduler.wakeup)
        for delta in (1, 200, 900):
            times[0] += delta
            times[1] += delta
            assert not clock.reconcile(scheduler)
        scheduler.wakeup.assert_not_called()
        times[0] += 21.3
        assert abs(clock.reconcile(scheduler) - 21.3) < 0.001
        scheduler.wakeup.assert_called_once()
        assert not clock.reconcile(scheduler)
        assert job.next_run_time == start
        times[0] -= 75
        assert clock.reconcile(scheduler) == -75
        assert job.next_run_time == start - timedelta(seconds=75)
        assert daily.next_run_time == original
        assert not clock.reconcile(scheduler)
        times[0] += 7200
        assert clock.reconcile(scheduler) == 7200
        assert scheduler.wakeup.call_count == 3 and not clock.reconcile(scheduler)
        print("PASS steady clock, forward step, backward step, resume, unaffected daily cron")
    finally:
        scheduler.shutdown()


if __name__ == "__main__":
    check()
