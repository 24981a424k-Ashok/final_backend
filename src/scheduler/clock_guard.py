"""Reconcile the interval timer with wall time after sleep or clock corrections."""
import time
from datetime import timedelta


class ScheduleClock:
    def __init__(self, wall=time.time, elapsed=time.monotonic):
        self.wall = wall
        self.elapsed = elapsed
        self.offset = self.wall() - self.elapsed()

    def reconcile(self, scheduler):
        offset = self.wall() - self.elapsed()
        drift = offset - self.offset
        if abs(drift) < 2:
            return 0
        self.offset = offset
        # The scheduler waits on a relative timer. Re-evaluate overdue tasks
        # on resume. Existing coalescing and database locks prevent parallel runs.
        if drift < 0:
            job = scheduler.get_job("full_news_cycle")
            if job is not None and job.next_run_time is not None:
                # Preserve the remaining interval across a backward time step.
                # Daily cron jobs intentionally stay on civil time.
                job.modify(next_run_time=job.next_run_time + timedelta(seconds=drift))
        scheduler.wakeup()
        return drift
