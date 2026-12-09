"""Legacy schedule stays callable while production uses explicit database mode."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest


@pytest.fixture(autouse=True)
def synthetic_settings(monkeypatch):
    from src.pipeline import scheduler
    from src.settings import Settings

    settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://user:synthetic@localhost/test",
        fmp_api_key="synthetic-fmp",
        finnhub_api_key="synthetic-finnhub",
    )
    monkeypatch.setattr(scheduler, "load_settings", lambda: settings)


def test_legacy_schedule_preserves_daily_and_settlement_jobs(monkeypatch):
    from src.services.consensus_watchlist.scheduler import cron
    jobs = {}
    class Scheduler:
        def __init__(self, **kwargs):
            pass
        def add_job(self, function, trigger, **kwargs):
            jobs[kwargs['id']] = (function, trigger)
        def get_jobs(self):
            return []
        def start(self):
            pass
    monkeypatch.setattr(cron, 'BlockingScheduler', Scheduler)
    monkeypatch.setattr(cron, 'run_full_pipeline', lambda: None)
    cron.main()
    assert set(jobs) == {'daily_pipeline', 'short_interest'}
    assert jobs['short_interest'][0] is cron.run_short_interest
    trigger = jobs['short_interest'][1]
    next_time = trigger.get_next_fire_time(None, datetime(2026, 10, 2, tzinfo=ZoneInfo('America/Los_Angeles')))
    assert (next_time.day, next_time.hour, next_time.minute) == (15, 9, 10)


def test_database_schedule_runs_all_stages_at_startup_and_daily(monkeypatch):
    from src.pipeline import scheduler
    jobs, called = {}, []
    class Scheduler:
        def __init__(self, **kwargs):
            assert kwargs['timezone'] == 'America/Los_Angeles'
        def add_job(self, function, trigger, **kwargs):
            jobs[kwargs['id']] = (function, trigger, kwargs)
        def start(self):
            called.append('started')
    monkeypatch.setattr(scheduler, 'BlockingScheduler', Scheduler)
    monkeypatch.setattr(scheduler, 'run_full_pipeline', lambda _settings: called.append('run'))
    scheduler.main()
    assert called == ['run', 'started']
    assert set(jobs) == {'daily_pipeline', 'gdelt_daily', 'score_chain_daily'}
    _, trigger, options = jobs['daily_pipeline']
    assert str(trigger.timezone) == 'America/Los_Angeles'
    assert options['max_instances'] == 1 and options['coalesce'] is True


def test_database_scheduler_propagates_failure_and_disposes(monkeypatch):
    import pytest
    from src.pipeline import scheduler
    class Engine:
        disposed = False
        def dispose(self):
            self.disposed = True
    engine = Engine()
    monkeypatch.setattr(scheduler, 'make_engine', lambda _url, **kwargs: engine)
    def broken(_, **kwargs):
        raise RuntimeError('synthetic failure')
    monkeypatch.setattr(scheduler, 'run_pipeline', broken)
    with pytest.raises(scheduler.PipelineRunFailed, match='^database pipeline run failed$'):
        scheduler.run_full_pipeline()
    assert engine.disposed


@pytest.mark.parametrize('failure_stage', ['pipeline', 'engine', 'pipeline_and_dispose'])
def test_real_scheduler_executor_keeps_failure_logs_and_events_safe(monkeypatch, caplog, failure_stage):
    """Exercise APScheduler's own traceback logging and listener exception object."""
    import logging
    from types import SimpleNamespace
    from apscheduler.executors.base import run_job
    from sqlalchemy.exc import OperationalError
    from src.pipeline import scheduler

    sentinel = 'SYNTHETIC_SCHEDULER_SECRET'
    url = 'https://provider.invalid/?apikey=' + sentinel
    class Engine:
        disposed = False
        def dispose(self):
            self.disposed = True
            if failure_stage == 'pipeline_and_dispose':
                raise RuntimeError(url)
    engine = Engine()
    def broken(*args, **kwargs):
        try:
            raise ValueError(url)
        except ValueError as cause:
            raise OperationalError('SELECT 1', {}, Exception(url)) from cause
    monkeypatch.setattr(scheduler, 'make_engine', broken if failure_stage == 'engine' else lambda _url, **kwargs: engine)
    monkeypatch.setattr(scheduler, 'run_pipeline', broken)
    job = SimpleNamespace(misfire_grace_time=None, func=scheduler.run_full_pipeline,
                          args=(), kwargs={}, id='synthetic_safe_failure')
    with caplog.at_level(logging.INFO):
        events = run_job(job, 'default', [datetime.now(ZoneInfo('UTC'))], 'apscheduler.executors.default')
    event, = events
    assert sentinel not in caplog.text and url not in caplog.text
    assert sentinel not in str(event.exception) and url not in str(event.exception)
    assert sentinel not in event.traceback and url not in event.traceback
    assert type(event.exception).__name__ == 'PipelineRunFailed'
    assert event.exception.__context__ is None
    assert event.exception.__cause__ is None
    assert str(event.exception) == 'database pipeline run failed'
    assert engine.disposed is (failure_stage != 'engine')


def test_scheduler_sanitizes_disposal_errors(monkeypatch, caplog):
    from src.pipeline import scheduler
    class Engine:
        def dispose(self):
            raise RuntimeError('SYNTHETIC_DISPOSAL_SECRET')
    monkeypatch.setattr(scheduler, 'make_engine', lambda _url, **kwargs: Engine())
    monkeypatch.setattr(scheduler, 'run_pipeline', lambda engine, **kwargs: 42)
    assert scheduler.run_full_pipeline() == 42
    assert 'SYNTHETIC_DISPOSAL_SECRET' not in caplog.text
    assert 'engine dispose failed: RuntimeError' in caplog.text


def test_daemon_schedules_the_score_chain_daily_after_the_close(monkeypatch):
    """One chained job replaces the 09:45 sentiment run: it includes sentiment and
    events, and runs after the close so the prices step has a close to store."""
    from src.pipeline import scheduler
    jobs, ran = {}, []
    class Scheduler:
        def __init__(self, **kwargs):
            pass
        def add_job(self, function, trigger, **kwargs):
            jobs[kwargs['id']] = (function, trigger, kwargs)
        def start(self):
            pass
    monkeypatch.setattr(scheduler, 'BlockingScheduler', Scheduler)
    monkeypatch.setattr(scheduler, 'run_full_pipeline', lambda _settings: None)
    monkeypatch.setattr(scheduler, 'run_once', lambda job, settings: ran.append((job, settings)) or 0)
    scheduler.main()
    zone = ZoneInfo('America/Los_Angeles')
    start = datetime(2026, 12, 7, tzinfo=zone)
    times = {}
    for name, (_, trigger, _options) in jobs.items():
        fire = trigger.get_next_fire_time(None, start)
        times[name] = (fire.hour, fire.minute)
    assert times == {'daily_pipeline': (9, 0), 'gdelt_daily': (9, 30), 'score_chain_daily': (18, 0)}
    function, trigger, options = jobs['score_chain_daily']
    assert str(trigger.timezone) == 'America/Los_Angeles'
    assert options['max_instances'] == 1 and options['coalesce'] is True
    assert options['misfire_grace_time'] == 3600
    assert ran == []  # only the pipeline catches up at startup
    function()
    assert [job for job, _ in ran] == ['prices', 'fundamentals', 'fair_values', 'sentiment', 'scores']
    assert all(settings is scheduler.load_settings() for _, settings in ran)


def _chain(monkeypatch, codes):
    """Run the daily chain with each job's exit code (or exception) from `codes`."""
    from src.pipeline import scheduler
    real, ran = scheduler.run_once, []
    def fake(job, settings=None):
        if job == 'daily':
            return real(job, settings)
        ran.append(job)
        outcome = codes.get(job, 0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome
    monkeypatch.setattr(scheduler, 'run_once', fake)
    return scheduler.run_once('daily'), ran


def test_the_daily_chain_runs_each_job_in_the_order_they_feed_each_other(monkeypatch):
    code, ran = _chain(monkeypatch, {})
    assert code == 0
    assert ran == ['prices', 'fundamentals', 'fair_values', 'sentiment', 'scores']
    # scores reads what fundamentals and sentiment (with events) just stored
    assert ran.index('scores') > max(ran.index('fundamentals'), ran.index('sentiment'))
    assert ran.index('fair_values') > ran.index('fundamentals')


@pytest.mark.parametrize('failed, ran, skipped', [
    # fundamentals feeds fair_values and scores; sentiment (with events) reads neither
    ('fundamentals', ['prices', 'fundamentals', 'sentiment'], ['fair_values', 'scores']),
    ('sentiment', ['prices', 'fundamentals', 'fair_values', 'sentiment'], ['scores']),
    ('scores', ['prices', 'fundamentals', 'fair_values', 'sentiment', 'scores'], []),
])
def test_a_failed_step_holds_back_only_the_steps_that_read_it(monkeypatch, caplog, failed, ran, skipped):
    import logging
    with caplog.at_level(logging.INFO):
        code, did = _chain(monkeypatch, {failed: 1})
    assert code == 1 and did == ran
    for job in skipped:
        assert f'daily step={job} status=skipped needs=' in caplog.text
    assert f'daily step={failed} status=failed exit=1' in caplog.text
    assert 'daily run failed steps=' in caplog.text


def test_fundamentals_and_sentiment_both_failing_still_runs_prices_and_names_both(monkeypatch, caplog):
    import logging
    with caplog.at_level(logging.INFO):
        code, did = _chain(monkeypatch, {'fundamentals': 1, 'sentiment': 1})
    assert code == 1 and did == ['prices', 'fundamentals', 'sentiment']
    assert 'daily step=scores status=skipped needs=fundamentals,sentiment' in caplog.text
    assert 'daily run failed steps=fundamentals,scores,sentiment' in caplog.text


@pytest.mark.parametrize('failed', ['prices', 'fair_values'])
def test_prices_and_fair_values_never_hold_the_scores_back(monkeypatch, caplog, failed):
    """prices exits 1 with no run while the market is open; neither feeds a later step."""
    import logging
    with caplog.at_level(logging.WARNING):
        code, ran = _chain(monkeypatch, {failed: 1})
    assert code == 0 and ran[-1] == 'scores' and len(ran) == 5
    assert f'daily step={failed} status=failed exit=1' in caplog.text


def test_every_step_reads_only_steps_that_run_before_it():
    from src.pipeline import scheduler
    seen = set()
    for job, reads in scheduler.DAILY_STEPS:
        assert set(reads) <= seen
        seen.add(job)
    assert scheduler.DAILY_REQUIRED <= seen


def test_a_step_that_raises_is_a_failed_step_logged_without_its_message(monkeypatch, caplog):
    import logging
    sentinel = 'SYNTHETIC_DAILY_SECRET'
    with caplog.at_level(logging.INFO):
        code, ran = _chain(monkeypatch, {'sentiment': RuntimeError('https://provider.invalid/?token=' + sentinel)})
    assert code == 1 and ran[-1] == 'sentiment'  # scores, which reads it, is skipped
    assert sentinel not in caplog.text and 'daily step=sentiment raised' in caplog.text


@pytest.mark.parametrize('code, raises', [(0, False), (1, True)])
def test_daily_job_turns_a_failed_chain_into_a_failed_job(monkeypatch, code, raises):
    from src.pipeline import scheduler
    monkeypatch.setattr(scheduler, 'run_daily', lambda settings: code)
    if raises:
        with pytest.raises(scheduler.DailyRunFailed, match='^daily run failed$'):
            scheduler.run_daily_job()
    else:
        assert scheduler.run_daily_job() is None


def test_real_scheduler_executor_reports_a_failed_daily_run_safely(monkeypatch, caplog):
    """The job's own handler logs the redacted cause; the executor sees only the fixed text."""
    import logging
    from types import SimpleNamespace
    from apscheduler.events import EVENT_JOB_ERROR
    from apscheduler.executors.base import run_job
    from src.pipeline import scheduler

    sentinel = 'SYNTHETIC_DAILY_RUN_SECRET'
    url = 'https://provider.invalid/?token=' + sentinel
    def broken(*args, **kwargs):
        raise RuntimeError(url)
    monkeypatch.setattr('src.db.session.make_engine', broken)
    job = SimpleNamespace(misfire_grace_time=None, func=scheduler.run_daily_job,
                          args=(scheduler.load_settings(),), kwargs={}, id='synthetic_daily_failure')
    with caplog.at_level(logging.INFO):
        events = run_job(job, 'default', [datetime.now(ZoneInfo('UTC'))], 'apscheduler.executors.default')
    event, = events
    assert event.code == EVENT_JOB_ERROR
    assert sentinel not in caplog.text and sentinel not in event.traceback
    assert type(event.exception).__name__ == 'DailyRunFailed'
    assert event.exception.__context__ is None and event.exception.__cause__ is None
    assert str(event.exception) == 'daily run failed'

