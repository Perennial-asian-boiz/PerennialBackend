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
    assert set(jobs) == {'daily_pipeline', 'gdelt_daily', 'sentiment_daily'}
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


def test_daemon_schedules_sentiment_daily_after_the_pipeline_and_gdelt(monkeypatch):
    """Sentiment's last step is the events job (S4-01), so 09:45 schedules both."""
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
    assert times == {'daily_pipeline': (9, 0), 'gdelt_daily': (9, 30), 'sentiment_daily': (9, 45)}
    function, trigger, options = jobs['sentiment_daily']
    assert str(trigger.timezone) == 'America/Los_Angeles'
    assert options['max_instances'] == 1 and options['coalesce'] is True
    assert options['misfire_grace_time'] == 3600
    assert ran == []  # only the pipeline catches up at startup
    function()
    (job, settings), = ran
    assert job == 'sentiment' and settings is scheduler.load_settings()


@pytest.mark.parametrize('code, raises', [(0, False), (1, True)])
def test_sentiment_job_turns_a_failed_or_skipped_run_into_a_failed_job(monkeypatch, code, raises):
    from src.pipeline import scheduler
    monkeypatch.setattr(scheduler, 'run_once', lambda job, settings: code)
    if raises:
        with pytest.raises(scheduler.SentimentRunFailed, match='^sentiment run failed$'):
            scheduler.run_sentiment_job()
    else:
        assert scheduler.run_sentiment_job() is None


def test_real_scheduler_executor_reports_a_failed_sentiment_run_safely(monkeypatch, caplog):
    """The job's own handler logs the redacted cause; the executor sees only the fixed text."""
    import logging
    from types import SimpleNamespace
    from apscheduler.events import EVENT_JOB_ERROR
    from apscheduler.executors.base import run_job
    from src.pipeline import scheduler

    sentinel = 'SYNTHETIC_SENTIMENT_SECRET'
    url = 'https://provider.invalid/?token=' + sentinel
    def broken(*args, **kwargs):
        raise RuntimeError(url)
    monkeypatch.setattr('src.db.session.make_engine', broken)
    job = SimpleNamespace(misfire_grace_time=None, func=scheduler.run_sentiment_job,
                          args=(scheduler.load_settings(),), kwargs={}, id='synthetic_sentiment_failure')
    with caplog.at_level(logging.INFO):
        events = run_job(job, 'default', [datetime.now(ZoneInfo('UTC'))], 'apscheduler.executors.default')
    event, = events
    assert event.code == EVENT_JOB_ERROR
    assert sentinel not in caplog.text and sentinel not in event.traceback
    assert type(event.exception).__name__ == 'SentimentRunFailed'
    assert event.exception.__context__ is None and event.exception.__cause__ is None
    assert str(event.exception) == 'sentiment run failed'

