import asyncio
import os
import subprocess
import sys
from collections import deque
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest

from app.max_auth import AUTH_REQUIRED_EXIT_CODE, remember_rejected
from app.process_lock import acquire
from windows_autostart import supervisor


def test_backoff_is_capped_and_can_reset():
    backoff = supervisor.Backoff()
    assert [backoff.next() for _ in range(9)] == [2, 4, 8, 16, 32, 60, 60, 60, 60]
    backoff.reset()
    assert backoff.next() == 2


def test_route_uses_gateway_and_chosen_source(monkeypatch):
    command = Mock(return_value=b'[{"gateway":"172.22.0.1","prefsrc":"172.22.1.7"}]')
    monkeypatch.setattr(supervisor.subprocess, "check_output", command)
    assert supervisor.find_route() == ("172.22.0.1", "172.22.1.7")
    command.return_value = b'[{"dev":"eth0"}]'
    assert supervisor.find_route() is None


@pytest.mark.parametrize(
    ("status", "payload", "expected"),
    [
        (200, {"ok": True, "result": {"is_bot": True}}, True),
        (200, {"ok": False}, False),
        (200, {"ok": True, "result": {"is_bot": False}}, False),
        (200, None, False),
        (401, {"ok": False}, False),
        (302, {"ok": True, "result": {"is_bot": True}}, False),
    ],
)
def test_get_me_validates_telegram_response(monkeypatch, status, payload, expected):
    def send(request):
        assert request.method == "POST"
        assert str(request.url) == "https://example.test/botdummy/getMe"
        if payload is None:
            return httpx.Response(status, content=b"not JSON")
        return httpx.Response(status, json=payload)

    client = httpx.AsyncClient

    def make_client(**kwargs):
        assert kwargs == {
            "proxy": "socks5://172.22.0.1:20808",
            "trust_env": False,
            "follow_redirects": False,
        }
        return client(transport=httpx.MockTransport(send))

    monkeypatch.setattr(supervisor.httpx, "AsyncClient", make_client)
    assert asyncio.run(
        supervisor.telegram_ready("socks5://172.22.0.1:20808", "dummy", "https://example.test")
    ) is expected


def test_supervisor_keeps_bot_running_through_telegram_outage(monkeypatch, capsys):
    clock = Mock(return_value=100)
    gateway = Mock(return_value=("172.22.0.1", "172.22.1.7"))
    monkeypatch.setattr(supervisor.time, "monotonic", clock)
    monkeypatch.setattr(supervisor, "find_route", gateway)
    app = Mock()
    app.poll.return_value = None
    start = Mock(return_value=app)
    stop = Mock()
    monkeypatch.setattr(supervisor, "start_bot", start)
    monkeypatch.setattr(supervisor, "stop_bot", stop)

    checks = iter([False, False, True, False, False, True, True, False, True])

    async def get_me(*_args):
        return next(checks)

    monkeypatch.setattr(supervisor, "telegram_ready", get_me)
    worker = supervisor.Supervisor("dummy", "https://example.test")

    def tick(now):
        clock.return_value = now
        worker.tick(now)

    tick(100)
    assert not start.called
    worker.handle_command("ready 172.22.0.1 172.22.1.8")
    tick(101)
    assert not start.called
    worker.handle_command("ready 172.22.0.1 172.22.1.7")
    tick(102)
    assert worker.next_probe == 104
    tick(104)
    assert worker.next_probe == 108
    assert not start.called
    tick(108)
    start.assert_called_once_with("socks5://172.22.0.1:20808")
    tick(118)
    assert worker.bot is app
    tick(120)
    assert worker.bot is app
    stop.assert_not_called()
    tick(124)
    assert start.call_count == 1

    # A temporary route failure and a changed guest address keep the same proxy.
    gateway.return_value = ("172.22.0.1", "172.22.1.8")
    tick(134)
    worker.handle_command("blocked")
    tick(135)
    assert worker.bot is app
    worker.handle_command("ready 172.22.0.1 172.22.1.8")
    tick(136)
    assert start.call_count == 1
    stop.assert_not_called()

    # A changed gateway replaces the child only after Telegram answers on it.
    gateway.return_value = ("172.24.0.1", "172.24.1.8")
    tick(144)
    worker.handle_command("ready 172.24.0.1 172.24.1.8")
    tick(145)
    assert worker.bot is app
    stop.assert_not_called()
    tick(147)
    stop.assert_called_once_with(app)
    assert start.call_count == 2
    start.assert_called_with("socks5://172.24.0.1:20808")
    output = capsys.readouterr().out
    assert "state waiting-telegram" in output
    assert "state bot-running" in output
    assert "state telegram-unavailable" in output
    assert "dummy" not in output


def test_bot_crash_backoff(monkeypatch):
    clock = Mock(return_value=100)
    monkeypatch.setattr(supervisor.time, "monotonic", clock)
    route = ("172.22.0.1", "172.22.1.7")
    monkeypatch.setattr(supervisor, "find_route", lambda: route)
    app = Mock()
    app.poll.return_value = 1
    start = Mock(return_value=app)
    monkeypatch.setattr(supervisor, "start_bot", start)

    async def get_me(*_args):
        return True

    monkeypatch.setattr(supervisor, "telegram_ready", get_me)
    worker = supervisor.Supervisor("dummy", "https://example.test")
    worker.tick(100)
    worker.handle_command("ready 172.22.0.1 172.22.1.7")
    worker.tick(100)
    clock.return_value = 101
    worker.tick(101)
    assert worker.next_start == 103
    clock.return_value = 103
    worker.tick(103)
    assert start.call_count == 2
    worker.tick(104)
    assert worker.next_start == 108


def test_runtime_configuration_does_not_change_parent_environment(monkeypatch):
    monkeypatch.setenv("TG_PROXY", "socks5://old:20808")
    monkeypatch.setenv("DEBUG", "true")
    popen = Mock()
    monkeypatch.setattr(supervisor.subprocess, "Popen", popen)
    supervisor.start_bot("socks5://new:20808")
    env = popen.call_args.kwargs["env"]
    assert env["TG_PROXY"] == "socks5://new:20808"
    assert env["DEBUG"] == "0"
    assert env["MAX2TG_PRIVATE_LOGS"] == "1"
    assert os.environ["TG_PROXY"] == "socks5://old:20808"
    assert os.environ["DEBUG"] == "true"


@pytest.mark.skipif(sys.platform != "linux", reason="Linux abstract socket lock")
def test_second_cli_instance_cannot_take_lock():
    first = acquire()
    try:
        result = subprocess.run(
            [sys.executable, "-m", "app.main"],
            capture_output=True, text=True, timeout=5,
        )
        assert result.returncode == 1
        assert result.stderr.strip() == "Cannot acquire the max2tg instance lock."
    finally:
        first.close()
    acquire().close()


def test_stop_or_eof_ends_worker_without_starting_bot(tmp_path):
    # No .env is present in the child working directory and no route is acknowledged.
    checkout = Path(__file__).resolve().parents[1]
    env = dict(os.environ, PYTHONPATH=str(checkout), MAX_TOKEN="")
    for command in ("stop\n", ""):
        result = subprocess.run(
            [sys.executable, "-m", "windows_autostart.supervisor"],
            input=command, env=env, cwd=tmp_path, capture_output=True, text=True, timeout=5,
        )
        assert result.returncode == 0
        assert "bot-running" not in result.stdout
        assert result.stderr == ""


def test_auth_exit_stops_worker_without_a_rejection_marker(monkeypatch, tmp_path):
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    worker = supervisor.Supervisor("dummy", "https://example.test", "dummy-not-rejected")
    worker.bot = Mock()
    worker.bot.poll.return_value = AUTH_REQUIRED_EXIT_CODE
    route = Mock()
    start = Mock()
    monkeypatch.setattr(supervisor, "find_route", route)
    monkeypatch.setattr(supervisor, "start_bot", start)

    with pytest.raises(SystemExit) as stopped:
        worker.tick(100)

    assert stopped.value.code == AUTH_REQUIRED_EXIT_CODE
    route.assert_not_called()
    start.assert_not_called()


def test_rejected_token_stops_fresh_worker_before_network_probe(monkeypatch, tmp_path):
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    remember_rejected("dummy-max-token")
    worker = supervisor.Supervisor("dummy", "https://example.test", "dummy-max-token")
    route = Mock()
    monkeypatch.setattr(supervisor, "find_route", route)

    with pytest.raises(SystemExit) as stopped:
        worker.tick(100)

    assert stopped.value.code == AUTH_REQUIRED_EXIT_CODE
    route.assert_not_called()


@pytest.mark.parametrize("blocked_until", [None, 120])
def test_worker_heartbeats_for_over_five_minutes(monkeypatch, blocked_until):
    now = 0
    route_frames = []
    states = []
    commands = deque()
    route = "192.0.2.1 192.0.2.2"
    bot = Mock()
    bot.poll.return_value = None
    start = Mock(return_value=bot)
    stop = Mock()

    class ControlPipe:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def register(self, *_args):
            pass

        def select(self, timeout):
            nonlocal now
            now += timeout
            if now >= 331:
                commands.append(b"stop\n")
            return bool(commands)

    def receive_worker_frame(message, *, flush):
        if message == f"route {route}":
            route_frames.append(now)
            blocked = blocked_until is not None and 50 <= now < blocked_until
            reply = "blocked" if blocked else f"ready {route}"
            commands.append((reply + "\n").encode("ascii"))
        else:
            states.append(message)

    async def get_me(*_args):
        return True

    monkeypatch.setattr(supervisor, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(supervisor, "selectors", SimpleNamespace(
        DefaultSelector=ControlPipe, EVENT_READ=1,
    ))
    monkeypatch.setattr(supervisor, "sys", SimpleNamespace(stdin=SimpleNamespace(fileno=lambda: 0)))
    monkeypatch.setattr(supervisor, "os", SimpleNamespace(read=lambda *_args: commands.popleft()))
    monkeypatch.setattr(supervisor, "print", receive_worker_frame, raising=False)
    monkeypatch.setattr(supervisor, "find_route", lambda: tuple(route.split()))
    monkeypatch.setattr(supervisor, "telegram_ready", get_me)
    monkeypatch.setattr(supervisor, "start_bot", start)
    monkeypatch.setattr(supervisor, "stop_bot", stop)

    worker = supervisor.Supervisor("dummy", "https://example.test")
    worker.run()

    assert now == 331
    assert route_frames == list(range(1, 331, supervisor.ROUTE_INTERVAL))
    assert worker.last_lease == route_frames[-1] + 1
    assert worker.bot is bot
    start.assert_called_once_with("socks5://192.0.2.1:20808")
    stop.assert_not_called()
    if blocked_until is not None:
        assert states == [
            "state waiting-network", "state bot-running",
            "state telegram-unavailable", "state bot-running",
        ]
    else:
        assert states == ["state waiting-network", "state bot-running"]
