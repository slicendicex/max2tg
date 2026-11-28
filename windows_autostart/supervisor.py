"""Foreground WSL worker controlled over stdin/stdout by the Windows task."""

import asyncio
import ctypes
import ipaddress
import json
import os
import runpy
import selectors
import signal
import subprocess
import sys
import time

import httpx
from dotenv import load_dotenv

from app.max_auth import AUTH_REQUIRED_EXIT_CODE, is_rejected

ROUTE_INTERVAL = 10
LEASE_TIMEOUT = 45
HEALTH_INTERVAL = 10
STOP = "stop"


class Backoff:
    def __init__(self):
        self.reset()

    def reset(self):
        self.seconds = 2

    def next(self):
        delay = self.seconds
        self.seconds = min(60, delay * 2)
        return delay


def find_route():
    # Route lookup only. This sends no packets and also returns the chosen source IP.
    try:
        output = subprocess.check_output(
            ["ip", "-j", "-4", "route", "get", "1.1.1.1"],
            stderr=subprocess.DEVNULL,
            timeout=2,
        )
        route = json.loads(output)[0]
        gateway = str(ipaddress.IPv4Address(route["gateway"]))
        guest = str(ipaddress.IPv4Address(route["prefsrc"]))
        return gateway, guest
    except (OSError, subprocess.SubprocessError, ValueError, IndexError, KeyError):
        return None


def proxy_url(route):
    return f"socks5://{route[0]}:20808"


async def telegram_ready(proxy, token, base_url):
    # Use a fresh connection and an overall deadline (including DNS and TLS).
    if not token:
        return False
    try:
        async with asyncio.timeout(8), httpx.AsyncClient(
            proxy=proxy, trust_env=False, follow_redirects=False,
        ) as client:
            response = await client.post(f"{base_url}/bot{token}/getMe")
            response.raise_for_status()
            payload = response.json()
            return (
                isinstance(payload, dict)
                and payload.get("ok") is True
                and isinstance(payload.get("result"), dict)
                and payload["result"].get("is_bot") is True
            )
    except (httpx.HTTPError, httpx.InvalidURL, ValueError, TimeoutError):
        return False


def start_bot(proxy):
    env = dict(
        os.environ, TG_PROXY=proxy, DEBUG="0", MAX2TG_PRIVATE_LOGS="1",
        MAX2TG_HOLD_ON_AUTH_FAILURE="0",
    )
    return subprocess.Popen(
        [sys.executable, "-m", "windows_autostart.supervisor", str(os.getpid())],
        env=env, stdin=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def stop_bot(bot):
    if bot is None or bot.poll() is not None:
        return
    bot.send_signal(signal.SIGINT)
    try:
        bot.wait(timeout=3)
    except subprocess.TimeoutExpired:
        bot.kill()
        bot.wait()


class Supervisor:
    def __init__(self, token, base_url, max_token=None):
        self.token = token
        self.max_token = max_token
        self.base_url = base_url
        self.route = None
        self.ready_route = None
        self.last_lease = time.monotonic()
        self.next_route = self.next_probe = self.next_start = 0
        self.probe_backoff = Backoff()
        self.start_backoff = Backoff()
        self.bot = None
        self.bot_proxy = None
        self.bot_started = 0
        self.state = None

    def report(self, state):
        if self.state != state:
            print(f"state {state}", flush=True)
            self.state = state

    def set_ready_route(self, route):
        if route != self.ready_route:
            self.ready_route = route
            self.next_probe = 0
            self.probe_backoff.reset()

    def handle_command(self, command):
        if command == STOP:
            return False
        if command == "blocked":
            self.last_lease = time.monotonic()
            self.set_ready_route(None)
        elif self.route is not None and command == "ready " + " ".join(self.route):
            self.last_lease = time.monotonic()
            self.set_ready_route(self.route)
        return True

    def stop_current_bot(self):
        if self.bot is not None:
            stop_bot(self.bot)
            if self.bot.poll() == AUTH_REQUIRED_EXIT_CODE:
                raise SystemExit(AUTH_REQUIRED_EXIT_CODE)
            self.bot = None

    def send_route_heartbeat(self, now):
        if now < self.next_route:
            return
        self.next_route = now + ROUTE_INTERVAL
        route = find_route()
        if route != self.route:
            self.set_ready_route(None)
            self.route = route
        # Windows reconciles its network rules on every heartbeat.
        print("route " + (" ".join(route) if route else "unavailable"), flush=True)

    def tick(self, now):
        if self.bot is None:
            if self.max_token and is_rejected(self.max_token):
                raise SystemExit(AUTH_REQUIRED_EXIT_CODE)
        else:
            exit_code = self.bot.poll()
            if exit_code == AUTH_REQUIRED_EXIT_CODE:
                raise SystemExit(AUTH_REQUIRED_EXIT_CODE)
            if exit_code is not None:
                self.bot = None
                if now - self.bot_started >= 60:
                    self.start_backoff.reset()
                self.next_start = now + self.start_backoff.next()
                self.next_probe = min(self.next_probe, self.next_start)
                self.report("bot-exited")

        self.send_route_heartbeat(now)

        if self.ready_route is None:
            self.report("telegram-unavailable" if self.bot is not None else "waiting-network")
            return

        if now < self.next_probe:
            return

        proxy = proxy_url(self.ready_route)
        ready = asyncio.run(telegram_ready(proxy, self.token, self.base_url))
        now = time.monotonic()
        if not ready:
            self.next_probe = now + self.probe_backoff.next()
            self.report("telegram-unavailable" if self.bot is not None else "waiting-telegram")
            return

        self.probe_backoff.reset()
        self.next_probe = now + HEALTH_INTERVAL
        # The child reads TG_PROXY at startup. Only a verified new address
        # requires replacing a live child.
        if self.bot is not None and self.bot_proxy != proxy:
            self.stop_current_bot()
        if self.bot is None and now >= self.next_start:
            self.bot = start_bot(proxy)
            self.bot_proxy = proxy
            self.bot_started = now
        if self.bot is not None:
            self.report("bot-running")
        else:
            self.next_probe = min(self.next_probe, self.next_start)

    def run(self):
        # Read raw pipe bytes so a buffered reader cannot hide complete commands.
        pending = b""
        with selectors.DefaultSelector() as selector:
            selector.register(sys.stdin.fileno(), selectors.EVENT_READ)
            while time.monotonic() - self.last_lease < LEASE_TIMEOUT:
                if selector.select(timeout=1):
                    chunk = os.read(sys.stdin.fileno(), 4096)
                    if not chunk:
                        print("state wsl-control-closed", flush=True)
                        return
                    pending += chunk
                    while b"\n" in pending:
                        line, pending = pending.split(b"\n", 1)
                        if not self.handle_command(line.strip().decode("ascii")):
                            return
                    if len(pending) > 256:
                        print("state wsl-control-invalid", flush=True)
                        return
                self.tick(time.monotonic())
            print("state wsl-lease-expired", flush=True)


def run_bot(parent_pid):
    # Linux delivers SIGTERM even if the worker is killed before it can clean up.
    pr_set_pdeathsig = 1
    if ctypes.CDLL(None).prctl(pr_set_pdeathsig, signal.SIGTERM, 0, 0, 0) != 0:
        sys.exit(1)
    if os.getppid() != parent_pid:
        sys.exit(1)
    runpy.run_module("app.main", run_name="__main__")


def terminate(_signum, _frame):
    raise SystemExit(0)


def main():
    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGHUP, terminate)
    # Match dotenv precedence in app.config and keep tokens out of argv and protocol.
    load_dotenv(".env")
    supervisor = Supervisor(
        os.environ.get("TG_BOT_TOKEN"),
        (os.environ.get("TG_BASE_URL") or "https://api.telegram.org").rstrip("/"),
        os.environ.get("MAX_TOKEN"),
    )
    try:
        supervisor.run()
    finally:
        stop_bot(supervisor.bot)


if __name__ == "__main__":
    try:
        if len(sys.argv) == 2:
            run_bot(int(sys.argv[1]))
        else:
            main()
    except Exception:
        # Write only a fixed event to the worker channel; a child's stderr is discarded.
        if len(sys.argv) == 1:
            print("state wsl-worker-error", flush=True)
        sys.exit(1)
