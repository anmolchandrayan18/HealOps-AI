import os
import subprocess
import sys
import threading
import time
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, TypeVar

import streamlit as st


_RecoveryResult = TypeVar("_RecoveryResult")


class RuntimeManager:
    """Thread-safe, process-wide state and lifecycle manager for HealOps services."""

    def __init__(self, event_limit: int = 30) -> None:
        if event_limit < 1:
            raise ValueError("event_limit must be at least 1")

        self._state_lock = threading.RLock()
        self._recovery_condition = threading.Condition(self._state_lock)
        self._lifecycle_lock = threading.RLock()
        self._service_locks: dict[str, threading.RLock] = {}
        self._services: dict[str, dict[str, Any]] = {}
        self._project_root: Optional[Path] = None
        self._python_executable: Optional[str] = None
        self._configuration: Optional[tuple[Any, ...]] = None

        self._processes: dict[str, Optional[subprocess.Popen]] = {}
        self._desired_running = False
        self._stop_requested = False
        self._intentionally_stopped: set[str] = set()
        self._auto_heal_enabled = True
        self._recovery_state: dict[str, dict[str, Any]] = {}
        self._active_recovery_requests: dict[str, int] = {}
        self._last_monitoring_sample_at: dict[str, Optional[float]] = {}
        self._active_anomalies: dict[str, tuple[str, ...]] = {}
        self._events: deque[dict[str, Any]] = deque(maxlen=event_limit)
        self._shutdown_complete = False

    def configure(
        self,
        services: Mapping[str, Mapping[str, Any]],
        project_root: Path,
        python_executable: Optional[str] = None,
    ) -> None:
        normalized: dict[str, dict[str, Any]] = {}
        for service_name, config in services.items():
            service_id = config.get("name")
            port = config.get("port")
            if not isinstance(service_id, str) or not service_id:
                raise ValueError(f"Invalid service identifier for {service_name!r}")
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError(f"Invalid port for {service_name!r}")
            normalized[service_name] = {"name": service_id, "port": port}

        if not normalized:
            raise ValueError("At least one service must be configured")

        root = Path(project_root).resolve()
        executable = python_executable or sys.executable
        signature = (
            tuple((name, config["name"], config["port"]) for name, config in normalized.items()),
            str(root),
            executable,
        )

        with self._lifecycle_lock:
            with self._state_lock:
                if self._configuration is not None:
                    if self._configuration != signature:
                        raise RuntimeError("RuntimeManager is already configured differently")
                    return

                self._configuration = signature
                self._services = normalized
                self._project_root = root
                self._python_executable = executable
                self._processes = {name: None for name in normalized}
                self._service_locks = {
                    name: threading.RLock() for name in normalized
                }
                self._recovery_state = {
                    name: {
                        "consecutive_high_samples": 0,
                        "cooldown_until": 0.0,
                        "recovering": False,
                    }
                    for name in normalized
                }
                self._active_recovery_requests = {
                    name: 0 for name in normalized
                }
                self._last_monitoring_sample_at = {
                    name: None for name in normalized
                }
                self._active_anomalies = {name: () for name in normalized}

    def _require_service(self, name: str) -> None:
        with self._state_lock:
            if self._configuration is None:
                raise RuntimeError(
                    "RuntimeManager must be configured before managing services"
                )
            if name not in self._services:
                raise KeyError(f"Unknown service: {name}")

    def _spawn_locked(self, name: str) -> Optional[subprocess.Popen]:
        self._require_service(name)
        with self._state_lock:
            if (
                self._shutdown_complete
                or self._stop_requested
                or not self._desired_running
                or name in self._intentionally_stopped
            ):
                return None
            config = self._services[name]
            env = os.environ.copy()
            env["SERVICE_NAME"] = config["name"]
            env["SERVICE_PORT"] = str(config["port"])
            creationflags = (
                getattr(subprocess, "CREATE_NO_WINDOW", 0)
                if os.name == "nt"
                else 0
            )
            proc = subprocess.Popen(
                [
                    self._python_executable,
                    str(self._project_root / "services" / "service.py"),
                ],
                cwd=str(self._project_root),
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=creationflags,
            )
            self._processes[name] = proc
            self._intentionally_stopped.discard(name)
        return proc

    def _ensure_service_started(self, name: str) -> Optional[subprocess.Popen]:
        self._require_service(name)
        with self._service_locks[name]:
            with self._state_lock:
                if (
                    not self._desired_running
                    or self._stop_requested
                    or name in self._intentionally_stopped
                ):
                    return None
                proc = self._processes[name]
                if proc is not None and proc.poll() is None:
                    return proc
            if proc is not None:
                proc.wait()
            return self._spawn_locked(name)

    def start_service(self, name: str) -> subprocess.Popen:
        self._require_service(name)
        with self._lifecycle_lock:
            with self._state_lock:
                if self._shutdown_complete:
                    raise RuntimeError("RuntimeManager has shut down")
                if self._stop_requested:
                    raise RuntimeError("Stop All is in progress")
                self._desired_running = True
                self._intentionally_stopped.discard(name)
            proc = self._ensure_service_started(name)
            if proc is None:
                raise RuntimeError(f"Could not start service {name!r}")
            return proc

    def start_all(self) -> dict[str, subprocess.Popen]:
        if self._configuration is None:
            raise RuntimeError("RuntimeManager must be configured before managing services")
        started: dict[str, subprocess.Popen] = {}
        with self._lifecycle_lock:
            with self._state_lock:
                if self._shutdown_complete:
                    raise RuntimeError("RuntimeManager has shut down")
                if self._stop_requested:
                    raise RuntimeError("Stop All is in progress")
                self._desired_running = True
                self._intentionally_stopped.clear()
            for name in self._services:
                proc = self._ensure_service_started(name)
                if proc is not None:
                    started[name] = proc
        return started

    def _stop_process_under_lock(self, name: str) -> None:
        with self._state_lock:
            proc = self._processes[name]
        if proc is not None:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            else:
                proc.wait()
            with self._state_lock:
                if self._processes.get(name) is proc:
                    self._processes[name] = None

    def _stop_service_locked(self, name: str) -> None:
        with self._service_locks[name]:
            self._stop_process_under_lock(name)

    def stop_service(self, name: str) -> None:
        self._require_service(name)
        with self._lifecycle_lock:
            with self._service_locks[name]:
                with self._recovery_condition:
                    self._intentionally_stopped.add(name)
                    state = self._recovery_state[name]
                    state["consecutive_high_samples"] = 0
                    state["recovering"] = False
                    while self._active_recovery_requests[name] > 0:
                        self._recovery_condition.wait()
                self._stop_process_under_lock(name)

    def stop_all(self) -> None:
        if self._configuration is None:
            return
        with self._recovery_condition:
            self._stop_requested = True
            self._desired_running = False
            self._intentionally_stopped.update(self._services)
            for state in self._recovery_state.values():
                state["consecutive_high_samples"] = 0
                state["recovering"] = False

        with self._lifecycle_lock:
            with self._recovery_condition:
                self._stop_requested = True
                self._desired_running = False
                self._intentionally_stopped.update(self._services)
                for state in self._recovery_state.values():
                    state["consecutive_high_samples"] = 0
                    state["recovering"] = False
                while any(self._active_recovery_requests.values()):
                    self._recovery_condition.wait()
            for name in self._services:
                self._stop_service_locked(name)
            with self._state_lock:
                self._stop_requested = False

    def restart_service(self, name: str) -> Optional[subprocess.Popen]:
        self._require_service(name)
        with self._lifecycle_lock:
            with self._service_locks[name]:
                with self._state_lock:
                    if (
                        not self._desired_running
                        or self._stop_requested
                        or name in self._intentionally_stopped
                        or self._shutdown_complete
                    ):
                        return None
                    proc = self._processes[name]
                    if proc is not None and proc.poll() is None:
                        return proc
                if proc is not None:
                    proc.wait()
                return self._spawn_locked(name)

    def get_process(self, name: str) -> Optional[subprocess.Popen]:
        self._require_service(name)
        with self._state_lock:
            return self._processes[name]

    def is_process_alive(self, name: str) -> bool:
        proc = self.get_process(name)
        return proc is not None and proc.poll() is None

    @property
    def desired_running(self) -> bool:
        with self._state_lock:
            return self._desired_running

    def set_auto_heal_enabled(self, enabled: bool) -> None:
        with self._state_lock:
            self._auto_heal_enabled = bool(enabled)

    @property
    def auto_heal_enabled(self) -> bool:
        with self._state_lock:
            return self._auto_heal_enabled

    def claim_monitoring_interval(
        self,
        name: str,
        interval_seconds: float = 2.0,
        now: Optional[float] = None,
    ) -> bool:
        self._require_service(name)
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")

        sample_time = time.monotonic() if now is None else now
        with self._state_lock:
            previous = self._last_monitoring_sample_at[name]
            if previous is not None and sample_time - previous < interval_seconds:
                return False
            self._last_monitoring_sample_at[name] = sample_time
            return True

    def recovery_state(self, name: str) -> dict[str, Any]:
        self._require_service(name)
        with self._state_lock:
            return dict(self._recovery_state[name])

    def increment_high_latency_samples(self, name: str, maximum: int) -> int:
        self._require_service(name)
        if maximum < 1:
            raise ValueError("maximum must be at least 1")
        with self._state_lock:
            state = self._recovery_state[name]
            state["consecutive_high_samples"] = min(
                state["consecutive_high_samples"] + 1,
                maximum,
            )
            return state["consecutive_high_samples"]

    def reset_high_latency_samples(self, name: str) -> None:
        self._require_service(name)
        with self._state_lock:
            self._recovery_state[name]["consecutive_high_samples"] = 0

    def try_begin_recovery(self, name: str) -> bool:
        self._require_service(name)
        with self._state_lock:
            state = self._recovery_state[name]
            if (
                not self._desired_running
                or self._stop_requested
                or name in self._intentionally_stopped
                or self._shutdown_complete
                or state["recovering"]
            ):
                return False
            state["recovering"] = True
            return True

    def run_recovery_request(
        self,
        name: str,
        request: Callable[[], _RecoveryResult],
    ) -> tuple[bool, Optional[_RecoveryResult]]:
        """Run one automatic recovery request unless Stop All has begun.

        Callers must route every automatic service-mode request through this
        method so Stop All can reject later requests and drain active ones.
        """
        self._require_service(name)
        with self._recovery_condition:
            state = self._recovery_state[name]
            if (
                not self._desired_running
                or self._stop_requested
                or name in self._intentionally_stopped
                or self._shutdown_complete
                or not state["recovering"]
            ):
                return False, None
            self._active_recovery_requests[name] += 1

        try:
            return True, request()
        finally:
            with self._recovery_condition:
                self._active_recovery_requests[name] -= 1
                self._recovery_condition.notify_all()

    def finish_recovery(
        self,
        name: str,
        succeeded: bool,
        failure_cooldown_seconds: float = 0.0,
    ) -> dict[str, Any]:
        self._require_service(name)
        if failure_cooldown_seconds < 0:
            raise ValueError("failure_cooldown_seconds cannot be negative")
        with self._state_lock:
            state = self._recovery_state[name]
            state["consecutive_high_samples"] = 0
            state["cooldown_until"] = (
                0.0
                if succeeded
                else time.monotonic() + failure_cooldown_seconds
            )
            state["recovering"] = False
            return dict(state)

    def abort_recovery(self, name: str) -> None:
        self._require_service(name)
        with self._state_lock:
            self._recovery_state[name]["recovering"] = False

    def update_active_anomalies(
        self,
        name: str,
        reasons: list[str] | tuple[str, ...],
    ) -> tuple[list[str], bool]:
        self._require_service(name)
        current = tuple(reasons)
        with self._state_lock:
            previous = self._active_anomalies[name]
            new_reasons = [reason for reason in current if reason not in previous]
            cleared = bool(previous) and not current
            self._active_anomalies[name] = current
            return new_reasons, cleared

    def record_event(
        self,
        message: str,
        level: str = "INFO",
        details: Optional[Mapping[str, Any]] = None,
    ) -> dict[str, Any]:
        timestamp = datetime.now().astimezone()
        event: dict[str, Any] = {
            "time": timestamp.strftime("%H:%M:%S"),
            "level": level,
            "event": message,
        }
        if details is not None:
            event.update(details)
            event["timestamp"] = timestamp.isoformat(timespec="milliseconds")
        with self._state_lock:
            self._events.appendleft(event)
            return dict(event)

    def event_history(self, limit: Optional[int] = None) -> list[dict[str, Any]]:
        if limit is not None and limit < 0:
            raise ValueError("limit cannot be negative")
        with self._state_lock:
            events = list(self._events)
            if limit is not None:
                events = events[:limit]
            return [dict(event) for event in events]

    def shutdown(self) -> None:
        with self._lifecycle_lock:
            with self._state_lock:
                if self._shutdown_complete:
                    return
                self._desired_running = False
            self.stop_all()
            with self._state_lock:
                self._shutdown_complete = True


@st.cache_resource
def get_runtime_manager() -> RuntimeManager:
    """Return one manager shared by all sessions in this Streamlit process."""
    return RuntimeManager()
