import signal
import threading
from pathlib import Path

from streamlit.web import bootstrap

from runtime_manager import get_runtime_manager


APP_PATH = Path(__file__).resolve().with_name("app.py")
_shutdown_lock = threading.Lock()
_shutdown_complete = False


def _shutdown_once() -> None:
    global _shutdown_complete

    with _shutdown_lock:
        if _shutdown_complete:
            return
        get_runtime_manager().shutdown()
        _shutdown_complete = True


def _handle_termination(signum: int, _: object) -> None:
    for handled_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(handled_signal, signal.SIG_IGN)
    _shutdown_once()
    raise SystemExit(128 + signum)


def main() -> None:
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError("launcher.main() must run on the main thread")

    signal.signal(signal.SIGTERM, _handle_termination)
    signal.signal(signal.SIGINT, _handle_termination)

    try:
        bootstrap.run(str(APP_PATH), False, [], {})
    finally:
        # Streamlit installs its own handlers after its server starts.
        _shutdown_once()


if __name__ == "__main__":
    main()
