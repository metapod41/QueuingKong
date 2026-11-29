"""Start the gateway and all backend services as separate processes.

A development convenience: each application still runs as its own process
with its own port, exactly as it would when started by hand. Ctrl+C stops
them all, and if any one exits the others are stopped too, so a crash is never
hidden behind still-running siblings.

Usage (from the project root, with the virtual environment active):
    python scripts/run_all.py
"""

import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

APPLICATIONS = (
    "gateway.main",
    "services.user_service.main",
    "services.product_service.main",
    "services.notification_service.main",
)


def stop_all(processes: list[subprocess.Popen[bytes]]) -> None:
    for process in processes:
        if process.poll() is None:
            process.terminate()
    for process in processes:
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


def main() -> int:
    processes = [
        subprocess.Popen([sys.executable, "-m", module], cwd=PROJECT_ROOT) for module in APPLICATIONS
    ]
    try:
        while True:
            for module, process in zip(APPLICATIONS, processes, strict=True):
                if process.poll() is not None:
                    print(f"[run_all] {module} exited with code {process.returncode}; stopping the rest.")
                    return process.returncode or 1
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("[run_all] Stopping all applications...")
        return 0
    finally:
        stop_all(processes)


if __name__ == "__main__":
    sys.exit(main())
