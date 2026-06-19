"""shutdown.py — graceful, two-stage Ctrl-C with an asymmetric drain (ADR-0006).

At Ctrl-C three things must stop in the right order: the asyncio conductor
(in-flight enrichment coroutines), the process pool (workers mid-pair-count), and
the checkpoint (a final atomic snapshot). They have OPPOSITE drain economics:

  * enrichment  — long but cheap to abandon: CANCEL it, resume refetches.
  * count shards — short but their run_in_executor futures CANNOT be cooperatively
                   cancelled, and dying mid-write risks corruption: LET THEM FINISH.

So the drain is asymmetric, not "cancel everything." Mandatory mechanics:

  * Workers ignore SIGINT (SIG_IGN in the pool initializer) so Ctrl-C hits only the
    parent; the parent orchestrates the stop. Workers never die mid-write.
  * Windows fallback: loop.add_signal_handler raises NotImplementedError on Windows,
    so we install signal.signal(SIGINT, handler) and hop to the loop thread-safely.

Exit codes carry meaning: 0 = finished, 130 = interrupted-but-resumable (SIGINT),
non-zero = strict-abort (ADR-0002) or second-Ctrl-C hard abort.
"""

from __future__ import annotations

import asyncio
import signal

EXIT_OK = 0
EXIT_INTERRUPTED = 130      # first Ctrl-C, drained cleanly, resumable
EXIT_HARD_ABORT = 1         # second Ctrl-C, escalated


def worker_ignores_sigint() -> None:
    """ProcessPool initializer: make workers ignore Ctrl-C so only the parent
    receives it. Pass as ProcessPoolExecutor(initializer=worker_ignores_sigint)."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)


def install_sigint(loop: asyncio.AbstractEventLoop,
                   shutdown: asyncio.Event, state: dict) -> str:
    """Install a two-stage SIGINT handler. First press sets `shutdown` (graceful);
    second press sets state['hard'] (escalate). Returns the install method used."""

    def first_then_hard() -> None:
        if not shutdown.is_set():
            shutdown.set()                       # 1st Ctrl-C → graceful drain
        else:
            state["hard"] = True                 # 2nd Ctrl-C → hard abort

    # POSIX path (kept for portability); raises NotImplementedError on Windows.
    try:
        loop.add_signal_handler(signal.SIGINT, first_then_hard)
        return "loop.add_signal_handler"
    except NotImplementedError:
        # Windows fallback: a C-level signal handler that hops to the loop thread.
        def handler(signum, frame):
            loop.call_soon_threadsafe(first_then_hard)
        signal.signal(signal.SIGINT, handler)
        return "signal.signal (Windows fallback)"
