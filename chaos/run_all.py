"""`make chaos`: run every chaos script in turn and exit non-zero if any fails."""

import asyncio
import sys
import time

from chaos import provider_429, provider_down, redis_blip, worker_kill

SCRIPTS = [
    ("provider down", provider_down.run),
    ("provider 429", provider_429.run),
    ("Redis blip", redis_blip.run),
    ("worker killed", worker_kill.run),
]


async def main() -> int:
    outcomes = []
    for name, run in SCRIPTS:
        started = time.monotonic()
        try:
            ok = await run()
        except Exception as exc:  # a crash in a script is a failure, not a stop
            print(f"RESULT: FAIL (script error: {exc!r})")
            ok = False
        outcomes.append((name, ok, time.monotonic() - started))

    print("\n=== Chaos summary ===")
    for name, ok, seconds in outcomes:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}  ({seconds:.0f} s)")
    return 0 if all(ok for _, ok, _ in outcomes) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
