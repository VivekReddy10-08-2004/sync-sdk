"""Explore a reconnection storm against the SDK's admission and retry helpers.

Every client reconnects at once and pushes its backlog. Requests pass through
the real ``SyncGateway`` admission (global and per-tenant permits, overload
hints) and the real client ``retry_delay``. Modelled, not measured: the
network (none), database service time (a fixed sleep), and per-tenant write
serialization (one lock per tenant, like partition locks). Time is scaled:
one simulated second is ``--scale`` real seconds. Results show how the
mechanisms interact, not production latency. Real sleeps make results sensitive
to the runner and ``--scale``; do not use this model for release decisions.
"""

import argparse
import asyncio
import json
import math
import random
import statistics
from collections.abc import Callable

from sync_sdk import SyncGateway
from sync_sdk.client import retry_delay
from sync_sdk.ports import RetryableError

Delay = Callable[[int, float, Callable[[], float]], float]


def pre_phase1_delay(attempts: int, hint: float, jitter: Callable[[], float]) -> float:
    # Copied from the client before hint jitter, as the baseline to beat.
    ceiling = min(60, 2 ** min(attempts, 30))
    return max(min(hint, 3600), ceiling * (0.5 + 0.5 * jitter()))


def sdk_delay(attempts: int, hint: float, jitter: Callable[[], float]) -> float:
    return retry_delay(
        attempts,
        hint,
        backoff_base=1,
        backoff_cap=60,
        max_retry_after=3600,
        jitter=jitter,
    )[0]


VARIANTS: dict[str, tuple[Delay, dict]] = {
    "baseline": (pre_phase1_delay, {"overload_retry_after": (1, 1)}),
    "phase1": (sdk_delay, {}),
    "phase1+tenant": (sdk_delay, {"max_tenant_concurrency": 2}),
}


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


async def run(variant: str, seed: int, args) -> dict[str, float]:
    delay, options = VARIANTS[variant]
    gateway = SyncGateway(
        None,  # type: ignore[arg-type]  # admission never touches the store
        None,  # type: ignore[arg-type]
        max_concurrency=args.max_concurrency,
        admission_timeout=args.admission_timeout * args.scale,
        rng=random.Random(seed).random,
        **options,
    )
    hot = int(args.clients * args.hot_share)
    tenants = ["hot"] * hot + [f"small-{i}" for i in range(args.clients - hot)]
    locks = {tenant: asyncio.Lock() for tenant in tenants}
    loop = asyncio.get_running_loop()
    attempts = rejections = in_flight = peak = 0
    drain: dict[int, float] = {}

    async def client(index: int, tenant: str) -> None:
        nonlocal attempts, rejections, in_flight, peak
        jitter = random.Random(seed * 100_003 + index).random
        await asyncio.sleep(jitter() * args.arrival_spread * args.scale)
        started, done, failures = loop.time(), 0, 0
        while done < args.requests:
            attempts += 1
            try:
                async with gateway._admit(tenant):
                    in_flight += 1
                    peak = max(peak, in_flight)
                    try:
                        async with locks[tenant]:
                            await asyncio.sleep(args.service * args.scale)
                    finally:
                        in_flight -= 1
                done += 1
            except RetryableError as error:
                rejections += 1
                hint = math.ceil(error.retry_after)  # HTTP sends whole seconds
                wait = delay(failures, hint, jitter)
                failures += 1
                await asyncio.sleep(wait * args.scale)
        drain[index] = (loop.time() - started) / args.scale

    started = loop.time()
    await asyncio.gather(*(client(i, t) for i, t in enumerate(tenants)))
    elapsed = (loop.time() - started) / args.scale
    completed = args.clients * args.requests
    if (
        len(drain) != args.clients
        or attempts - rejections != completed
        or peak > args.max_concurrency
    ):
        raise RuntimeError(
            "Reconnection simulation violated its completion or admission invariant"
        )
    small = [drain[i] for i, t in enumerate(tenants) if t != "hot"]
    return {
        "attempts_per_request": attempts / completed,
        "overload_fraction": rejections / attempts,
        "goodput_per_s": completed / elapsed,
        "p50_drain_s": percentile(list(drain.values()), 0.5),
        "p95_drain_s": percentile(list(drain.values()), 0.95),
        "p99_drain_s": percentile(list(drain.values()), 0.99),
        "small_tenant_p95_drain_s": percentile(small, 0.95) if small else 0.0,
        "peak_in_flight": peak,
        "completed_requests": completed,
        "rejected_attempts": rejections,
    }


def summarize(runs: list[dict[str, float]]) -> dict[str, list[float]]:
    """Per metric: [mean, min, max] across seeds."""
    return {
        name: [
            round(statistics.fmean(r[name] for r in runs), 3),
            round(min(r[name] for r in runs), 3),
            round(max(r[name] for r in runs), 3),
        ]
        for name in runs[0]
    }


async def main(args) -> None:
    results: dict[str, dict] = {}
    raw: dict[str, dict] = {}
    for scenario, spread in (("storm", 0.0), ("steady", args.steady_spread)):
        args.arrival_spread = spread
        results[scenario], raw[scenario] = {}, {}
        for variant in VARIANTS:
            runs = [await run(variant, seed, args) for seed in range(args.seeds)]
            results[scenario][variant] = summarize(runs)
            raw[scenario][variant] = [
                {"seed": seed, **run_result} for seed, run_result in enumerate(runs)
            ]
    results["parameters"] = {
        k: v for k, v in vars(args).items() if k != "arrival_spread"
    }
    results["raw_runs"] = raw
    results["correctness"] = {"passed": True}
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--clients", type=int, default=100)
    parser.add_argument("--requests", type=int, default=5, help="batches per client")
    parser.add_argument(
        "--hot-share", type=float, default=0.6, help="clients in one tenant"
    )
    parser.add_argument("--max-concurrency", type=int, default=8)
    parser.add_argument(
        "--admission-timeout", type=float, default=1.0, help="simulated s"
    )
    parser.add_argument(
        "--service", type=float, default=0.05, help="simulated s per batch"
    )
    parser.add_argument("--steady-spread", type=float, default=60.0, help="simulated s")
    parser.add_argument(
        "--scale", type=float, default=0.02, help="real s per simulated s"
    )
    parser.add_argument("--seeds", type=int, default=5)
    args = parser.parse_args()
    if not (
        args.clients > 0
        and args.requests > 0
        and args.seeds > 0
        and args.scale > 0
        and args.max_concurrency > 0
        and 0 <= args.hot_share <= 1
    ):
        parser.error(
            "Use positive workload counts and scale, and hot-share between zero and one"
        )
    asyncio.run(main(args))
