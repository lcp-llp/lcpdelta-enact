"""Compare production Enact token acquisition with and without Main API failover."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import logging
import os
from time import monotonic, sleep

import httpx
from tenacity import RetryError

from lcp_delta.common.constants import MAIN_BASE_URL
from lcp_delta.common.credentials_holder import CredentialsHolder
from lcp_delta.common.http.retry_policies import DEFAULT_RETRY_POLICY


@DEFAULT_RETRY_POLICY
def front_door_token(username, api_key):
    with httpx.Client(verify=True) as client:
        return client.post(
            f"{MAIN_BASE_URL}/auth/token",
            headers={"Content-Type": "application/json", "cache-control": "no-cache"},
            json={"Username": username, "ApiKey": api_key},
        )


def measure(request_token):
    started = monotonic()
    try:
        outcome = "ok" if request_token().strip() else "empty token"
    except (httpx.HTTPError, RetryError) as error:
        if isinstance(error, RetryError):
            error = error.last_attempt.exception()
        outcome = (
            f"HTTP {error.response.status_code}"
            if isinstance(error, httpx.HTTPStatusError)
            else type(error).__name__
        )
    return outcome, monotonic() - started


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=int, default=60, help="Number of pairs. Use 0 to run until Ctrl+C.")
    parser.add_argument("--interval", type=int, default=10, help="Seconds to wait between pairs (minimum 5).")
    args = parser.parse_args()
    if args.pairs < 0 or args.interval < 5:
        parser.error("Use a non-negative --pairs value and an --interval of at least 5 seconds.")

    username = os.getenv("LCPDELTA_ENACT_USERNAME")
    api_key = os.getenv("LCPDELTA_ENACT_API_KEY")
    if not username or not api_key:
        parser.error("Set LCPDELTA_ENACT_USERNAME and LCPDELTA_ENACT_API_KEY before running.")
    if os.getenv("ENACT_ENV", "default") != "default":
        parser.error("The comparison requires the default production environment.")

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    patched_client = None

    def baseline():
        # The old client retried transport failures but stored any HTTP response as its token.
        return front_door_token(username, api_key).raise_for_status().text

    def with_failover():
        nonlocal patched_client
        if patched_client is None:
            patched_client = CredentialsHolder(username, api_key)
        else:
            patched_client.get_bearer_token()
        return patched_client.bearer_token

    probes = (("Front Door only", baseline), ("With failover", with_failover))
    outcomes = {name: Counter() for name, _ in probes}
    comparison = Counter()
    pair = 0
    try:
        while args.pairs == 0 or pair < args.pairs:
            pair += 1
            timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
            order = probes if pair % 2 else reversed(probes)
            results = {name: measure(probe) for name, probe in order}
            for name, (outcome, _) in results.items():
                outcomes[name][outcome] += 1
            before, after = (results[name][0] for name, _ in probes)
            comparison[(before == "ok", after == "ok")] += 1
            summary = " | ".join(f"{name}: {results[name][0]} ({results[name][1]:.2f}s)" for name, _ in probes)
            print(f"{timestamp}  pair {pair}  {summary}", flush=True)
            if before == after and before in {"HTTP 401", "HTTP 403"}:
                print("Both probes rejected authentication. Check the account and API key before rerunning.")
                break
            if args.pairs == 0 or pair < args.pairs:
                sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        completed = comparison.total()
        print(f"\nCompleted pairs: {completed}")
        for name, counts in outcomes.items():
            failed = completed - counts["ok"]
            breakdown = ", ".join(f"{status}: {count}" for status, count in sorted(counts.items()))
            print(f"{name}: {failed}/{completed} failed ({breakdown or 'no results'})")
        print(f"Pairs rescued by failover: {comparison[False, True]}")
        print(f"Pairs where only Front Door succeeded: {comparison[True, False]}")


if __name__ == "__main__":
    main()
