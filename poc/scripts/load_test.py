import argparse
import concurrent.futures
import statistics
import time
from urllib import request as urllib_request
import json


def create_order(base_url: str, index: int):
    payload = json.dumps({
        "product_id": "sku-1" if index % 2 == 0 else "sku-2",
        "quantity": 1,
        "amount": 99.0 + (index % 5)
    }).encode("utf-8")
    req = urllib_request.Request(
        f"{base_url}/orders",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    start = time.perf_counter()
    with urllib_request.urlopen(req, timeout=10) as resp:
        body = resp.read().decode("utf-8")
    elapsed_ms = (time.perf_counter() - start) * 1000
    return elapsed_ms, body


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--requests", type=int, default=20)
    parser.add_argument("--concurrency", type=int, default=5)
    args = parser.parse_args()

    latencies = []
    failures = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        futures = [executor.submit(create_order, args.base_url, i) for i in range(args.requests)]
        for future in concurrent.futures.as_completed(futures):
            try:
                latency, _ = future.result()
                latencies.append(latency)
            except Exception:
                failures += 1

    if latencies:
        print(f"requests={args.requests}")
        print(f"failures={failures}")
        print(f"avg_ms={statistics.mean(latencies):.2f}")
        print(f"p95_ms={sorted(latencies)[int(len(latencies) * 0.95) - 1]:.2f}")
        print(f"max_ms={max(latencies):.2f}")
    else:
        print("No successful requests")


if __name__ == "__main__":
    main()
