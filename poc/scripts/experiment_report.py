import argparse
import concurrent.futures
import json
import statistics
import time
from datetime import datetime, timezone
from urllib import request as urllib_request


def percentile(values, p):
    if not values:
        return 0.0
    if len(values) == 1:
        return float(values[0])
    rank = (p / 100.0) * (len(values) - 1)
    low = int(rank)
    high = min(low + 1, len(values) - 1)
    weight = rank - low
    return float(values[low] + (values[high] - values[low]) * weight)


def create_order(base_url: str, index: int):
    payload = json.dumps(
        {
            "product_id": "sku-1" if index % 2 == 0 else "sku-2",
            "quantity": 1,
            "amount": 99.0 + (index % 5),
        }
    ).encode("utf-8")

    req = urllib_request.Request(
        f"{base_url}/orders",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    start = time.perf_counter()
    with urllib_request.urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
    elapsed_ms = (time.perf_counter() - start) * 1000

    data = json.loads(body)
    return elapsed_ms, data.get("order_id")


def fetch_orders(base_url: str):
    req = urllib_request.Request(f"{base_url}/orders", method="GET")
    with urllib_request.urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
    return json.loads(body)


def main():
    parser = argparse.ArgumentParser(description="Run a reproducible PoC experiment and print report-friendly output")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--settle-seconds", type=float, default=20.0)
    args = parser.parse_args()

    latencies = []
    failures = 0
    accepted_order_ids = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        futures = [executor.submit(create_order, args.base_url, i) for i in range(args.requests)]
        for future in concurrent.futures.as_completed(futures):
            try:
                latency_ms, order_id = future.result()
                latencies.append(latency_ms)
                if order_id:
                    accepted_order_ids.append(order_id)
            except Exception:
                failures += 1

    latencies_sorted = sorted(latencies)
    accepted_unique_ids = sorted(set(accepted_order_ids))

    time.sleep(max(args.settle_seconds, 0))
    orders = fetch_orders(args.base_url)

    orders_by_id = {order.get("order_id"): order for order in orders if order.get("order_id")}
    current_run_orders = [orders_by_id[order_id] for order_id in accepted_unique_ids if order_id in orders_by_id]
    missing_current_run = len(accepted_unique_ids) - len(current_run_orders)

    status_counts = {}
    for order in current_run_orders:
        status = order.get("status", "UNKNOWN")
        status_counts[status] = status_counts.get(status, 0) + 1

    generated_at = datetime.now(timezone.utc).isoformat()

    print(f"generated_at_utc={generated_at}")
    print(f"requests_sent={args.requests}")
    print(f"requests_failed={failures}")
    print(f"orders_accepted={len(accepted_unique_ids)}")
    print(f"current_run_orders_found={len(current_run_orders)}")
    print(f"current_run_orders_missing={missing_current_run}")
    print(f"latency_avg_ms={statistics.mean(latencies_sorted) if latencies_sorted else 0:.2f}")
    print(f"latency_p50_ms={percentile(latencies_sorted, 50):.2f}")
    print(f"latency_p95_ms={percentile(latencies_sorted, 95):.2f}")
    print(f"latency_max_ms={max(latencies_sorted) if latencies_sorted else 0:.2f}")
    print(f"status_counts_json={json.dumps(status_counts, sort_keys=True)}")

    print("\nMarkdown summary:\n")
    print("| Metric | Value |")
    print("|---|---:|")
    print(f"| Requests sent | {args.requests} |")
    print(f"| Request failures | {failures} |")
    print(f"| Orders accepted | {len(accepted_unique_ids)} |")
    print(f"| Current-run orders found | {len(current_run_orders)} |")
    print(f"| Current-run orders missing | {missing_current_run} |")
    print(f"| Avg latency (ms) | {statistics.mean(latencies_sorted) if latencies_sorted else 0:.2f} |")
    print(f"| P50 latency (ms) | {percentile(latencies_sorted, 50):.2f} |")
    print(f"| P95 latency (ms) | {percentile(latencies_sorted, 95):.2f} |")
    print(f"| Max latency (ms) | {max(latencies_sorted) if latencies_sorted else 0:.2f} |")
    print(f"| Status counts | `{json.dumps(status_counts, sort_keys=True)}` |")


if __name__ == "__main__":
    main()
