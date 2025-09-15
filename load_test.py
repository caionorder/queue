#!/usr/bin/env python3
"""
Load Testing Script for Queue Service

This script simulates high load on the queue service to test:
- Throughput capacity
- Latency under load
- Error rates
- Resource utilization
- Bottleneck identification
"""

import asyncio
import aiohttp
import argparse
import json
import time
import statistics
from datetime import datetime, timezone
from typing import List, Dict, Any
from dataclasses import dataclass, asdict
import random
import sys
from concurrent.futures import ThreadPoolExecutor
import threading


@dataclass
class TestResult:
    """Test result data class"""
    request_id: str
    start_time: float
    end_time: float
    duration: float
    status_code: int
    success: bool
    error_message: str = None
    message_id: str = None


@dataclass
class LoadTestReport:
    """Load test report data class"""
    total_requests: int
    successful_requests: int
    failed_requests: int
    total_duration: float
    requests_per_second: float
    average_latency: float
    median_latency: float
    p95_latency: float
    p99_latency: float
    min_latency: float
    max_latency: float
    error_rate: float
    errors_by_type: Dict[str, int]
    timestamp: str


class LoadTester:
    """Load testing class for queue service"""

    def __init__(
        self,
        api_url: str,
        api_key: str,
        num_messages: int,
        num_workers: int,
        test_duration: int = None
    ):
        self.api_url = api_url
        self.api_key = api_key
        self.num_messages = num_messages
        self.num_workers = num_workers
        self.test_duration = test_duration
        self.results: List[TestResult] = []
        self.lock = threading.Lock()
        self.start_time = None
        self.end_time = None

    def generate_message(self, index: int) -> Dict[str, Any]:
        """Generate test message"""
        message_types = [
            {
                "recipient_id": f"test_user_{index}",
                "message": {
                    "text": f"Load test message {index} - {datetime.now(timezone.utc).isoformat()}"
                }
            },
            {
                "recipient_id": f"test_user_{index}",
                "message": {
                    "text": f"Interactive message {index}",
                    "quick_replies": [
                        {"content_type": "text", "title": "Yes", "payload": "YES"},
                        {"content_type": "text", "title": "No", "payload": "NO"}
                    ]
                }
            },
            {
                "recipient_id": f"test_user_{index}",
                "message": {
                    "attachment": {
                        "type": "template",
                        "payload": {
                            "template_type": "button",
                            "text": f"Button template {index}",
                            "buttons": [
                                {"type": "postback", "title": "Click Me", "payload": "CLICK"}
                            ]
                        }
                    }
                }
            }
        ]

        return random.choice(message_types)

    async def send_message(self, session: aiohttp.ClientSession, index: int) -> TestResult:
        """Send a single message"""
        request_id = f"load_test_{index}_{int(time.time() * 1000)}"
        message = self.generate_message(index)

        headers = {
            "Content-Type": "application/json",
            "X-API-Key": self.api_key,
            "X-Request-ID": request_id
        }

        start_time = time.time()

        try:
            async with session.post(
                f"{self.api_url}/messages/send",
                json=message,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=30)
            ) as response:
                end_time = time.time()
                duration = end_time - start_time

                response_data = await response.json()

                return TestResult(
                    request_id=request_id,
                    start_time=start_time,
                    end_time=end_time,
                    duration=duration,
                    status_code=response.status,
                    success=response.status == 202,
                    message_id=response_data.get("message_id")
                )

        except asyncio.TimeoutError:
            end_time = time.time()
            return TestResult(
                request_id=request_id,
                start_time=start_time,
                end_time=end_time,
                duration=end_time - start_time,
                status_code=0,
                success=False,
                error_message="Request timeout"
            )

        except Exception as e:
            end_time = time.time()
            return TestResult(
                request_id=request_id,
                start_time=start_time,
                end_time=end_time,
                duration=end_time - start_time,
                status_code=0,
                success=False,
                error_message=str(e)
            )

    async def worker(self, session: aiohttp.ClientSession, worker_id: int):
        """Worker coroutine"""
        messages_sent = 0

        if self.test_duration:
            # Time-based test
            end_time = time.time() + self.test_duration
            index = worker_id * 1000  # Start index for this worker

            while time.time() < end_time:
                result = await self.send_message(session, index)
                with self.lock:
                    self.results.append(result)
                messages_sent += 1
                index += 1

                # Small delay to prevent overwhelming
                await asyncio.sleep(0.01)

        else:
            # Count-based test
            messages_per_worker = self.num_messages // self.num_workers
            start_index = worker_id * messages_per_worker

            for i in range(messages_per_worker):
                index = start_index + i
                result = await self.send_message(session, index)
                with self.lock:
                    self.results.append(result)
                messages_sent += 1

                # Progress indicator
                if messages_sent % 10 == 0:
                    print(f"Worker {worker_id}: Sent {messages_sent} messages")

        return messages_sent

    async def run_load_test(self):
        """Run the load test"""
        print(f"Starting load test with {self.num_workers} workers")
        print(f"Target: {self.num_messages} messages" if not self.test_duration
              else f"Duration: {self.test_duration} seconds")

        self.start_time = time.time()

        async with aiohttp.ClientSession() as session:
            # Create worker tasks
            tasks = [
                self.worker(session, worker_id)
                for worker_id in range(self.num_workers)
            ]

            # Run workers concurrently
            messages_per_worker = await asyncio.gather(*tasks)

        self.end_time = time.time()

        total_messages = sum(messages_per_worker)
        print(f"\nLoad test completed: {total_messages} messages sent")

        return self.generate_report()

    def generate_report(self) -> LoadTestReport:
        """Generate test report"""
        if not self.results:
            raise ValueError("No test results available")

        # Calculate metrics
        successful = [r for r in self.results if r.success]
        failed = [r for r in self.results if not r.success]

        latencies = [r.duration for r in successful] if successful else [0]
        latencies.sort()

        total_duration = self.end_time - self.start_time

        # Error analysis
        errors_by_type = {}
        for result in failed:
            error_type = result.error_message or f"HTTP_{result.status_code}"
            errors_by_type[error_type] = errors_by_type.get(error_type, 0) + 1

        report = LoadTestReport(
            total_requests=len(self.results),
            successful_requests=len(successful),
            failed_requests=len(failed),
            total_duration=total_duration,
            requests_per_second=len(self.results) / total_duration if total_duration > 0 else 0,
            average_latency=statistics.mean(latencies) if latencies else 0,
            median_latency=statistics.median(latencies) if latencies else 0,
            p95_latency=latencies[int(len(latencies) * 0.95)] if latencies else 0,
            p99_latency=latencies[int(len(latencies) * 0.99)] if latencies else 0,
            min_latency=min(latencies) if latencies else 0,
            max_latency=max(latencies) if latencies else 0,
            error_rate=len(failed) / len(self.results) if self.results else 0,
            errors_by_type=errors_by_type,
            timestamp=datetime.now(timezone.utc).isoformat()
        )

        return report

    def print_report(self, report: LoadTestReport):
        """Print formatted report"""
        print("\n" + "=" * 60)
        print("LOAD TEST REPORT")
        print("=" * 60)
        print(f"Timestamp: {report.timestamp}")
        print(f"Total Duration: {report.total_duration:.2f} seconds")
        print(f"\nREQUEST STATISTICS:")
        print(f"  Total Requests: {report.total_requests}")
        print(f"  Successful: {report.successful_requests}")
        print(f"  Failed: {report.failed_requests}")
        print(f"  Error Rate: {report.error_rate:.2%}")
        print(f"  Requests/Second: {report.requests_per_second:.2f}")

        print(f"\nLATENCY STATISTICS (seconds):")
        print(f"  Average: {report.average_latency:.3f}")
        print(f"  Median: {report.median_latency:.3f}")
        print(f"  95th Percentile: {report.p95_latency:.3f}")
        print(f"  99th Percentile: {report.p99_latency:.3f}")
        print(f"  Min: {report.min_latency:.3f}")
        print(f"  Max: {report.max_latency:.3f}")

        if report.errors_by_type:
            print(f"\nERROR BREAKDOWN:")
            for error_type, count in report.errors_by_type.items():
                print(f"  {error_type}: {count}")

        print("=" * 60)

    def save_report(self, report: LoadTestReport, output_file: str):
        """Save report to file"""
        report_dict = asdict(report)

        # Add detailed results
        report_dict["detailed_results"] = [
            {
                "request_id": r.request_id,
                "duration": r.duration,
                "status_code": r.status_code,
                "success": r.success,
                "error": r.error_message
            }
            for r in self.results[:100]  # Limit to first 100 for file size
        ]

        with open(output_file, 'w') as f:
            json.dump(report_dict, f, indent=2)

        print(f"\nDetailed report saved to: {output_file}")


async def run_stress_test(api_url: str, api_key: str):
    """Run stress test with increasing load"""
    print("\nRunning stress test with increasing load...")

    loads = [10, 50, 100, 200, 500, 1000]
    results = []

    for load in loads:
        print(f"\nTesting with {load} concurrent messages...")
        tester = LoadTester(
            api_url=api_url,
            api_key=api_key,
            num_messages=load,
            num_workers=min(load, 50),  # Cap workers at 50
            test_duration=None
        )

        report = await tester.run_load_test()
        results.append({
            "load": load,
            "rps": report.requests_per_second,
            "avg_latency": report.average_latency,
            "error_rate": report.error_rate
        })

        # Brief pause between tests
        await asyncio.sleep(5)

    # Print stress test results
    print("\n" + "=" * 60)
    print("STRESS TEST RESULTS")
    print("=" * 60)
    print(f"{'Load':<10} {'RPS':<10} {'Avg Latency':<15} {'Error Rate':<10}")
    print("-" * 60)
    for r in results:
        print(f"{r['load']:<10} {r['rps']:<10.2f} {r['avg_latency']:<15.3f} {r['error_rate']:<10.2%}")

    return results


def main():
    """Main function"""
    parser = argparse.ArgumentParser(description="Load test the queue service")
    parser.add_argument(
        "--url",
        default="http://localhost:8000/api/v1",
        help="API base URL"
    )
    parser.add_argument(
        "--key",
        default="test_api_key",
        help="API key"
    )
    parser.add_argument(
        "--messages",
        type=int,
        default=1000,
        help="Number of messages to send"
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=10,
        help="Number of concurrent workers"
    )
    parser.add_argument(
        "--duration",
        type=int,
        help="Test duration in seconds (overrides --messages)"
    )
    parser.add_argument(
        "--output",
        default="load_test_results.json",
        help="Output file for results"
    )
    parser.add_argument(
        "--stress",
        action="store_true",
        help="Run stress test with increasing load"
    )

    args = parser.parse_args()

    # Run appropriate test
    if args.stress:
        asyncio.run(run_stress_test(args.url, args.key))
    else:
        tester = LoadTester(
            api_url=args.url,
            api_key=args.key,
            num_messages=args.messages,
            num_workers=args.workers,
            test_duration=args.duration
        )

        report = asyncio.run(tester.run_load_test())
        tester.print_report(report)
        tester.save_report(report, args.output)


if __name__ == "__main__":
    main()