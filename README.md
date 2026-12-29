# Task Queue Engine

A standalone, in-memory job processing engine built in Go using only the standard library. It features a thread-safe priority queue, worker pool with exponential backoff retries, TTL result storage, and an HTTP API for submitting jobs and tracking metrics.