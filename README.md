# SwiftCache

A Swift 6 in-memory LRU cache with optional per-entry expiration and count and cost limits. The library uses only the Swift standard library.

## Installation

Add SwiftCache to your SwiftPM manifest. The package is in development and has no versioned release yet; the example tracks `main`.

```swift
// In Package.dependencies
.package(url: "https://github.com/yentheterrible/swift-cache.git", branch: "main")

// In your target's dependencies
.product(name: "SwiftCache", package: "swift-cache")
```

Use Swift 6 or later. The manifest declares macOS 13+, iOS 16+, tvOS 16+ and watchOS 9+. Linux and macOS are checked in CI; other Apple platforms are not yet tested.

## Usage

```swift
import SwiftCache

func example() async throws {
    let cache = try SwiftCache<String, String>(
        countLimit: 100, costLimit: 64_000, costOfValue: { $0.utf8.count }
    )
    let text = "hello"
    let stored = await cache.insert(text, forKey: "greeting", ttl: .seconds(30))
    guard stored else { return }

    _ = await cache.peek(forKey: "greeting")  // Leaves recency unchanged
    _ = await cache.value(forKey: "greeting") // Promotes a hit
    let results = await cache.values(forKeys: ["greeting", "missing"])
    print(results, await cache.statistics)
    await cache.removeValue(forKey: "greeting")
    await cache.removeAll()
}
```

Each cache is an actor. Keys must be `Hashable & Sendable` and values must be `Sendable`. Each operation runs without suspension once it enters the actor. Concurrent requests are serialized in actor execution order. Separate calls can interleave with other tasks, so a lookup followed by an insert is not atomic. Actor isolation covers cache state only. Keep key hashes and equality stable while stored.

For multiple reads, `values(forKeys:)` processes the input in order in one actor call. Each key gets its own TTL check, recency update on a hit, and statistics, including duplicates. Missing entries produce nil in their original positions. Keep batches small enough to avoid delaying other tasks.

## Limits and eviction

- Both limits default to `Int.max`. Negative limits throw `SwiftCache.InvalidLimit`. A zero count limit disables storage. A zero cost limit accepts only zero-cost entries.
- Cost defaults to one. Supply a fast, synchronous `costOfValue` closure to calculate it on insertion. An explicit `cost:` overrides the closure. Use consistent units. For example, UTF-8 length measures payload bytes, excluding allocator overhead. Swift cannot report the full retained size of arbitrary shared object graphs. Reinsert a value if its cost changes. Use a count limit to bound the number of zero-cost entries.
- Insertion returns `false` without changing the cache for disabled storage, negative cost, cost above the limit, or a nonpositive TTL. A rejected replacement preserves the prior entry and its recency.
- An accepted write removes any previous entry for that key, discards least recently used entries until both limits fit, and makes the new entry most recently used. Replacement resets the lifetime. Hits promote entries without renewing their lifetime.

## Expiration and statistics

A nil TTL means no expiration. A positive TTL expires when elapsed time reaches the TTL, measured with the monotonic `ContinuousClock`, including system sleep. The cache samples time once per insertion.

An indexed min-heap tracks deadlines independently of recency. Before an accepted write evicts anything, the cache removes every entry due at the sampled time. Reading `count`, `totalCost` or `statistics` also clears all due entries. Single-key reads and removals check just their target. An idle cache may retain expired objects until cleanup. Call `await cache.removeExpired()` to reclaim them explicitly. No background task runs.

Single and batched lookups record hits and misses. An expired lookup records both a miss and an expiration. Each discovered expiration counts once, even during `peek` or removal. Only live entries removed under capacity pressure count as evictions. `removeValue(forKey:)` returns the removed value if live. `removeAll()` skips expiration checks and preserves all counters. Counters saturate at `UInt64.max`.

## Complexity

A dictionary indexes entries and a doubly linked list tracks recency. Weak links prevent ownership cycles. With constant-time hashing and equality, the average costs are as follows.

| Operation | Cost |
| --- | --- |
| Lookup, peek or promotion of a live entry, or absent key | O(1) |
| Removal, including an expired lookup | O(1) without TTL, O(log(t + 1)) with TTL |
| Insert, including replacement and eviction | Amortized O(1 + k + h log(t + 2)) |
| Count, total cost, statistics or explicit cleanup | O(1 + e log(t + 2)) |
| Clear | O(n) |

Here n is the resident count, t the number with TTL, k all entries removed by an insert, h deadline additions and removals, and e expired entries reclaimed. A batch costs the sum of its lookups. Storage is O(n) plus retained container capacity, with one heap record per timed entry. Bounds exclude actor queueing, cost calculation and user-defined destruction costs.

## Verification and benchmarks

```sh
swift test
swift test -c release
swift build -c release
for run in 1 2 3 4 5; do .build/release/SwiftCacheBenchmarks; done
```

Tests use an injected clock without sleeps and a seeded array model for 5,000 operations. Clock tests use Swift's Synchronization module and require macOS 15+ on Mac. GitHub Actions builds and tests in debug and release on Linux and macOS.

Each benchmark process measures 100,000 operations per workload using integer keys and values. Insertion starts empty with room for all writes. The remaining workloads use a 4,096-entry limit. Lookup cycles through hits, eviction inserts distinct keys, and eight tasks share one cache for 75% hits and 25% replacements. Times include actor calls. The batched variant groups the same reads into threes. Only the final workload uses TTLs, inserting into an empty bounded cache with lifetimes of 3,600–3,630 seconds to exercise deadline maintenance under eviction. Concurrent time is wall time divided by total operations across tasks, so it measures aggregate throughput.

Recorded during the original cloud development run with Swift 6.0.3 (release), Debian 13 x86_64, Intel Xeon Platinum 8573C, two CPUs of quota and 8 GiB of memory. Results summarize five consecutive runs. Scheduling and hardware affect these measurements.

| Workload | Median ns/op | Range ns/op |
| --- | ---: | ---: |
| Insertion | 1,699 | 1,586–2,106 |
| Lookup | 874 | 819–1,203 |
| Insertion with eviction | 2,072 | 1,983–2,212 |
| Concurrent mixed | 4,250 | 3,451–4,449 |
| Concurrent mixed (batched) | 3,844 | 3,540–4,362 |
| TTL insertion with eviction | 5,823 | 5,567–7,509 |
