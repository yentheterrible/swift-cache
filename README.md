# SwiftCache

A Swift 6 in-memory LRU cache with expiration, strict count and cost limits, and shared asynchronous loads. No external dependencies.

## Installation

Add SwiftCache to your SwiftPM manifest.

```swift
// In Package.dependencies
.package(url: "https://github.com/yentheterrible/swift-cache.git", from: "0.2.0")

// In your target's dependencies
.product(name: "SwiftCache", package: "swift-cache")
```

Use Swift 6 or later. The manifest declares macOS 13+, iOS 16+, tvOS 16+ and watchOS 9+. CI builds and tests on Linux and macOS, and type-checks the library against the iOS, tvOS and watchOS device SDKs. Device runtime behavior is not tested.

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

For synchronous code, use the lock-based cache. Both APIs share the same storage implementation. Each instance owns its entries.

```swift
let local = try LockedCache<String, String>(countLimit: 100)
local.insert("hello", forKey: "greeting", slidingTTL: .seconds(30))
_ = local.value(forKey: "greeting") // Renews for another 30 seconds
```

Both APIs serialize individual operations. Separate calls can interleave. Keys must be `Hashable & Sendable` with stable hashes and equality. Values must be `Sendable`. Keep key hashing and equality non-reentrant. `LockedCache` uses a synchronous lock and runs cost calculation and removed-value destruction outside it. It checks expiration on access and has no timer or asynchronous loaders.

## Shared loads

To avoid duplicate work on concurrent misses, provide an asynchronous loader:

```swift
let cache = try SwiftCache<String, String>(countLimit: 100)
let text = try await cache.value(forKey: "greeting", ttl: .seconds(30)) {
    "hello"
}
```

The first miss supplies the loader, cost and TTL. Other callers for the key share its result or error. A successful result is inserted once if still current. Explicit writes, removal and clearing invalidate pending loads while allowing existing waiters to finish. A rejected insert still returns the loaded value.

Cancelling a waiter throws `CancellationError`. When the last waiter cancels, the cache detaches that load, requests task cancellation and ignores late results. Completion can win a race with cancellation. Loaders must cooperate with cancellation. Invalidated or cancelled work occupies a slot until it exits.

`SwiftCache` allows 64 concurrent loaders by default. Set `loadLimit:` to change this. At capacity, hits and joins still succeed. New loads throw `LoadError.limitExceeded`. Zero disables new loads.

A nested load that would form a dependency cycle in the cache throws `LoadError.recursiveLoad`. Detection relies on Swift task-local context. Avoid circular dependencies through independently detached tasks or independent caches.

For multiple reads, `values(forKeys:)` processes the input in order in one operation. Each key gets its own TTL check, recency update on a hit, and statistics, including duplicates. Missing entries produce nil in their original positions. Keep batches small enough to avoid delaying other tasks.

## Limits and eviction

- Both limits default to `Int.max`. Negative limits throw `SwiftCache.InvalidLimit`. A zero count limit disables storage. A zero cost limit accepts only zero-cost entries.
- Cost defaults to one. Supply a fast, synchronous `costOfValue` closure to calculate it on insertion. An explicit `cost:` overrides the closure. Use consistent units. For example, UTF-8 length measures payload bytes, excluding allocator overhead. Swift cannot report the full retained size of arbitrary shared object graphs. Reinsert a value if its cost changes. Use a count limit to bound the number of zero-cost entries; the default limits do not impose a practical memory bound.
- Insertion returns `false` without changing the cache for disabled storage, negative cost, cost above the limit, or a nonpositive TTL. A rejected replacement preserves the prior entry and its recency.
- An accepted write removes any previous entry for that key, discards least recently used entries until both limits fit, and makes the new entry most recently used. Replacement resets the lifetime.

## Expiration and statistics

Omitting the TTL keeps an entry until removal or eviction. `ttl:` is fixed from insertion. `slidingTTL:` restarts on each successful lookup, including batch hits and actor loader hits. A peek never renews an entry. Expiration occurs at or after the deadline on a monotonic `ContinuousClock`.

Accepted writes, trimming, `count`, `totalCost` and `statistics` reclaim all due entries. Reads also reclaim them, except in actor manual mode, which checks the requested key only. The actor schedules one best-effort idle cleanup task. Scheduling or process suspension can delay reclamation. Pass `automaticallyRemovesExpiredValues: false` to disable the timer. Both APIs support `removeExpired()`.

Single and batched lookups record hits and misses. An expired lookup records both a miss and an expiration. Each discovered expiration counts once, even during `peek` or removal. Only live entries removed to meet insertion or explicit trim limits count as evictions. `removeValue(forKey:)` returns the removed value if live. `removeAll()` skips expiration checks and preserves all counters. Counters saturate at `UInt64.max`.

## Memory pressure

Use `try await cache.trim(toCount: 100, costLimit: 32_000)` to discard least recently used entries without altering the configured insertion limits. The limits use the same cost units as insertion, not a guaranteed resident-memory ceiling. In-progress asynchronous loads may complete after a trim; `removeAll()` invalidates those loads.

On Apple platforms, the actor can subscribe to Dispatch warning and critical memory pressure with `await cache.startMonitoringMemoryPressure()`. Events clear the cache and invalidate pending loads. `await cache.stopMonitoringMemoryPressure()` also invalidates queued callbacks. For `LockedCache` or Linux, call `trim` or `removeAll` from your own handler.

## Complexity

A dictionary indexes reusable slots in contiguous arrays. Integer links maintain recency. With constant-time key operations, lookup, promotion and LRU eviction average O(1) each, plus any expiration work. Inserting with k evictions costs amortized O(1 + k).

An indexed min-heap holds one deadline per timed entry. Each addition, deletion or sliding renewal costs O(log(t + 2)) for t timed entries. Reclaiming e due entries adds O(e log(t + 2)). Peeks and fixed TTL hits require no heap updates for live entries.

Slot allocation tracks peak occupancy and resets on clear. Removal releases the key and value. Clearing costs O(peak slots + pending keys). Loader state scales with active loaders and waiters. Cycle detection may traverse that state and each completion resumes its waiters.

## Verification and benchmarks

```sh
swift test
swift test -c release
swift build -c release
for run in 1 2 3 4 5; do .build/release/SwiftCacheBenchmarks; done
```

CI runs debug and release tests and benchmarks on Linux and macOS. Pull requests also run package tests on iOS Simulator. Apple SDK checks type-check iOS, tvOS and watchOS. Tests exercise monitor registration and simulate pressure callbacks. Actual OS pressure delivery, physical devices and tvOS/watchOS runtime behavior are unverified.

Each release workload uses 100,000 integer operations. Insertion grows from empty. Other workloads use a 4,096-entry limit. Mixed work uses eight tasks, 75% hits and 25% replacements. Concurrent ns/op is elapsed time divided by total operations. TTL insertion cycles through 3,600–3,630 seconds. The synchronous NSCache comparison uses preboxed NSNumber keys and values. NSCache has advisory limits and different eviction semantics.

Median ns/op across five alternating runs of `79bcae1` (previous main) and `a38f12d`, using Swift 6.0.3 release builds on Debian 13 x86_64, Xeon Platinum 8573C, two CPUs of quota and 8 GiB memory. Use the commands above at each revision to reproduce the workloads.

| Workload | Previous actor | Current actor | LockedCache |
| --- | ---: | ---: | ---: |
| Lookup | 1,139 | 970 | 862 |
| Insertion | 2,255 | 1,831 | 1,860 |
| Insertion with eviction | 2,867 | 1,840 | 1,782 |
| TTL insertion with eviction | 8,521 | 3,662 | 3,592 |
| Concurrent mixed | 4,421 | 3,850 | 9,056 |
| Concurrent mixed, batched | 4,520 | 3,824 | — |

NSCache lookup measured 665 ns/op in the current runs with 100% hits. LockedCache was faster than the actor for single-caller lookups and slower under eight-task contention. The actor also schedules idle cleanup for TTL workloads. Results depend on hardware and scheduling.

## License

[MIT](LICENSE).
