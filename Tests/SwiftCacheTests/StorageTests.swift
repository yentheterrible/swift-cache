import Dispatch
import Synchronization
import Testing
@testable import SwiftCache

@available(macOS 15, iOS 18, tvOS 18, watchOS 11, *)
@Test func slidingRenewalAndFixedDeadlines() async throws {
    let time = Mutex(ContinuousClock.Instant.now)
    let cache = try SwiftCache<Int, Int>(countLimit: 3, costLimit: 3, now: { time.withLock { $0 } })
    let locked = try LockedCache<Int, Int>(countLimit: 3, costLimit: 3, now: { time.withLock { $0 } })
    #expect(try await cache.value(forKey: 1, slidingTTL: .seconds(3), orInsert: { 1 }) == 1)
    #expect(locked.value(forKey: 1) == nil)
    locked.insert(1, forKey: 1, slidingTTL: .seconds(3))
    await cache.insert(2, forKey: 2, ttl: .seconds(4))
    locked.insert(2, forKey: 2, ttl: .seconds(4))
    time.withLock { $0 += .seconds(2) }
    #expect(await cache.values(forKeys: [1, 2]) == [1, 2])
    #expect(locked.values(forKeys: [1, 2]) == [1, 2])
    time.withLock { $0 += .seconds(2) }
    #expect(await cache.peek(forKey: 1) == 1)
    #expect(locked.peek(forKey: 1) == 1)
    #expect(await cache.value(forKey: 2) == nil)
    #expect(locked.value(forKey: 2) == nil)
    #expect(await cache.insert(9, forKey: 1, slidingTTL: .zero) == false)
    #expect(!locked.insert(9, forKey: 1, slidingTTL: .zero))
    time.withLock { $0 += .seconds(1) }
    #expect(await cache.value(forKey: 1) == nil)
    #expect(locked.value(forKey: 1) == nil)
    #expect(await cache.statistics == locked.statistics)
    #expect(locked.statistics.expirations == 2)
}

@Test func boundedSlotReuse() {
    var state = CacheStorage<Int, Int>(
        countLimit: 8, costLimit: 8, now: { .now }, purgeOnRead: true, deferRelease: false
    )
    for i in 0..<20_000 {
        _ = state.insert(i, forKey: i, cost: 1, ttl: .seconds(600), sliding: true)
        _ = state.value(forKey: i - 1)
    }
    #expect(state.slotCount == 8)
    #expect(state.counters.evictions == 19_992)
    state.removeAll()
    #expect(state.slotCount == 0)
}

@Test func lockedCachePreservesLimitsAndRecency() throws {
    let cache = try LockedCache<Int, Int>(countLimit: 3, costLimit: 6, costOfValue: { $0 })
    for i in 1...3 { cache.insert(2, forKey: i) }
    #expect(cache.value(forKey: 1) == 2)
    #expect(cache.peek(forKey: 2) == 2)
    cache.insert(4, forKey: 4)
    #expect(cache.peek(forKey: 1) == 2)
    #expect(cache.statistics.evictions == 2)
    try cache.trim(toCount: 1)
    #expect(cache.removeValue(forKey: 4) == 4)
    #expect(cache.totalCost == 0)
    #expect(cache.count == 0)
}

@Test func releasesValuesOutsideLock() throws {
    final class Token: Sendable {
        let onRelease: @Sendable () -> Void
        init(_ action: @escaping @Sendable () -> Void) { onRelease = action }
        deinit { onRelease() }
    }
    let cache = try LockedCache<Int, Token>(countLimit: 1)
    cache.insert(Token { [weak cache] in _ = cache?.count }, forKey: 1)
    cache.insert(Token { [weak cache] in _ = cache?.count }, forKey: 2)
    cache.removeAll()
    #expect(cache.count == 0)
}

@Test func concurrentLockedReadsAndWrites() throws {
    let cache = try LockedCache<Int, Int>(countLimit: 64)
    DispatchQueue.concurrentPerform(iterations: 8) { worker in
        for i in 0..<2_000 {
            let key = 8 * worker + i % 8
            cache.insert(i, forKey: key)
            #expect(cache.value(forKey: key) == i)
            _ = cache.value(forKey: (key + 8) % 64)
        }
    }
    let stats = cache.statistics
    #expect(stats.hits + stats.misses == 32_000)
    #expect(cache.count == 64)
    #expect(cache.totalCost == 64)
}
