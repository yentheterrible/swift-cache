import Synchronization
import Testing
@testable import SwiftCache

private typealias Cache = SwiftCache<Int, Int>

@Test func recencyAndStatistics() async throws {
    let cache = try Cache(countLimit: 2)
    await cache.insert(10, forKey: 1)
    await cache.insert(20, forKey: 2)
    #expect(await cache.value(forKey: 1) == 10)
    #expect(await cache.peek(forKey: 2) == 20)
    await cache.insert(30, forKey: 3)
    #expect(await cache.value(forKey: 2) == nil)
    await cache.insert(11, forKey: 1)
    await cache.insert(40, forKey: 4)
    #expect(await cache.peek(forKey: 3) == nil)
    #expect(await cache.removeValue(forKey: 1) == 11)
    #expect(await cache.removeValue(forKey: 1) == nil)
    await cache.removeAll()
    #expect(await cache.count == 0)
    #expect(await cache.totalCost == 0)
    #expect(await cache.peek(forKey: 4) == nil)
    #expect(await cache.statistics == CacheStatistics(hits: 1, misses: 1, evictions: 2))
}

@Test func costPressureAndReplacement() async throws {
    let cache = try Cache(countLimit: 3, costLimit: 6)
    for i in 1...3 { await cache.insert(i, forKey: i, cost: 2) }
    await cache.insert(10, forKey: 1, cost: 1)
    #expect(await cache.totalCost == 5)
    #expect(await cache.statistics.evictions == 0)
    await cache.insert(4, forKey: 4, cost: 5)
    #expect(await cache.count == 2)
    #expect(await cache.totalCost == 6)
    #expect(await cache.peek(forKey: 1) == 10)
    #expect(await cache.statistics.evictions == 2)
    await cache.insert(11, forKey: 1, cost: 6)
    #expect(await cache.totalCost == 6)
    #expect(await cache.peek(forKey: 4) == nil)
    #expect(await cache.statistics.evictions == 3)
}

@Test func extremeCostsAndLifetimes() async throws {
    let cache = try Cache()
    await cache.insert(1, forKey: 1, cost: .max, ttl: .seconds(Int64.max))
    #expect(await cache.value(forKey: 1) == 1)
    await cache.insert(2, forKey: 2)
    #expect(await cache.totalCost == 1)
    #expect(await cache.peek(forKey: 1) == nil)
    await cache.insert(3, forKey: 2, cost: .max)
    #expect(await cache.totalCost == Int.max)
}

@Test func invalidInputsAndEmptyCache() async throws {
    #expect(throws: Cache.InvalidLimit.self) { try Cache(countLimit: -1) }
    #expect(throws: Cache.InvalidLimit.self) { try Cache(costLimit: .min) }
    let empty = try Cache(countLimit: 0)
    #expect(await empty.insert(0, forKey: 0, cost: 0) == false)
    #expect(await empty.value(forKey: 0) == nil)
    #expect(await empty.statistics.misses == 1)
    await empty.removeAll()

    let cache = try Cache(costLimit: 0)
    #expect(await cache.insert(1, forKey: 1, cost: 0))
    #expect(await cache.insert(2, forKey: 1, cost: -1) == false)
    #expect(await cache.insert(2, forKey: 1) == false)
    for ttl in [Duration.zero, .seconds(-1)] {
        #expect(await cache.insert(2, forKey: 1, cost: 0, ttl: ttl) == false)
    }
    #expect(await cache.peek(forKey: 1) == 1)
    #expect(await cache.statistics == CacheStatistics())
}

@available(macOS 15, iOS 18, tvOS 18, watchOS 11, *)
@Test func expirationBoundariesAndAccounting() async throws {
    let time = Mutex(ContinuousClock.Instant.now)
    let cache = try Cache(countLimit: 5, costLimit: 10, now: { time.withLock { $0 } })
    for key in 0..<5 {
        await cache.insert(key, forKey: key, cost: 2, ttl: .seconds(2))
    }
    time.withLock { $0 += .seconds(1) }
    #expect(await cache.value(forKey: 0) == 0)
    await cache.insert(20, forKey: 2, ttl: .seconds(2))
    time.withLock { $0 += .seconds(1) }
    #expect(await cache.value(forKey: 0) == nil)
    #expect(await cache.peek(forKey: 0) == nil)
    #expect(await cache.peek(forKey: 3) == nil)
    #expect(await cache.removeValue(forKey: 4) == nil)
    #expect(await cache.count == 1)
    #expect(await cache.totalCost == 1)
    await cache.insert(10, forKey: 1)
    #expect(await cache.peek(forKey: 2) == 20)
    time.withLock { $0 += .seconds(1) }
    #expect(await cache.peek(forKey: 2) == nil)
    #expect(await cache.peek(forKey: 1) == 10)
    #expect(await cache.statistics == CacheStatistics(hits: 1, misses: 1, expirations: 5))

    await cache.insert(3, forKey: 3, ttl: .seconds(1))
    time.withLock { $0 += .seconds(1) }
    await cache.insert(4, forKey: 4, cost: 10)
    #expect(await cache.statistics == CacheStatistics(hits: 1, misses: 1, evictions: 1, expirations: 6))

    // An expired MRU entry must be reclaimed before evicting the live LRU entry.
    await cache.removeAll()
    await cache.insert(1, forKey: 1, cost: 5)
    await cache.insert(2, forKey: 2, cost: 5, ttl: .seconds(1))
    time.withLock { $0 += .seconds(1) }
    await cache.insert(3, forKey: 3, cost: 5)
    #expect(await cache.peek(forKey: 1) == 1)
    #expect(await cache.totalCost == 10)
    await cache.removeAll()
    #expect(await cache.statistics == CacheStatistics(hits: 1, misses: 1, evictions: 1, expirations: 7))
}

@Test func concurrentOperations() async throws {
    let cache = try Cache(countLimit: 128)
    await withTaskGroup(of: Void.self) { group in
        for worker in 0..<8 {
            group.addTask {
                for i in 0..<500 {
                    let key = worker * 16 + i % 16
                    await cache.insert(i, forKey: key)
                    #expect(await cache.value(forKey: key) == i)
                    _ = await cache.value(forKey: (key + 16) % 128)
                }
            }
        }
    }
    let stats = await cache.statistics
    #expect(stats.hits + stats.misses == 8_000)
    #expect(stats.evictions == 0)
    #expect(await cache.count == 128)
    #expect(await cache.totalCost == 128)
}

@Test func concurrentEvictions() async throws {
    let cache = try Cache(countLimit: 32)
    await withTaskGroup(of: Void.self) { group in
        for worker in 0..<8 {
            group.addTask {
                for i in 0..<250 {
                    let key = worker * 250 + i
                    await cache.insert(key, forKey: key)
                    if let value = await cache.value(forKey: key) {
                        #expect(value == key)
                    }
                }
            }
        }
    }
    let stats = await cache.statistics
    #expect(stats.hits + stats.misses == 2_000)
    #expect(stats.evictions == 2_000 - 32)
    #expect(await cache.count == 32)
}

@Test func releasesValues() async throws {
    final class Token: Sendable {}
    let cache = try SwiftCache<Int, Token>(countLimit: 2)
    var token: Token? = Token()
    weak var reference = token
    await cache.insert(try #require(token), forKey: 0, ttl: .seconds(60))
    await cache.insert(Token(), forKey: 1)
    token = nil
    #expect(reference != nil)
    await cache.removeAll()
    #expect(reference == nil)

    // Eviction must release an entry as well as a bulk clear.
    token = Token()
    reference = token
    await cache.insert(try #require(token), forKey: 1, ttl: .seconds(60))
    token = nil
    #expect(reference != nil)
    await cache.insert(Token(), forKey: 2)
    await cache.insert(Token(), forKey: 3)
    #expect(reference == nil)
}

@Test func automaticCostAndOverrides() async throws {
    let cache = try SwiftCache<Int, String>(costLimit: 4, costOfValue: { $0.utf8.count })
    await cache.insert("é", forKey: 1)
    await cache.insert("ab", forKey: 2)
    #expect(await cache.totalCost == 4)
    #expect(await cache.insert("large", forKey: 1) == false)
    #expect(await cache.peek(forKey: 1) == "é")
    await cache.insert("large", forKey: 3, cost: 1)
    #expect(await cache.totalCost == 3)
    #expect(await cache.peek(forKey: 1) == nil)
    let invalid = try Cache(costOfValue: { $0 })
    #expect(await invalid.insert(-1, forKey: 1) == false)
}

@Test func batchPreservesLookupOrder() async throws {
    let cache = try Cache(countLimit: 2)
    await cache.insert(10, forKey: 1)
    await cache.insert(20, forKey: 2)
    #expect(await cache.values(forKeys: []) == [])
    #expect(await cache.values(forKeys: [1, 2, 3, 1]) == [10, 20, nil, 10])
    await cache.insert(30, forKey: 3)
    #expect(await cache.peek(forKey: 2) == nil)
    #expect(await cache.statistics == CacheStatistics(hits: 3, misses: 1, evictions: 1))
}

@available(macOS 15, iOS 18, tvOS 18, watchOS 11, *)
@Test func expirationIndexTracksChurn() async throws {
    let start = ContinuousClock.Instant.now
    let time = Mutex(start)
    let cache = try Cache(countLimit: 100, costLimit: 100, now: { time.withLock { $0 } })
    await cache.insert(0, forKey: 0, ttl: .seconds(Int64.max))
    var deadlines: [Int: Int] = [:]
    var expired = 0
    for tick in 0..<300 {
        time.withLock { $0 = start + .seconds(tick) }
        let due = deadlines.filter { $0.value <= tick }
        for key in due.keys { deadlines[key] = nil }
        expired += due.count
        for i in 0..<8 {
            let key = 1 + (tick * 13 + i * 29) % 90
            if (tick + i).isMultiple(of: 7) {
                await cache.removeValue(forKey: key)
                deadlines[key] = nil
            } else {
                let ttl = 1 + (tick * 19 + i * 3) % 23
                await cache.insert(key, forKey: key, ttl: .seconds(ttl))
                deadlines[key] = tick + ttl
            }
        }
        #expect(await cache.totalCost == deadlines.count + 1)
        #expect(await cache.statistics.expirations == expired)
    }
    time.withLock { $0 += .seconds(100) }
    await cache.removeExpired()
    #expect(await cache.count == 1)
    #expect(await cache.peek(forKey: 0) == 0)
    #expect(await cache.statistics.expirations == expired + deadlines.count)
}

@available(macOS 15, iOS 18, tvOS 18, watchOS 11, *)
@Test func unrelatedReadCatchesUpWithDelayedTimer() async throws {
    final class Token: Sendable {}
    let time = Mutex(ContinuousClock.Instant.now)
    let cache = try SwiftCache<Int, Token>(
        countLimit: 2, costLimit: 2, automaticallyRemovesExpiredValues: true,
        now: { time.withLock { $0 } }
    )
    weak var reference: Token?
    do {
        let token = Token()
        reference = token
        await cache.insert(token, forKey: 1, ttl: .seconds(600))
    }
    #expect(reference != nil)
    time.withLock { $0 += .seconds(600) }
    _ = await cache.peek(forKey: 2)
    #expect(reference == nil)
    #expect(await cache.statistics.expirations == 1)
}
