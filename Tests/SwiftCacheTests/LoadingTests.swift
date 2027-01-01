import Testing
@testable import SwiftCache

private actor LoadGate {
    private var waiters: [CheckedContinuation<Int, Never>] = []
    private var result: Int?
    private(set) var starts = 0

    func load() async -> Int {
        starts += 1
        if let result { return result }
        return await withCheckedContinuation { waiters.append($0) }
    }

    func finish(_ value: Int) {
        result = value
        for waiter in waiters { waiter.resume(returning: value) }
        waiters.removeAll()
    }
}

private func waitForMisses(_ count: UInt64, in cache: SwiftCache<Int, Int>) async throws {
    let deadline = ContinuousClock.now + .seconds(5)
    while await cache.statistics.misses < count, ContinuousClock.now < deadline {
        try await Task.sleep(for: .milliseconds(1))
    }
    #expect(await cache.statistics.misses >= count)
}

@Test func coalescesConcurrentLoads() async throws {
    let cache = try SwiftCache<Int, Int>(countLimit: 2)
    let gate = LoadGate()
    let first = Task { try await cache.value(forKey: 1, cost: 2, orInsert: { await gate.load() }) }
    try await waitForMisses(1, in: cache)
    let second = Task { try await cache.value(forKey: 1, cost: 1, orInsert: { await gate.load() }) }
    try await waitForMisses(2, in: cache)
    await gate.finish(42)
    #expect(try await first.value == 42)
    #expect(try await second.value == 42)
    #expect(await gate.starts == 1)
    #expect(await cache.totalCost == 2)
    #expect(await cache.peek(forKey: 1) == 42)
}

@Test func explicitMutationsInvalidatePendingLoads() async throws {
    let cache = try SwiftCache<Int, Int>()
    let gate = LoadGate()
    let loading = Task { try await cache.value(forKey: 1, orInsert: { await gate.load() }) }
    try await waitForMisses(1, in: cache)
    await cache.insert(99, forKey: 1)
    await gate.finish(1)
    #expect(try await loading.value == 1)
    #expect(await cache.peek(forKey: 1) == 99)

    let secondGate = LoadGate()
    let pending = Task { try await cache.value(forKey: 2, orInsert: { await secondGate.load() }) }
    try await waitForMisses(2, in: cache)
    await cache.removeValue(forKey: 2)
    #expect(try await cache.value(forKey: 2, orInsert: { 22 }) == 22)
    await secondGate.finish(2)
    #expect(try await pending.value == 2)
    #expect(await cache.peek(forKey: 2) == 22)

    let thirdGate = LoadGate()
    let clearing = Task { try await cache.value(forKey: 3, orInsert: { await thirdGate.load() }) }
    try await waitForMisses(4, in: cache)
    await cache.removeAll()
    await thirdGate.finish(3)
    #expect(try await clearing.value == 3)
    #expect(await cache.count == 0)
}

@Test func failedLoadCanBeRetried() async throws {
    enum Failure: Error { case expected }
    let cache = try SwiftCache<Int, Int>()
    do {
        _ = try await cache.value(forKey: 1, orInsert: { throw Failure.expected })
        Issue.record("Expected the load to fail")
    } catch Failure.expected {}
    #expect(await cache.peek(forKey: 1) == nil)
    #expect(try await cache.value(forKey: 1, orInsert: { 5 }) == 5)
    #expect(await cache.peek(forKey: 1) == 5)
}

@Test func cancellingOneWaiterDoesNotCancelSharedLoad() async throws {
    let cache = try SwiftCache<Int, Int>()
    let gate = LoadGate()
    let first = Task { try await cache.value(forKey: 1, orInsert: { await gate.load() }) }
    try await waitForMisses(1, in: cache)
    let second = Task { try await cache.value(forKey: 1, orInsert: { await gate.load() }) }
    try await waitForMisses(2, in: cache)
    first.cancel()
    // A cancelled waiter must finish while the shared loader is still blocked.
    let fallback = Task {
        try await Task.sleep(for: .seconds(5))
        Issue.record("Cancellation waited for the loader")
        await gate.finish(7)
    }
    do {
        _ = try await first.value
        Issue.record("Cancelled waiter returned a value")
    } catch is CancellationError {}
    fallback.cancel()
    await gate.finish(7)
    #expect(try await second.value == 7)
    #expect(await gate.starts == 1)
    #expect(await cache.peek(forKey: 1) == 7)
}

@Test func trimmingUsesRecencyAndPreservesConfiguredLimits() async throws {
    let cache = try SwiftCache<Int, Int>(countLimit: 3, costLimit: 10)
    for key in 1...3 { await cache.insert(key, forKey: key, cost: 2) }
    _ = await cache.value(forKey: 1)
    try await cache.trim(toCount: 2, costLimit: 3)
    #expect(await cache.peek(forKey: 1) == 1)
    #expect(await cache.count == 1)
    #expect(await cache.statistics.evictions == 2)
    await cache.insert(4, forKey: 4, cost: 2)
    #expect(await cache.count == 2)
}

@Test func idleExpirationReleasesValues() async throws {
    final class Token: Sendable {}
    let cache = try SwiftCache<Int, Token>()
    var token: Token? = Token()
    weak var reference = token
    await cache.insert(Token(), forKey: 0, ttl: .seconds(30))
    await cache.insert(try #require(token), forKey: 1, ttl: .milliseconds(40))
    token = nil

    // Do not query the cache while waiting: a read would perform cleanup itself.
    let deadline = ContinuousClock.now + .seconds(5)
    while reference != nil, ContinuousClock.now < deadline {
        try await Task.sleep(for: .milliseconds(10))
    }
    #expect(reference == nil)
    #expect(await cache.count == 1)

    let manual = try SwiftCache<Int, Token>(automaticallyRemovesExpiredValues: false)
    token = Token()
    reference = token
    await manual.insert(try #require(token), forKey: 0, ttl: .milliseconds(40))
    token = nil
    try await Task.sleep(for: .milliseconds(80))
    #expect(reference != nil)
    await manual.removeExpired()
    #expect(reference == nil)
}

#if canImport(Darwin)
@Test func memoryPressureMonitoringCanRestart() async throws {
    let cache = try SwiftCache<Int, Int>()
    await cache.startMonitoringMemoryPressure()
    await cache.startMonitoringMemoryPressure()
    let old = await cache.memoryPressureGeneration
    await cache.stopMonitoringMemoryPressure()
    await cache.startMonitoringMemoryPressure()
    await cache.insert(1, forKey: 1)
    await cache.handleMemoryPressure(generation: old)
    #expect(await cache.count == 1)
    let current = await cache.memoryPressureGeneration
    let gate = LoadGate()
    let loading = Task { try await cache.value(forKey: 2) { await gate.load() } }
    try await waitForMisses(1, in: cache)
    await cache.handleMemoryPressure(generation: current)
    await gate.finish(2)
    #expect(try await loading.value == 2)
    #expect(await cache.count == 0)
    await cache.stopMonitoringMemoryPressure()
}
#endif

@Test func originalInitializerCanBePassedAsAFunction() async throws {
    let makeCache = SwiftCache<Int, Int>.init(countLimit:costLimit:costOfValue:)
    let cache = try makeCache(2, 4, { $0 })
    #expect(await cache.insert(5, forKey: 1) == false)
}

@Test func staleFailureCannotDetachANewerLoad() async throws {
    enum Failure: Error { case stale }
    let cache = try SwiftCache<Int, Int>()
    let old = LoadGate()
    let current = LoadGate()
    let first = Task {
        try await cache.value(forKey: 1) {
            _ = await old.load()
            throw Failure.stale
        }
    }
    try await waitForMisses(1, in: cache)
    await cache.removeValue(forKey: 1)
    let second = Task { try await cache.value(forKey: 1) { await current.load() } }
    try await waitForMisses(2, in: cache)
    await old.finish(0)
    do {
        _ = try await first.value
        Issue.record("Expected the stale load to fail")
    } catch Failure.stale {}
    let third = Task { try await cache.value(forKey: 1) { 99 } }
    try await waitForMisses(3, in: cache)
    await current.finish(42)
    #expect(try await second.value == 42)
    #expect(try await third.value == 42)
    #expect(await cache.peek(forKey: 1) == 42)
}

@Test func idleTimerDoesNotRetainCache() async throws {
    weak var reference: SwiftCache<Int, Int>?
    do {
        let cache = try SwiftCache<Int, Int>()
        reference = cache
        await cache.insert(1, forKey: 1, ttl: .seconds(Int64.max))
    }
    #expect(reference == nil)
}

private typealias IntCache = SwiftCache<Int, Int>

@Test func recursiveLoadsFailAndCanBeRetried() async throws {
    let cache = try IntCache()
    await #expect(throws: IntCache.LoadError.recursiveLoad) {
        try await cache.value(forKey: 1) {
            try await cache.value(forKey: 1) { 0 }
        }
    }
    await #expect(throws: IntCache.LoadError.recursiveLoad) {
        try await cache.value(forKey: 1) {
            try await cache.value(forKey: 2) {
                try await cache.value(forKey: 1) { 0 }
            }
        }
    }
    #expect(await cache.count == 0)
    let value = try await cache.value(forKey: 1) {
        try await cache.value(forKey: 2) { 42 }
    }
    #expect(value == 42)
    #expect(await cache.count == 2)
}

@Test func independentLoadersCannotWaitOnEachOther() async throws {
    let cache = try IntCache()
    let gate = LoadGate()
    func start(_ key: Int) -> Task<Int, any Error> {
        Task {
            try await cache.value(forKey: key) {
                _ = await gate.load()
                return try await cache.value(forKey: 3 - key) { 0 }
            }
        }
    }
    let a = start(1)
    let b = start(2)
    try await waitForMisses(2, in: cache)
    await gate.finish(0)
    for task in [a, b] {
        await #expect(throws: IntCache.LoadError.recursiveLoad) { try await task.value }
    }
    #expect(await cache.count == 0)
}

@Test func loadLimitCountsRunningWorkEvenAfterInvalidation() async throws {
    #expect(throws: IntCache.InvalidLimit.self) { try IntCache(loadLimit: -1) }
    let cache = try IntCache(loadLimit: 1)
    let gate = LoadGate()
    let first = Task { try await cache.value(forKey: 1) { await gate.load() } }
    try await waitForMisses(1, in: cache)
    let joined = Task { try await cache.value(forKey: 1) { 99 } }
    try await waitForMisses(2, in: cache)
    await #expect(throws: IntCache.LoadError.limitExceeded) {
        try await cache.value(forKey: 2) { 2 }
    }
    await cache.removeAll()
    await #expect(throws: IntCache.LoadError.limitExceeded) {
        try await cache.value(forKey: 1) { 0 }
    }
    await gate.finish(42)
    #expect(try await first.value == 42)
    #expect(try await joined.value == 42)
    #expect(await cache.count == 0)
    #expect(try await cache.value(forKey: 2, orInsert: { 2 }) == 2)

    let disabled = try IntCache(loadLimit: 0)
    await disabled.insert(1, forKey: 1)
    #expect(try await disabled.value(forKey: 1, orInsert: { 2 }) == 1)
    await #expect(throws: IntCache.LoadError.limitExceeded) {
        try await disabled.value(forKey: 2) { 2 }
    }
}

@Test(arguments: [false, true])
func lastCancellationDetachesOnlyItsOwnLoad(invalidate: Bool) async throws {
    let cache = try IntCache(loadLimit: 2)
    let old = LoadGate()
    let fresh = LoadGate()
    let (events, signal) = AsyncStream.makeStream(of: String.self)
    var stream = events.makeAsyncIterator()
    let waiter = Task {
        try await cache.value(forKey: 1) {
            await withTaskCancellationHandler {
                signal.yield("started")
                // Intentionally finish after cancellation to exercise stale completion.
                return await old.load()
            } onCancel: {
                signal.yield("cancelled")
            }
        }
    }
    #expect(await stream.next() == "started")
    if invalidate { await cache.removeAll() }
    let replacement = Task {
        if !invalidate { _ = await waiter.result }
        return try await cache.value(forKey: 1) { await fresh.load() }
    }
    if invalidate { try await waitForMisses(2, in: cache) }
    waiter.cancel()
    await #expect(throws: CancellationError.self) { try await waiter.value }
    signal.finish()
    #expect(await stream.next() == "cancelled")
    try await waitForMisses(2, in: cache)
    await #expect(throws: IntCache.LoadError.limitExceeded) {
        try await cache.value(forKey: 2) { 2 }
    }
    await fresh.finish(42)
    #expect(try await replacement.value == 42)
    await old.finish(0)
    let deadline = ContinuousClock.now + .seconds(5)
    while await cache.activeLoadCount != 0, ContinuousClock.now < deadline { await Task.yield() }
    #expect(await cache.activeLoadCount == 0)
    #expect(await cache.peek(forKey: 1) == 42)
}

@Test func cancellationAndCompletionRace() async throws {
    let cache = try IntCache()
    for key in 0..<100 {
        let gate = LoadGate()
        let request = Task { try await cache.value(forKey: key) { await gate.load() } }
        try await waitForMisses(UInt64(key + 1), in: cache)
        async let finish: Void = gate.finish(key)
        request.cancel()
        await finish
        do {
            #expect(try await request.value == key)
        } catch is CancellationError {}
        if let value = await cache.peek(forKey: key) { #expect(value == key) }
    }
}

@Test func cancelledWaiterCannotPublishALateValue() async throws {
    let cache = try IntCache()
    for key in 0..<50 {
        let gate = LoadGate()
        let request = Task { try await cache.value(forKey: key) { await gate.load() } }
        try await waitForMisses(UInt64(key + 1), in: cache)
        request.cancel()
        await gate.finish(key)
        await #expect(throws: CancellationError.self) { try await request.value }
    }
    let deadline = ContinuousClock.now + .seconds(5)
    while await cache.activeLoadCount > 0, ContinuousClock.now < deadline { await Task.yield() }
    #expect(await cache.activeLoadCount == 0)
    #expect(await cache.count == 0)
}
