#if canImport(Darwin)
// Import the Foundation overlay for Dispatch source Objective-C metadata on Swift 6.1.
import Foundation
import os
#else
import Synchronization
#endif

// Cancellation is signalled synchronously, even if its actor message queues behind completion.
private final class CancellationSignal: Sendable {
    #if canImport(Darwin)
    private let flag = OSAllocatedUnfairLock(initialState: false)
    #else
    private let flag = Mutex(false)
    #endif
    var isCancelled: Bool { flag.withLock { $0 } }
    func cancel() { flag.withLock { $0 = true } }
}

private enum LoadContext {
    // Preserve the current loader in each cache across nested loader calls.
    @TaskLocal static var loaders: [ObjectIdentifier: UInt64] = [:]
}

/// An actor-isolated LRU cache with per-entry expiration and configurable costs.
public actor SwiftCache<Key: Hashable & Sendable, Value: Sendable> {
    /// A negative limit was supplied.
    public struct InvalidLimit: Error {}

    /// A load could not start or join the requested work.
    public enum LoadError: Error, Equatable {
        /// Waiting would create a loader dependency cycle.
        case recursiveLoad
        /// All available loader slots are in use.
        case limitExceeded
    }

    private struct Waiter {
        let cancellation: CancellationSignal
        let parent: UInt64?
        let continuation: CheckedContinuation<Value, any Error>
    }

    private struct ActiveLoad {
        let task: Task<Void, Never>
        var waiters: [UInt64: Waiter]
    }

    // Invalidated loads still occupy a slot and serve their existing waiters.
    private let loadLimit: Int
    private var pendingLoads: [Key: UInt64] = [:]
    private var activeLoads: [UInt64: ActiveLoad] = [:]
    var activeLoadCount: Int { activeLoads.count }
    private var nextID: UInt64 = 0
    private var storage: CacheStorage<Key, Value>
    private let automaticallyRemovesExpiredValues: Bool
    private var cleanupTask: Task<Void, Never>?
    private var scheduled: CacheStorage<Key, Value>.Expiration?
    private var cleanupGeneration: UInt64 = 0

    #if canImport(Darwin)
    private var memoryPressureSource: (any DispatchSourceMemoryPressure)?
    private(set) var memoryPressureGeneration: UInt64 = 0
    #endif
    private let costOfValue: @Sendable (Value) -> Int

    /// Number of live entries.
    public var count: Int {
        removeExpired()
        return storage.count
    }

    /// Sum of the costs of live entries.
    public var totalCost: Int {
        removeExpired()
        return storage.residentCost
    }

    /// Lifetime counters after accounting for all currently expired entries.
    public var statistics: CacheStatistics {
        removeExpired()
        return storage.counters
    }

    /// Creates a cache with inclusive limits. Throws InvalidLimit for negative limits.
    /// Uses the cost function when the caller omits an explicit cost.
    public init(
        countLimit: Int = .max, costLimit: Int = .max,
        costOfValue: @escaping @Sendable (Value) -> Int = { _ in 1 }
    ) throws {
        try self.init(
            countLimit: countLimit, costLimit: costLimit,
            automaticallyRemovesExpiredValues: true, costOfValue: costOfValue
        )
    }

    /// Creates a cache with explicit control over automatic idle expiration.
    public init(
        countLimit: Int = .max, costLimit: Int = .max,
        automaticallyRemovesExpiredValues: Bool,
        costOfValue: @escaping @Sendable (Value) -> Int = { _ in 1 }
    ) throws {
        try self.init(
            countLimit: countLimit, costLimit: costLimit, loadLimit: 64,
            automaticallyRemovesExpiredValues: automaticallyRemovesExpiredValues,
            costOfValue: costOfValue
        )
    }

    /// Limits concurrent loaders. Zero permits cached reads only. Other initializers use 64.
    public init(
        countLimit: Int = .max, costLimit: Int = .max, loadLimit: Int,
        automaticallyRemovesExpiredValues: Bool = true,
        costOfValue: @escaping @Sendable (Value) -> Int = { _ in 1 }
    ) throws {
        try self.init(
            countLimit: countLimit, costLimit: costLimit, loadLimit: loadLimit,
            automaticallyRemovesExpiredValues: automaticallyRemovesExpiredValues,
            costOfValue: costOfValue, now: { .now }
        )
    }

    init(
        countLimit: Int, costLimit: Int, loadLimit: Int = 64,
        automaticallyRemovesExpiredValues: Bool = false,
        costOfValue: @escaping @Sendable (Value) -> Int = { _ in 1 },
        now: @escaping @Sendable () -> ContinuousClock.Instant
    ) throws {
        guard countLimit >= 0, costLimit >= 0, loadLimit >= 0 else { throw InvalidLimit() }
        self.loadLimit = loadLimit
        self.storage = CacheStorage(
            countLimit: countLimit, costLimit: costLimit, now: now,
            purgeOnRead: automaticallyRemovesExpiredValues, deferRelease: false
        )
        self.costOfValue = costOfValue
        self.automaticallyRemovesExpiredValues = automaticallyRemovesExpiredValues
    }

    deinit {
        cleanupTask?.cancel()
        #if canImport(Darwin)
        memoryPressureSource?.cancel()
        #endif
    }

    /// Returns a live value and promotes it to most recently used. Records a hit or miss.
    public func value(forKey key: Key) -> Value? {
        defer { rescheduleCleanup() }
        return storage.value(forKey: key)
    }

    /// Returns a cached value or shares one asynchronous load for this key.
    ///
    /// The first caller supplies the loader, cost and lifetime. Cancelling one waiter
    /// cancels the loader only if no other waiters remain. Explicit writes and removals invalidate a pending
    /// load without affecting its existing waiters. Failed loads are never cached.
    public func value(
        forKey key: Key, cost: Int? = nil, ttl: Duration? = nil,
        orInsert load: @escaping @Sendable () async throws -> Value
    ) async throws -> Value {
        try await loadValue(forKey: key, cost: cost, ttl: ttl, sliding: false, load: load)
    }

    /// Shares a load whose cached result renews its lifetime on each hit.
    public func value(
        forKey key: Key, cost: Int? = nil, slidingTTL: Duration,
        orInsert load: @escaping @Sendable () async throws -> Value
    ) async throws -> Value {
        try await loadValue(forKey: key, cost: cost, ttl: slidingTTL, sliding: true, load: load)
    }

    private func loadValue(
        forKey key: Key, cost: Int?, ttl: Duration?, sliding: Bool,
        load: @escaping @Sendable () async throws -> Value
    ) async throws -> Value {
        try Task.checkCancellation()
        if let cached = value(forKey: key) { return cached }

        nextID &+= 1
        let waiterID = nextID
        let id = pendingLoads[key] ?? waiterID
        let parent = LoadContext.loaders[ObjectIdentifier(self)]
        if let parent, wouldCycle(parent: parent, target: id) {
            throw LoadError.recursiveLoad
        }
        if activeLoads[id] == nil, activeLoads.count >= loadLimit {
            throw LoadError.limitExceeded
        }

        let cancellation = CancellationSignal()
        let result: Value = try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let waiter = Waiter(cancellation: cancellation, parent: parent, continuation: continuation)
                if activeLoads[id] != nil {
                    activeLoads[id]?.waiters[waiterID] = waiter
                    return
                }
                pendingLoads[key] = id
                var context = LoadContext.loaders
                context[ObjectIdentifier(self)] = id
                let task = Task.detached { [weak self, context] in
                    let outcome: Result<Value, any Error>
                    do {
                        try Task.checkCancellation()
                        outcome = .success(try await LoadContext.$loaders.withValue(context) {
                            try await load()
                        })
                    } catch {
                        outcome = .failure(error)
                    }
                    await self?.finishLoad(
                        id, forKey: key, cost: cost, ttl: ttl, sliding: sliding, result: outcome
                    )
                }
                activeLoads[id] = ActiveLoad(task: task, waiters: [waiterID: waiter])
            }
        } onCancel: {
            cancellation.cancel()
            Task { await self.cancelWaiter(waiterID, for: id, key: key) }
        }
        try Task.checkCancellation()
        return result
    }

    // Walk upstream through live waiters, including independently started loaders.
    private func wouldCycle(parent: UInt64, target: UInt64) -> Bool {
        var stack = [parent]
        var seen: Set<UInt64> = []
        while let id = stack.popLast() {
            if id == target { return true }
            guard seen.insert(id).inserted, let waiters = activeLoads[id]?.waiters else { continue }
            for waiter in waiters.values {
                if let caller = waiter.parent { stack.append(caller) }
            }
        }
        return false
    }

    private func cancelWaiter(_ waiterID: UInt64, for id: UInt64, key: Key) {
        guard let waiter = activeLoads[id]?.waiters.removeValue(forKey: waiterID) else { return }
        if activeLoads[id]?.waiters.isEmpty == true {
            // Detach immediately, but count noncooperative work until it actually exits.
            if pendingLoads[key] == id { pendingLoads[key] = nil }
            activeLoads[id]?.task.cancel()
        }
        waiter.continuation.resume(throwing: CancellationError())
    }

    private func finishLoad(
        _ id: UInt64, forKey key: Key, cost: Int?, ttl: Duration?, sliding: Bool,
        result: Result<Value, any Error>
    ) {
        guard let waiters = activeLoads.removeValue(forKey: id)?.waiters else { return }
        if pendingLoads[key] == id {
            pendingLoads[key] = nil
            if case let .success(value) = result, waiters.values.contains(where: { !$0.cancellation.isCancelled }) {
                store(value, forKey: key, cost: cost, ttl: ttl, sliding: sliding)
            }
        }
        for waiter in waiters.values {
            if waiter.cancellation.isCancelled {
                waiter.continuation.resume(throwing: CancellationError())
            } else {
                waiter.continuation.resume(with: result)
            }
        }
    }

    /// Looks up keys in order in one actor call, recording each hit or miss, including duplicates.
    public func values(forKeys keys: [Key]) -> [Value?] {
        keys.map { value(forKey: $0) }
    }

    /// Returns a live value without promotion or hit/miss accounting. Removes expired entries on access.
    public func peek(forKey key: Key) -> Value? {
        defer { rescheduleCleanup() }
        return storage.peek(forKey: key)
    }

    /// Stores a most recently used value, optionally expiring after a fixed lifetime.
    /// Returns false without changes for a zero count limit, negative or oversized cost, or nonpositive TTL.
    /// Reclaims all due entries before evicting any live entries.
    @discardableResult
    public func insert(_ value: Value, forKey key: Key, cost: Int? = nil, ttl: Duration? = nil) -> Bool {
        store(value, forKey: key, cost: cost, ttl: ttl, sliding: false)
    }

    /// Stores a value whose lifetime restarts on each hit. Inspection never renews it.
    @discardableResult
    public func insert(_ value: Value, forKey key: Key, cost: Int? = nil, slidingTTL: Duration) -> Bool {
        store(value, forKey: key, cost: cost, ttl: slidingTTL, sliding: true)
    }

    @discardableResult
    private func store(_ value: Value, forKey key: Key, cost: Int?, ttl: Duration?, sliding: Bool) -> Bool {
        guard storage.countLimit > 0 else { return false }
        if let ttl, ttl <= .zero { return false }
        guard storage.insert(value, forKey: key, cost: cost ?? costOfValue(value), ttl: ttl, sliding: sliding)
        else { return false }
        if !pendingLoads.isEmpty { pendingLoads[key] = nil }
        rescheduleCleanup()
        return true
    }

    /// Removes a key and returns its value only if still live.
    @discardableResult
    public func removeValue(forKey key: Key) -> Value? {
        pendingLoads[key] = nil
        defer { rescheduleCleanup() }
        return storage.removeValue(forKey: key)
    }

    /// Drops all entries without inspecting their lifetimes or changing statistics.
    public func removeAll() {
        pendingLoads.removeAll()
        storage.removeAll()
        rescheduleCleanup()
    }

    /// Evicts least recently used live entries until the supplied limits are met.
    /// The original insertion limits remain unchanged.
    public func trim(toCount count: Int, costLimit: Int = .max) throws {
        guard count >= 0, costLimit >= 0 else { throw InvalidLimit() }
        defer { rescheduleCleanup() }
        storage.trim(toCount: count, costLimit: costLimit)
    }

    #if canImport(Darwin)
    /// Opt in to clearing the cache on system warning or critical memory pressure.
    public func startMonitoringMemoryPressure() {
        guard memoryPressureSource == nil else { return }
        memoryPressureGeneration &+= 1
        let generation = memoryPressureGeneration
        let source = DispatchSource.makeMemoryPressureSource(eventMask: [.warning, .critical])
        source.setEventHandler { @Sendable [weak self] in
            Task { [weak self] in
                await self?.handleMemoryPressure(generation: generation)
            }
        }
        memoryPressureSource = source
        source.activate()
    }

    /// Stops monitoring. An event queued before stopping will be ignored.
    public func stopMonitoringMemoryPressure() {
        memoryPressureGeneration &+= 1
        memoryPressureSource?.cancel()
        memoryPressureSource = nil
    }

    func handleMemoryPressure(generation: UInt64) {
        guard generation == memoryPressureGeneration, memoryPressureSource != nil else { return }
        removeAll()
    }
    #endif

    /// Releases all expired entries without changing the recency of live entries.
    public func removeExpired() {
        storage.removeExpired()
        rescheduleCleanup()
    }

    // Maintain a single timer for the earliest deadline; no polling while the
    // heap is empty. Cap very long sleeps to avoid clock deadline overflow.
    private func rescheduleCleanup() {
        guard automaticallyRemovesExpiredValues else { return }
        // An earlier wake is harmless, including when a sliding deadline moves later.
        if let scheduled, let earliest = storage.earliest, !earliest.precedes(scheduled) { return }
        if scheduled == nil && storage.earliest == nil { return }
        cleanupTask?.cancel()
        cleanupTask = nil
        scheduled = nil
        cleanupGeneration &+= 1
        guard let earliest = storage.earliest else { return }
        let instant = storage.now()
        let elapsed = earliest.start.duration(to: instant)
        let remaining = elapsed >= earliest.ttl ? .zero : earliest.ttl - elapsed
        let deadline = instant + min(remaining, .seconds(3600))
        let generation = cleanupGeneration
        scheduled = earliest
        cleanupTask = Task.detached(priority: .medium) { [weak self] in
            do {
                try await Task.sleep(until: deadline, tolerance: .zero, clock: .continuous)
            } catch {
                return
            }
            await self?.cleanupTimerFired(generation: generation)
        }
    }

    private func cleanupTimerFired(generation: UInt64) {
        guard generation == cleanupGeneration else { return }
        cleanupTask = nil
        scheduled = nil
        removeExpired()
    }
}
