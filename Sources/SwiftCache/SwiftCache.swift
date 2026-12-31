#if os(macOS)
// Import the Foundation overlay for Dispatch source Objective-C metadata on Swift 6.1.
import Foundation
#endif

/// Lifetime counters for one cache. Each counter saturates at UInt64.max.
public struct CacheStatistics: Sendable, Equatable {
    /// Successful lookups, including individual batch hits.
    public fileprivate(set) var hits: UInt64 = 0
    /// Lookups of absent or expired keys.
    public fileprivate(set) var misses: UInt64 = 0
    /// Live entries discarded to meet a limit.
    public fileprivate(set) var evictions: UInt64 = 0
    /// Entries discovered to have expired, excluding bulk clears.
    public fileprivate(set) var expirations: UInt64 = 0
}

private extension UInt64 {
    mutating func increment() {
        if self < .max { self += 1 }
    }
}

private enum LoadContext {
    // Preserve the current loader in each cache across nested loader calls.
    @TaskLocal static var loaders: [ObjectIdentifier: UInt64] = [:]
}

/// An actor-isolated LRU cache with per-entry expiration and configurable costs.
public actor SwiftCache<Key: Hashable & Sendable, Value: Sendable> {
    /// A negative limit was supplied.
    public struct InvalidLimit: Error {}

    private final class Node {
        let key: Key
        let value: Value
        let cost: Int
        var expirationIndex: Int?

        // The dictionary owns all nodes. Weak links also avoid recursive teardown.
        weak var previous: Node?
        weak var next: Node?

        init(key: Key, value: Value, cost: Int) {
            self.key = key
            self.value = value
            self.cost = cost
        }
    }

    private struct Expiration {
        let node: Node
        let start: ContinuousClock.Instant
        let ttl: Duration

        func isDue(at instant: ContinuousClock.Instant) -> Bool {
            start.duration(to: instant) >= ttl
        }

        func precedes(_ other: Self) -> Bool {
            // Compare start + ttl without constructing potentially overflowing deadlines.
            start.duration(to: other.start) > ttl - other.ttl
        }
    }

    /// A load could not start or join the requested work.
    public enum LoadError: Error, Equatable {
        /// Waiting would create a loader dependency cycle.
        case recursiveLoad
        /// All available loader slots are in use.
        case limitExceeded
    }

    private struct Waiter {
        let parent: UInt64?
        let continuation: CheckedContinuation<Value, any Error>
    }

    // Invalidated loads still occupy a slot and serve their existing waiters.
    private let loadLimit: Int
    private var pendingLoads: [Key: UInt64] = [:]
    private var activeLoads: [UInt64: [UInt64: Waiter]] = [:]
    private var nextID: UInt64 = 0
    private var expirations: [Expiration] = []
    private let automaticallyRemovesExpiredValues: Bool
    private var cleanupTask: Task<Void, Never>?
    private weak var scheduledNode: Node?
    private var cleanupGeneration: UInt64 = 0

    #if os(macOS)
    private var memoryPressureSource: (any DispatchSourceMemoryPressure)?
    private var memoryPressureGeneration: UInt64 = 0
    #endif
    private let costOfValue: @Sendable (Value) -> Int
    private let countLimit: Int
    private let costLimit: Int
    private let now: @Sendable () -> ContinuousClock.Instant
    private var entries: [Key: Node] = [:]
    private var first: Node?
    private var last: Node?

    private var residentCost = 0
    private var counters = CacheStatistics()

    /// Number of live entries.
    public var count: Int {
        removeExpired()
        return entries.count
    }

    /// Sum of the costs of live entries.
    public var totalCost: Int {
        removeExpired()
        return residentCost
    }

    /// Lifetime counters after accounting for all currently expired entries.
    public var statistics: CacheStatistics {
        removeExpired()
        return counters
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
        self.countLimit = countLimit
        self.costLimit = costLimit
        self.costOfValue = costOfValue
        self.automaticallyRemovesExpiredValues = automaticallyRemovesExpiredValues
        self.now = now
    }

    deinit {
        cleanupTask?.cancel()
        #if os(macOS)
        memoryPressureSource?.cancel()
        #endif
    }

    /// Returns a live value and promotes it to most recently used. Records a hit or miss.
    public func value(forKey key: Key) -> Value? {
        guard let node = liveNode(forKey: key) else {
            counters.misses.increment()
            return nil
        }
        counters.hits.increment()
        if node !== first {
            unlink(node)
            prepend(node)
        }
        return node.value
    }

    /// Returns a cached value or shares one asynchronous load for this key.
    ///
    /// The first caller supplies the loader, cost and lifetime. Cancelling one waiter
    /// does not cancel the shared work. Explicit writes and removals invalidate a pending
    /// load without affecting its existing waiters. Failed loads are never cached.
    public func value(
        forKey key: Key, cost: Int? = nil, ttl: Duration? = nil,
        orInsert load: @escaping @Sendable () async throws -> Value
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

        let result: Value = try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let waiter = Waiter(parent: parent, continuation: continuation)
                if activeLoads[id] != nil {
                    activeLoads[id]?[waiterID] = waiter
                    return
                }
                pendingLoads[key] = id
                activeLoads[id] = [waiterID: waiter]
                var context = LoadContext.loaders
                context[ObjectIdentifier(self)] = id
                Task.detached { [weak self, context] in
                    let outcome: Result<Value, any Error>
                    do {
                        outcome = .success(try await LoadContext.$loaders.withValue(context) {
                            try await load()
                        })
                    } catch {
                        outcome = .failure(error)
                    }
                    await self?.finishLoad(id, forKey: key, cost: cost, ttl: ttl, result: outcome)
                }
            }
        } onCancel: {
            Task { await self.cancelWaiter(waiterID, for: id) }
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
            guard seen.insert(id).inserted, let waiters = activeLoads[id] else { continue }
            for waiter in waiters.values {
                if let caller = waiter.parent { stack.append(caller) }
            }
        }
        return false
    }

    private func cancelWaiter(_ waiterID: UInt64, for id: UInt64) {
        let waiter = activeLoads[id]?.removeValue(forKey: waiterID)
        waiter?.continuation.resume(throwing: CancellationError())
    }

    private func finishLoad(
        _ id: UInt64, forKey key: Key, cost: Int?, ttl: Duration?, result: Result<Value, any Error>
    ) {
        guard let waiters = activeLoads.removeValue(forKey: id) else { return }
        if pendingLoads[key] == id {
            pendingLoads[key] = nil
            if case let .success(value) = result {
                insert(value, forKey: key, cost: cost, ttl: ttl)
            }
        }
        for waiter in waiters.values { waiter.continuation.resume(with: result) }
    }

    /// Looks up keys in order in one actor call, recording each hit or miss, including duplicates.
    public func values(forKeys keys: [Key]) -> [Value?] {
        keys.map { value(forKey: $0) }
    }

    /// Returns a live value without promotion or hit/miss accounting. Removes expired entries on access.
    public func peek(forKey key: Key) -> Value? {
        liveNode(forKey: key)?.value
    }

    /// Stores a most recently used value, optionally expiring after a fixed lifetime.
    /// Returns false without changes for a zero count limit, negative or oversized cost, or nonpositive TTL.
    /// Reclaims all due entries before evicting any live entries.
    @discardableResult
    public func insert(_ value: Value, forKey key: Key, cost: Int? = nil, ttl: Duration? = nil) -> Bool {
        guard countLimit > 0 else { return false }
        if let ttl, ttl <= .zero { return false }
        let cost = cost ?? costOfValue(value)
        guard cost >= 0, cost <= costLimit else { return false }

        pendingLoads[key] = nil
        defer { rescheduleCleanup() }
        let instant = now()
        purge(at: instant)
        if let old = entries[key] { remove(old) }
        // Make room before adding, even when costLimit is Int.max.
        while entries.count >= countLimit || residentCost > costLimit - cost {
            guard let victim = last else { preconditionFailure("Missing LRU entry") }
            remove(victim)
            counters.evictions.increment()
        }

        let node = Node(key: key, value: value, cost: cost)
        entries[key] = node
        prepend(node)
        residentCost += cost
        if let ttl {
            node.expirationIndex = expirations.count
            expirations.append(Expiration(node: node, start: instant, ttl: ttl))
            siftUp(from: expirations.count - 1)
        }
        return true
    }

    /// Removes a key and returns its value only if still live.
    @discardableResult
    public func removeValue(forKey key: Key) -> Value? {
        pendingLoads[key] = nil
        defer { rescheduleCleanup() }
        guard let node = liveNode(forKey: key) else { return nil }
        remove(node)
        return node.value
    }

    /// Drops all entries without inspecting their lifetimes or changing statistics.
    public func removeAll() {
        pendingLoads.removeAll()
        first = nil
        last = nil
        entries.removeAll()
        expirations.removeAll()
        residentCost = 0
        rescheduleCleanup()
    }

    /// Evicts least recently used live entries until the supplied limits are met.
    /// The original insertion limits remain unchanged.
    public func trim(toCount count: Int, costLimit: Int = .max) throws {
        guard count >= 0, costLimit >= 0 else { throw InvalidLimit() }
        defer { rescheduleCleanup() }
        purge(at: now())
        while entries.count > count || residentCost > costLimit {
            guard let victim = last else { break }
            remove(victim)
            counters.evictions.increment()
        }
    }

    #if os(macOS)
    /// Opt in to clearing the cache on macOS warning or critical memory pressure.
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

    private func handleMemoryPressure(generation: UInt64) {
        guard generation == memoryPressureGeneration, memoryPressureSource != nil else { return }
        removeAll()
    }
    #endif

    /// Releases all expired entries without changing the recency of live entries.
    public func removeExpired() {
        if !expirations.isEmpty { purge(at: now()) }
        rescheduleCleanup()
    }

    // Maintain a single timer for the earliest deadline; no polling while the
    // heap is empty. Cap very long sleeps to avoid clock deadline overflow.
    private func rescheduleCleanup() {
        guard automaticallyRemovesExpiredValues else { return }
        if let earliest = expirations.first, scheduledNode === earliest.node, cleanupTask != nil {
            return
        }
        cleanupTask?.cancel()
        cleanupTask = nil
        scheduledNode = nil
        cleanupGeneration &+= 1
        guard let earliest = expirations.first else { return }
        let instant = now()
        let elapsed = earliest.start.duration(to: instant)
        let remaining = elapsed >= earliest.ttl ? .zero : earliest.ttl - elapsed
        let deadline = instant + min(remaining, .seconds(3600))
        let generation = cleanupGeneration
        scheduledNode = earliest.node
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
        scheduledNode = nil
        removeExpired()
    }

    private func purge(at instant: ContinuousClock.Instant) {
        while let next = expirations.first, next.isDue(at: instant) {
            remove(next.node)
            counters.expirations.increment()
        }
    }

    private func liveNode(forKey key: Key) -> Node? {
        if automaticallyRemovesExpiredValues {
            if let earliest = expirations.first {
                let instant = now()
                if earliest.isDue(at: instant) {
                    purge(at: instant)
                    rescheduleCleanup()
                }
            }
            return entries[key]
        }
        guard let node = entries[key] else { return nil }
        if let index = node.expirationIndex, expirations[index].isDue(at: now()) {
            remove(node)
            counters.expirations.increment()
            rescheduleCleanup()
            return nil
        }
        return node
    }

    private func remove(_ node: Node) {
        if let index = node.expirationIndex { unschedule(at: index) }
        unlink(node)
        entries[node.key] = nil
        residentCost -= node.cost
    }

    private func unlink(_ node: Node) {
        let previous = node.previous
        let next = node.next
        if let previous { previous.next = next } else { first = next }
        if let next { next.previous = previous } else { last = previous }
        node.previous = nil
        node.next = nil
    }

    private func prepend(_ node: Node) {
        node.next = first
        first?.previous = node
        first = node
        if last == nil { last = node }
    }

    // Indexed min-heap. Removing an entry also removes its deadline, even on replacement.
    private func swapExpirations(_ a: Int, _ b: Int) {
        expirations.swapAt(a, b)
        expirations[a].node.expirationIndex = a
        expirations[b].node.expirationIndex = b
    }

    private func siftUp(from index: Int) {
        var child = index
        while child > 0 {
            let parent = (child - 1) / 2
            guard expirations[child].precedes(expirations[parent]) else { break }
            swapExpirations(child, parent)
            child = parent
        }
    }

    private func unschedule(at index: Int) {
        let replacement = expirations.removeLast()
        guard index < expirations.count else { return }
        expirations[index] = replacement
        replacement.node.expirationIndex = index
        if index > 0, replacement.precedes(expirations[(index - 1) / 2]) {
            siftUp(from: index)
            return
        }

        var parent = index
        while parent < expirations.count / 2 {
            var child = parent * 2 + 1
            if child + 1 < expirations.count, expirations[child + 1].precedes(expirations[child]) {
                child += 1
            }
            guard expirations[child].precedes(expirations[parent]) else { break }
            swapExpirations(child, parent)
            parent = child
        }
    }
}
