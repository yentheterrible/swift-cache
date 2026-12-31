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

/// An actor-isolated LRU cache with per-entry expiration and configurable costs.
public actor SwiftCache<Key: Hashable & Sendable, Value: Sendable> {
    /// A negative count or cost limit was supplied.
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

    private var expirations: [Expiration] = []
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
        try self.init(countLimit: countLimit, costLimit: costLimit, costOfValue: costOfValue, now: { .now })
    }

    init(
        countLimit: Int, costLimit: Int,
        costOfValue: @escaping @Sendable (Value) -> Int = { _ in 1 },
        now: @escaping @Sendable () -> ContinuousClock.Instant
    ) throws {
        guard countLimit >= 0, costLimit >= 0 else { throw InvalidLimit() }
        self.countLimit = countLimit
        self.costLimit = costLimit
        self.costOfValue = costOfValue
        self.now = now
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
        guard let node = liveNode(forKey: key) else { return nil }
        remove(node)
        return node.value
    }

    /// Drops all entries without inspecting their lifetimes or changing statistics.
    public func removeAll() {
        first = nil
        last = nil
        entries.removeAll()
        expirations.removeAll()
        residentCost = 0
    }

    /// Releases all expired entries without changing the recency of live entries.
    public func removeExpired() {
        if !expirations.isEmpty { purge(at: now()) }
    }

    private func purge(at instant: ContinuousClock.Instant) {
        while let next = expirations.first, next.isDue(at: instant) {
            remove(next.node)
            counters.expirations.increment()
        }
    }

    private func liveNode(forKey key: Key) -> Node? {
        guard let node = entries[key] else { return nil }
        if let index = node.expirationIndex, expirations[index].isDue(at: now()) {
            remove(node)
            counters.expirations.increment()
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
