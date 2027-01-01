#if canImport(Darwin)
import os
#else
import Synchronization
#endif

/// A synchronous LRU cache. Expiration is checked on access, without an idle timer.
public final class LockedCache<Key: Hashable & Sendable, Value: Sendable>: Sendable {
    private typealias Storage = CacheStorage<Key, Value>
    #if canImport(Darwin)
    private let state: OSAllocatedUnfairLock<Storage>
    #else
    private let state: Mutex<Storage>
    #endif
    private let costOfValue: @Sendable (Value) -> Int

    /// Creates a cache with inclusive limits. Negative limits throw SwiftCache.InvalidLimit.
    public convenience init(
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
        guard countLimit >= 0, costLimit >= 0 else { throw SwiftCache<Key, Value>.InvalidLimit() }
        let storage = Storage(
            countLimit: countLimit, costLimit: costLimit, now: now, purgeOnRead: true, deferRelease: true
        )
        #if canImport(Darwin)
        state = OSAllocatedUnfairLock(initialState: storage)
        #else
        state = Mutex(storage)
        #endif
        self.costOfValue = costOfValue
    }

    private func access<T: Sendable>(_ body: @Sendable (inout Storage) -> T) -> T {
        let (result, retired) = state.withLock { storage in
            (body(&storage), storage.takeRetired())
        }
        withExtendedLifetime(retired) {}
        return result
    }

    /// Number of live entries.
    public var count: Int { access { $0.removeExpired(); return $0.count } }
    /// Sum of the costs of live entries.
    public var totalCost: Int { access { $0.removeExpired(); return $0.residentCost } }
    /// Lifetime counters including all currently expired entries.
    public var statistics: CacheStatistics { access { $0.removeExpired(); return $0.counters } }

    /// Returns a live value, promoting it and renewing a sliding TTL on hit.
    public func value(forKey key: Key) -> Value? {
        access { $0.value(forKey: key) }
    }

    /// Performs ordered lookups in a single critical section.
    public func values(forKeys keys: [Key]) -> [Value?] {
        access { storage in keys.map { storage.value(forKey: $0) } }
    }

    /// Inspects a value without promotion, renewal or hit/miss accounting.
    public func peek(forKey key: Key) -> Value? {
        access { $0.peek(forKey: key) }
    }

    /// Inserts with an optional fixed TTL. Rejected writes leave the cache unchanged.
    @discardableResult
    public func insert(_ value: Value, forKey key: Key, cost: Int? = nil, ttl: Duration? = nil) -> Bool {
        let cost = cost ?? costOfValue(value)
        return access { $0.insert(value, forKey: key, cost: cost, ttl: ttl, sliding: false) }
    }

    /// Inserts with a lifetime that restarts on every hit.
    @discardableResult
    public func insert(_ value: Value, forKey key: Key, cost: Int? = nil, slidingTTL: Duration) -> Bool {
        let cost = cost ?? costOfValue(value)
        return access { $0.insert(value, forKey: key, cost: cost, ttl: slidingTTL, sliding: true) }
    }

    /// Removes a key and returns its value only if live.
    @discardableResult
    public func removeValue(forKey key: Key) -> Value? {
        access { $0.removeValue(forKey: key) }
    }

    /// Clears all entries without resetting statistics.
    public func removeAll() { access { $0.removeAll() } }

    /// Reclaims expired entries.
    public func removeExpired() { access { $0.removeExpired() } }

    /// Evicts in LRU order without changing the configured limits.
    public func trim(toCount count: Int, costLimit: Int = .max) throws {
        guard count >= 0, costLimit >= 0 else { throw SwiftCache<Key, Value>.InvalidLimit() }
        access { $0.trim(toCount: count, costLimit: costLimit) }
    }
}
