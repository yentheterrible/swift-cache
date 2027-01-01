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

// Promotion touches only these small, fixed-size links, regardless of value size.
private struct Links: Sendable {
    var previous: Int?
    var next: Int?
}

/// Mutable state owned either by the actor or by the synchronous cache's lock.
struct CacheStorage<Key: Hashable & Sendable, Value: Sendable>: Sendable {
    private struct Entry: Sendable {
        let key: Key
        let value: Value
        let cost: Int
        var expirationIndex: Int?
    }

    struct Expiration: Sendable {
        let slot: Int
        var start: ContinuousClock.Instant
        let ttl: Duration
        let sliding: Bool

        func isDue(at instant: ContinuousClock.Instant) -> Bool {
            start.duration(to: instant) >= ttl
        }

        func precedes(_ other: Self) -> Bool {
            // Compare start + ttl without constructing potentially overflowing deadlines.
            start.duration(to: other.start) > ttl - other.ttl
        }
    }

    let countLimit: Int
    let costLimit: Int
    let now: @Sendable () -> ContinuousClock.Instant
    let purgeOnRead: Bool
    let deferRelease: Bool
    private var entries: [Key: Int] = [:]
    private var slots: [Entry?] = []
    private var links: [Links] = []
    private var free: [Int] = []
    private var first: Int?
    private var last: Int?
    private var expirations: [Expiration] = []
    private(set) var residentCost = 0
    private(set) var counters = CacheStatistics()
    private var retired: [Entry?] = []

    init(
        countLimit: Int, costLimit: Int, now: @escaping @Sendable () -> ContinuousClock.Instant,
        purgeOnRead: Bool, deferRelease: Bool
    ) {
        self.countLimit = countLimit
        self.costLimit = costLimit
        self.now = now
        self.purgeOnRead = purgeOnRead
        self.deferRelease = deferRelease
    }

    var count: Int { entries.count }
    var slotCount: Int { slots.count }
    var earliest: Expiration? { expirations.first }

    // Keep user-defined destructors out of the synchronous cache's critical section.
    mutating func takeRetired() -> some Sendable {
        let old = retired
        retired = []
        return old
    }

    mutating func value(forKey key: Key) -> Value? {
        guard let slot = liveSlot(forKey: key, renew: true) else {
            counters.misses.increment()
            return nil
        }
        counters.hits.increment()
        if first != slot {
            unlink(slot)
            prepend(slot)
        }
        return slots[slot]!.value
    }

    mutating func peek(forKey key: Key) -> Value? {
        guard let slot = liveSlot(forKey: key) else { return nil }
        return slots[slot]!.value
    }

    mutating func insert(_ value: Value, forKey key: Key, cost: Int, ttl: Duration?, sliding: Bool) -> Bool {
        guard countLimit > 0, cost >= 0, cost <= costLimit else { return false }
        if let ttl, ttl <= .zero { return false }
        let instant = ttl != nil || !expirations.isEmpty ? now() : nil
        if let instant { purge(at: instant) }
        if let old = entries[key] { remove(old) }
        // Make room before adding, even when costLimit is Int.max.
        evict(toCount: countLimit - 1, costLimit: costLimit - cost)

        let slot = free.popLast() ?? slots.count
        let entry = Entry(key: key, value: value, cost: cost)
        if slot == slots.count {
            slots.append(entry)
            links.append(Links())
        } else {
            slots[slot] = entry
        }
        entries[key] = slot
        prepend(slot)
        residentCost += cost
        if let ttl, let instant {
            slots[slot]!.expirationIndex = expirations.count
            expirations.append(Expiration(slot: slot, start: instant, ttl: ttl, sliding: sliding))
            siftUp(from: expirations.count - 1)
        }
        return true
    }

    mutating func removeValue(forKey key: Key) -> Value? {
        guard let slot = liveSlot(forKey: key) else { return nil }
        let value = slots[slot]!.value
        remove(slot)
        return value
    }

    mutating func removeAll() {
        if deferRelease { retired = slots }
        first = nil
        last = nil
        slots.removeAll()
        links.removeAll()
        free.removeAll()
        entries.removeAll()
        expirations.removeAll()
        residentCost = 0
    }

    mutating func trim(toCount count: Int, costLimit: Int) {
        removeExpired()
        evict(toCount: count, costLimit: costLimit)
    }

    private mutating func evict(toCount count: Int, costLimit: Int) {
        while entries.count > count || residentCost > costLimit {
            guard let victim = last else { preconditionFailure("Missing LRU entry") }
            remove(victim)
            counters.evictions.increment()
        }
    }

    mutating func removeExpired() {
        if !expirations.isEmpty { purge(at: now()) }
    }

    private mutating func purge(at instant: ContinuousClock.Instant) {
        while let next = expirations.first, next.isDue(at: instant) {
            remove(next.slot)
            counters.expirations.increment()
        }
    }

    private mutating func liveSlot(forKey key: Key, renew: Bool = false) -> Int? {
        guard !expirations.isEmpty else { return entries[key] }
        let instant = now()
        if purgeOnRead { purge(at: instant) }
        guard let slot = entries[key] else { return nil }
        if let index = slots[slot]!.expirationIndex {
            if !purgeOnRead && expirations[index].isDue(at: instant) {
                remove(slot)
                counters.expirations.increment()
                return nil
            }
            if renew && expirations[index].sliding {
                expirations[index].start = instant
                // A monotonic clock can only move this deadline later.
                siftDown(from: index)
            }
        }
        return slot
    }

    private mutating func remove(_ slot: Int) {
        let entry = slots[slot]!
        if let index = entry.expirationIndex { unschedule(at: index) }
        unlink(slot)
        entries[entry.key] = nil
        residentCost -= entry.cost
        if deferRelease { retired.append(entry) }
        slots[slot] = nil
        free.append(slot)
    }

    private mutating func unlink(_ slot: Int) {
        let previous = links[slot].previous
        let next = links[slot].next
        if let previous { links[previous].next = next } else { first = next }
        if let next { links[next].previous = previous } else { last = previous }
    }

    private mutating func prepend(_ slot: Int) {
        links[slot].previous = nil
        links[slot].next = first
        if let first { links[first].previous = slot } else { last = slot }
        first = slot
    }

    // Indexed min-heap. Removing an entry also removes its deadline, even on replacement.
    private mutating func swapExpirations(_ a: Int, _ b: Int) {
        expirations.swapAt(a, b)
        slots[expirations[a].slot]!.expirationIndex = a
        slots[expirations[b].slot]!.expirationIndex = b
    }

    private mutating func siftUp(from index: Int) {
        var child = index
        while child > 0 {
            let parent = (child - 1) / 2
            guard expirations[child].precedes(expirations[parent]) else { break }
            swapExpirations(child, parent)
            child = parent
        }
    }

    private mutating func unschedule(at index: Int) {
        let replacement = expirations.removeLast()
        guard index < expirations.count else { return }
        expirations[index] = replacement
        slots[replacement.slot]!.expirationIndex = index
        if index > 0, replacement.precedes(expirations[(index - 1) / 2]) {
            siftUp(from: index)
            return
        }

        siftDown(from: index)
    }

    private mutating func siftDown(from index: Int) {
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
