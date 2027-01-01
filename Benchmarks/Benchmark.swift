import Foundation
import SwiftCache

@main
struct Benchmark {
    static let operations = 100_000
    static let capacity = 4_096
    static let workers = 8

    static func measure(_ label: String, _ work: @Sendable () async -> Void) async {
        let elapsed = await ContinuousClock().measure { await work() }
        let (seconds, attoseconds) = elapsed.components
        let ns = Double(seconds) * 1e9 + Double(attoseconds) / 1e9
        print("\(label): \(Int(ns / Double(operations) + 0.5)) ns/op")
    }

    static func main() async throws {
        print("\(operations) operations per workload, bounded cache capacity \(capacity), \(workers) tasks")
        let growing = try SwiftCache<Int, Int>(countLimit: operations)
        await measure("Insertion") {
            for i in 0..<operations {
                await growing.insert(i, forKey: i)
            }
        }
        let size = await growing.count
        precondition(size == operations)
        await growing.removeAll()

        let cache = try SwiftCache<Int, Int>(countLimit: capacity)
        for i in 0..<capacity {
            await cache.insert(i, forKey: i)
        }
        await measure("Lookup") {
            for i in 0..<operations {
                _ = await cache.value(forKey: i % capacity)
            }
        }
        // NSCache is an advisory-limit baseline, not an exact LRU implementation.
        let foundation = NSCache<NSNumber, NSNumber>()
        foundation.countLimit = capacity
        let keys = (0..<capacity).map { NSNumber(value: $0) }
        for key in keys { foundation.setObject(key, forKey: key) }
        var foundationHits = 0
        let elapsed = ContinuousClock().measure {
            for i in 0..<operations {
                if foundation.object(forKey: keys[i % capacity]) != nil { foundationHits += 1 }
            }
        }
        let components = elapsed.components
        let ns = Double(components.seconds) * 1e9 + Double(components.attoseconds) / 1e9
        print("NSCache lookup (preboxed, synchronous): \(Int(ns / Double(operations) + 0.5)) ns/op (\(foundationHits)/\(operations) hits)")

        await measure("Insertion with eviction") {
            for i in 0..<operations {
                await cache.insert(i, forKey: i + capacity)
            }
        }
        let stats = await cache.statistics
        precondition(stats.hits == operations && stats.evictions == operations)

        for batch in [false, true] {
            await measure(batch ? "Concurrent mixed (batched)" : "Concurrent mixed") {
                await withTaskGroup(of: Void.self) { group in
                    for worker in 0..<workers {
                        group.addTask {
                            func key(_ i: Int) -> Int { operations + (i * 31 + worker) % capacity }
                            for i in stride(from: 0, to: operations / workers, by: 4) {
                                await cache.insert(i, forKey: key(i))
                                if batch {
                                    _ = await cache.values(forKeys: [key(i + 1), key(i + 2), key(i + 3)])
                                } else {
                                    for j in 1...3 { _ = await cache.value(forKey: key(i + j)) }
                                }
                            }
                        }
                    }
                }
            }
        }
        let final = await cache.statistics
        let expectedHits = operations + 2 * (operations * 3 / 4)
        precondition(final.hits == UInt64(expectedHits))

        await cache.removeAll()
        await measure("TTL insertion with eviction") {
            for i in 0..<operations {
                await cache.insert(i, forKey: i, ttl: .seconds(3600 + i % 31))
            }
        }
        let timed = await cache.statistics
        precondition(timed.evictions - final.evictions == UInt64(operations - capacity))

        let growingSync = try LockedCache<Int, Int>(countLimit: operations)
        await measure("Locked insertion") {
            for i in 0..<operations { growingSync.insert(i, forKey: i) }
        }
        precondition(growingSync.count == operations)
        growingSync.removeAll()
        let locked = try LockedCache<Int, Int>(countLimit: capacity)
        for i in 0..<capacity { locked.insert(i, forKey: i) }
        await measure("Locked lookup") {
            for i in 0..<operations { _ = locked.value(forKey: i % capacity) }
        }
        await measure("Locked insertion with eviction") {
            for i in 0..<operations { locked.insert(i, forKey: i + capacity) }
        }
        precondition(locked.statistics.hits == operations && locked.statistics.evictions == operations)
        await measure("Locked concurrent mixed") {
            await withTaskGroup(of: Void.self) { group in
                for worker in 0..<workers {
                    group.addTask {
                        for i in 0..<(operations / workers) {
                            let key = operations + (i * 31 + worker) % capacity
                            if i.isMultiple(of: 4) {
                                locked.insert(i, forKey: key)
                            } else {
                                _ = locked.value(forKey: key)
                            }
                        }
                    }
                }
            }
        }
        precondition(locked.statistics.hits == operations + operations * 3 / 4)
        locked.removeAll()
        await measure("Locked TTL insertion with eviction") {
            for i in 0..<operations {
                locked.insert(i, forKey: i, ttl: .seconds(3600 + i % 31))
            }
        }
        precondition(locked.statistics.evictions == 2 * operations - capacity)
    }
}
