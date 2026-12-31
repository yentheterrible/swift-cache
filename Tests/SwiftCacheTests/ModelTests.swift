import SwiftCache
import Testing

@Test func randomizedOperationsMatchArrayModel() async throws {
    let cache = try SwiftCache<Int, Int>(countLimit: 6, costLimit: 15)
    await exercise(cache)
}

private func exercise(_ cache: isolated SwiftCache<Int, Int>) {
    var state: UInt64 = 0x5eed
    func draw(_ bound: Int) -> Int {
        state = state &* 6_364_136_223_846_793_005 &+ 1
        return Int(state >> 32) % bound
    }

    // Oldest first. Recompute cost from scratch independently of the cache.
    var model: [(key: Int, value: Int, cost: Int)] = []
    var evictions = 0
    for step in 0..<5_000 {
        let key = draw(12)
        let index = model.firstIndex { $0.key == key }
        switch draw(100) {
        case 0..<55:
            let cost = draw(8)
            if let index { model.remove(at: index) }
            model.append((key, step, cost))
            while model.count > 6 || model.reduce(0, { $0 + $1.cost }) > 15 {
                model.removeFirst()
                evictions += 1
            }
            let inserted = cache.insert(step, forKey: key, cost: cost)
            #expect(inserted)
        case 55..<85:
            let expected = index.map { model.remove(at: $0) }
            if let expected { model.append(expected) }
            #expect(cache.value(forKey: key) == expected?.value)
        case 85..<99:
            let expected = index.map { model.remove(at: $0).value }
            #expect(cache.removeValue(forKey: key) == expected)
        default:
            model.removeAll()
            cache.removeAll()
        }

        #expect(cache.count == model.count)
        #expect(cache.totalCost == model.reduce(0, { $0 + $1.cost }))
        #expect(cache.statistics.evictions == evictions)
        for entry in model {
            #expect(cache.peek(forKey: entry.key) == entry.value)
        }
    }
}
