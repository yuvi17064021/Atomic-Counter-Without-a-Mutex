# Atomic Counter Without a Mutex

Implement `StripedCounter`, a counter that many threads increment at once with no mutex. It splits the count over several shards, each on its own cache line, and sums the shards on read.

A message-rate counter sits in the hot path of a feed handler: every packet increments it, and a monitoring thread reads it once a second. A mutex around a `long long` serialises the packet path. A single `std::atomic<long long>` is almost as bad: every core that increments pulls the same cache line away from every other core. Striping avoids this. Each thread has its own padded shard, and the reader pays the cost of summing them.

## Problem Statement

The interface:

- `explicit StripedCounter(std::size_t shardCount)`: creates `shardCount` independent shards, each initialised to zero. `shardCount >= 1`.
- `void increment(std::size_t shardHint)`: adds `1` to shard `shardHint % shardCount` with a relaxed atomic add (`std::memory_order_relaxed`). Callers pass a stable per-thread hint so different threads land on different shards. Must be safe from any number of threads concurrently, with no mutex and no CAS loop.
- `long long read() const`: sum of all shards. While increments are in flight this is a valid snapshot lower bound (eventually consistent); after all incrementing threads are joined it must be exact.
- `std::vector<long long> shardValues() const`: the per-shard counts, in shard order. Same consistency contract as `read()`.

Each shard must live on its own cache line (`alignas(64)`), or the striping is cosmetic: shards that share a line still ping-pong exactly like a single atomic. Note that `std::atomic` is neither copyable nor movable, so `std::vector<std::atomic<long long>>` will not compile into a resizable design; pick storage that is sized once.

## Examples

```cpp
[]{
    StripedCounter counter(8);
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&counter, t] {
            for (int i = 0; i < 400000; ++i) counter.increment(static_cast<std::size_t>(t));
        });
    }
    for (auto& th : threads) th.join();
    return counter.read();
}()
// 1600000  (relaxed adds, yet exact after join: no update lost)

[]{ StripedCounter counter(4); for (int i = 0; i < 10; ++i) counter.increment(static_cast<std::size_t>(i)); std::vector<long long> shards = counter.shardValues(); std::sort(shards.begin(), shards.end()); return std::tuple<long long, long long, std::vector<long long>>(counter.read(), static_cast<long long>(shards.size()), shards); }()
// (10, 4, [2, 2, 3, 3])  (hints 0..9 over 4 shards via modulo)
```

## Constraints

- `shardCount` between 1 and 64; up to 4 threads and 1.6 × 10⁶ increments per test.
- `increment` must be lock-free and wait-free: one relaxed `fetch_add`, no mutex, no CAS retry loop, no thread-local registration schemes.
- Exactness after quiescence is non-negotiable: joins give the reader a happens-before edge over every increment, so relaxed ordering loses nothing once threads are joined. The tests check exact totals and exact per-shard values after join.
- The judge can verify totals, not cache traffic: it cannot tell padded shards from false-shared ones. The editorial covers how you would measure that; an interviewer will ask.

## Solution (C++)

```cpp
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <memory>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

using namespace std;

// Striped counter: shardCount independent cache-line-padded shards.
// increment(hint) does a relaxed fetch_add on shard (hint % shardCount);
// read() and shardValues() sum/report the shards, exact once all
// incrementing threads are joined.
class StripedCounter {
private:
    // Your state here: padded shards plus the shard count.
    struct alignas(64) PaddedShard {
        atomic<long long> value{0};
    };

    size_t m_shardCount;
    unique_ptr<PaddedShard[]> m_shards;

public:
    explicit StripedCounter(size_t shardCount) {
        // Your code here. Remember std::atomic is not movable: size the
        // shard storage once. Each shard on its own cache line.
        m_shardCount = shardCount;
        m_shards = make_unique<PaddedShard[]>(shardCount);
    }

    void increment(size_t shardHint) {
        // Your code here: one relaxed fetch_add, nothing else.
        size_t idx = shardHint % m_shardCount;
        m_shards[idx].value.fetch_add(1, memory_order_relaxed);
    }

    long long read() const {
        // Your code here: sum every shard.
        long long total = 0;
        for (size_t i = 0; i < m_shardCount; i++) {
            total += m_shards[i].value.load(memory_order_relaxed);
        }
        return total;
    }

    vector<long long> shardValues() const {
        // Your code here: per-shard counts in shard order.
        vector<long long> values;
        for (size_t i = 0; i < m_shardCount; i++) {
            values.push_back(m_shards[i].value.load(memory_order_relaxed));
        }
        return values;
    }
};
```
