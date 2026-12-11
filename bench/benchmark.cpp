#include "sparse_bitmap/sparse_bitmap.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string_view>
#include <sys/resource.h>
#include <vector>

namespace {

double elapsed_seconds(std::chrono::steady_clock::time_point start,
                       std::chrono::steady_clock::time_point end) {
    return std::chrono::duration<double>(end - start).count();
}

std::size_t peak_rss_bytes() {
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0) {
        return 0;
    }
#if defined(__APPLE__)
    return static_cast<std::size_t>(usage.ru_maxrss);
#else
    return static_cast<std::size_t>(usage.ru_maxrss) * 1024U;
#endif
}

struct Rng {
    std::uint64_t state;

    std::uint64_t next() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        return state;
    }
};

sparsebitmap::SparseBitmap build_mixed(std::uint32_t shards,
                                       std::uint32_t values_per_shard) {
    sparsebitmap::Limits limits;
    limits.shard.max_cardinality = 1ULL << 24;
    limits.shard.max_containers = 65536;
    limits.max_shards = 65536;
    sparsebitmap::SparseBitmap bitmap(limits);

    if (bitmap.insert_range(0, 1ULL << 20) != sparsebitmap::Status::ok) {
        std::cerr << "failed to build long one run\n";
        std::exit(2);
    }
    if (bitmap.insert_range(3ULL << 20, 4ULL << 20) !=
        sparsebitmap::Status::ok) {
        std::cerr << "failed to build second long one run\n";
        std::exit(2);
    }

    constexpr std::uint64_t kBitmapBase = 8ULL << 16;
    for (std::uint32_t offset = 0; offset < 65536; offset += 2) {
        if (bitmap.insert(kBitmapBase + offset) != sparsebitmap::Status::ok) {
            std::cerr << "failed to build bitmap container\n";
            std::exit(2);
        }
    }

    Rng random{0x9e3779b97f4a7c15ULL};
    for (std::uint32_t shard = 1; shard <= shards; ++shard) {
        for (std::uint32_t index = 0; index < values_per_shard; ++index) {
            const std::uint64_t high = static_cast<std::uint64_t>(shard) << 32;
            const std::uint64_t value = high ^ (random.next() & 0xffffffffULL);
            if (bitmap.insert(value) != sparsebitmap::Status::ok) {
                std::cerr << "failed to build multi-level shard\n";
                std::exit(2);
            }
        }
    }
    return bitmap;
}

std::uint64_t bench_sparse(const sparsebitmap::SparseBitmap& bitmap,
                           std::uint32_t queries,
                           std::uint64_t seed,
                           std::uint64_t domain_mask) {
    Rng random{seed};
    std::uint64_t found = 0;
    for (std::uint32_t index = 0; index < queries; ++index) {
        const std::uint64_t value = random.next() & domain_mask;
        found += bitmap.contains(value) ? 1U : 0U;
    }
    return found;
}

std::uint64_t bench_sorted(const std::vector<std::uint64_t>& values,
                           std::uint32_t queries,
                           std::uint64_t seed,
                           std::uint64_t domain_mask) {
    Rng random{seed};
    std::uint64_t found = 0;
    for (std::uint32_t index = 0; index < queries; ++index) {
        const std::uint64_t value = random.next() & domain_mask;
        const auto position =
            std::lower_bound(values.begin(), values.end(), value);
        found += (position != values.end() && *position == value) ? 1U : 0U;
    }
    return found;
}

}  // namespace

int main(int argc, char** argv) {
    bool quick = false;
    bool enforce = false;
    for (int index = 1; index < argc; ++index) {
        const std::string_view argument(argv[index]);
        quick = quick || argument == "--quick";
        enforce = enforce || argument == "--enforce-targets";
    }

    const std::uint32_t shards = quick ? 64U : 256U;
    const std::uint32_t values_per_shard = quick ? 1024U : 4096U;
    const std::uint32_t queries = quick ? 1000000U : 5000000U;

    const auto build_start = std::chrono::steady_clock::now();
    auto bitmap = build_mixed(shards, values_per_shard);
    const auto build_end = std::chrono::steady_clock::now();

    const auto card = bitmap.cardinality();
    const auto stats = bitmap.stats();

    const auto serialize_start = std::chrono::steady_clock::now();
    auto encoded = bitmap.serialize();
    const auto serialize_end = std::chrono::steady_clock::now();

    sparsebitmap::SparseBitmap restored(bitmap.limits());
    std::string error;
    const auto parse_start = std::chrono::steady_clock::now();
    const auto status =
        sparsebitmap::SparseBitmap::deserialize(encoded, restored, &error);
    const auto parse_end = std::chrono::steady_clock::now();
    if (status != sparsebitmap::Status::ok) {
        std::cerr << "deserialize failed: " << error << '\n';
        return 1;
    }
    const bool exact_restore = restored == bitmap;
    const std::size_t encoded_size = encoded.size();
    encoded.clear();
    encoded.shrink_to_fit();

    const auto values = bitmap.values();
    if (values.size() != card) {
        std::cerr << "enumeration cardinality mismatch: " << values.size()
                  << " != " << card << '\n';
        return 1;
    }

    constexpr std::uint32_t kWarmupQueries = 100000;
    constexpr std::uint64_t kSeed = 0xd1b54a32d192ed03ULL;
    constexpr std::uint64_t kDomainMask = (1ULL << 32) - 1U;
    const auto warm_sparse = bench_sparse(bitmap, kWarmupQueries, kSeed,
                                          kDomainMask);
    const auto warm_sorted = bench_sorted(values, kWarmupQueries, kSeed,
                                          kDomainMask);

    const auto sparse_start = std::chrono::steady_clock::now();
    const auto sparse_found =
        bench_sparse(bitmap, queries, kSeed, kDomainMask);
    const auto sparse_end = std::chrono::steady_clock::now();

    const auto sorted_start = std::chrono::steady_clock::now();
    const auto sorted_found =
        bench_sorted(values, queries, kSeed, kDomainMask);
    const auto sorted_end = std::chrono::steady_clock::now();

    const double sparse_seconds =
        elapsed_seconds(sparse_start, sparse_end);
    const double sorted_seconds =
        elapsed_seconds(sorted_start, sorted_end);
    const double sparse_qps = queries / sparse_seconds;
    const double sorted_qps = queries / sorted_seconds;
    const double ratio = sparse_qps / sorted_qps;
    const double rss_mb =
        static_cast<double>(peak_rss_bytes()) / (1024.0 * 1024.0);

    std::cout << "cardinality: " << card << '\n'
              << "shards: " << stats.shard_count << '\n'
              << "containers: " << stats.container_count << " (array "
              << stats.array_containers << ", bitmap "
              << stats.bitmap_containers << ", run "
              << stats.run_containers << ")\n"
              << "estimated payload: "
              << static_cast<double>(stats.estimated_memory_bytes) /
                     (1024.0 * 1024.0)
              << " MiB\n"
              << "serialized: "
              << static_cast<double>(encoded_size) / (1024.0 * 1024.0)
              << " MiB\n"
              << "peak rss: " << rss_mb << " MiB\n"
              << "restore: " << (exact_restore ? "exact" : "mismatch") << '\n'
              << "build: " << elapsed_seconds(build_start, build_end) << " s\n"
              << "serialize: "
              << elapsed_seconds(serialize_start, serialize_end) << " s\n"
              << "parse: " << elapsed_seconds(parse_start, parse_end) << " s\n"
              << "sparse queries: " << sparse_qps / 1e6 << " Mops/s\n"
              << "sorted baseline: " << sorted_qps / 1e6 << " Mops/s\n"
              << "throughput ratio: " << ratio * 100.0 << "%\n"
              << "query checksum: "
              << (sparse_found ^ sorted_found ^ warm_sparse ^ warm_sorted)
              << '\n';

    if (!exact_restore) {
        return 1;
    }
    if (enforce && rss_mb > 192.0) {
        std::cerr << "peak RSS target exceeded\n";
        return 1;
    }
    if (enforce && ratio < 0.70) {
        std::cerr << "query throughput fell below 70% of baseline\n";
        return 1;
    }
    return 0;
}
