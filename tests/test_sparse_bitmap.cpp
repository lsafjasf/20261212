#include "sparse_bitmap/sparse_bitmap.h"

#include <cstdint>
#include <iostream>
#include <limits>
#include <random>
#include <set>
#include <string>
#include <vector>

namespace {

int failures = 0;

void check(bool condition, const std::string& message) {
    if (!condition) {
        ++failures;
        std::cerr << "FAIL: " << message << '\n';
    }
}

void check_status(sparsebitmap::Status actual,
                  sparsebitmap::Status expected,
                  const std::string& message) {
    if (actual != expected) {
        ++failures;
        std::cerr << "FAIL: " << message << " (got "
                  << sparsebitmap::status_message(actual) << ", expected "
                  << sparsebitmap::status_message(expected) << ")\n";
    }
}

void write_u32(std::vector<std::uint8_t>& bytes,
               std::size_t offset,
               std::uint32_t value) {
    for (unsigned shift = 0; shift < 32; shift += 8) {
        bytes[offset++] = static_cast<std::uint8_t>(value >> shift);
    }
}

std::uint32_t read_u32(const std::vector<std::uint8_t>& bytes,
                       std::size_t offset) {
    std::uint32_t value = 0;
    for (unsigned shift = 0; shift < 32; shift += 8) {
        value |= static_cast<std::uint32_t>(bytes[offset++]) << shift;
    }
    return value;
}

sparsebitmap::SparseBitmap round_trip(const sparsebitmap::SparseBitmap& input,
                                      const sparsebitmap::Limits& limits) {
    const std::vector<std::uint8_t> encoded = input.serialize();
    sparsebitmap::SparseBitmap output(limits);
    std::string error;
    const auto status =
        sparsebitmap::SparseBitmap::deserialize(encoded, output, &error);
    check_status(status, sparsebitmap::Status::ok, "round-trip status " + error);
    return output;
}

void test_basic_and_long_runs() {
    sparsebitmap::Limits limits;
    limits.shard.max_cardinality = 1ULL << 24;
    sparsebitmap::SparseBitmap bitmap(limits);

    check_status(bitmap.insert(0), sparsebitmap::Status::ok, "insert zero");
    check_status(bitmap.insert(65535), sparsebitmap::Status::ok, "insert edge");
    check_status(bitmap.insert(65536), sparsebitmap::Status::ok,
                 "insert next container");
    check_status(bitmap.insert(UINT64_MAX), sparsebitmap::Status::ok,
                 "insert max value");
    check_status(bitmap.insert_range(1000, 200000),
                 sparsebitmap::Status::ok, "insert long run");

    check(bitmap.cardinality() == 2 + 199000, "long-run cardinality");
    check(bitmap.contains(1000), "long-run first");
    check(bitmap.contains(199999), "long-run last");
    check(!bitmap.contains(999), "zero before run");
    check(!bitmap.contains(200000), "zero after run");
    check(bitmap.contains(UINT64_MAX), "max value retained");

    const auto stats = bitmap.stats();
    check(stats.shard_count == 2, "multi-level shard count");
    check(stats.run_containers > 0, "run container selected");
    check(stats.cardinality == bitmap.cardinality(), "stats cardinality");
}

void test_all_container_shapes() {
    sparsebitmap::Limits limits;
    limits.shard.max_cardinality = 1ULL << 20;
    limits.shard.max_containers = 64;
    limits.max_shards = 16;
    sparsebitmap::SparseBitmap bitmap(limits);

    for (std::uint64_t value : {10ULL, 20ULL, 30ULL}) {
        check_status(bitmap.insert(value), sparsebitmap::Status::ok,
                     "insert array value");
    }
    check_status(bitmap.insert_range(100000, 200000),
                 sparsebitmap::Status::ok, "insert run container");

    const std::uint64_t bitmap_base = 4ULL << 16;
    for (std::uint32_t offset = 0; offset < 65536; offset += 2) {
        check_status(bitmap.insert(bitmap_base + offset),
                     sparsebitmap::Status::ok, "insert bitmap pattern");
    }

    for (std::uint64_t shard = 1; shard <= 8; ++shard) {
        const std::uint64_t value = (shard << 32) | (shard << 16) | shard;
        check_status(bitmap.insert(value), sparsebitmap::Status::ok,
                     "insert multi-level value");
    }

    const auto stats = bitmap.stats();
    check(stats.array_containers > 0, "array container present");
    check(stats.run_containers > 0, "run container present");
    check(stats.bitmap_containers > 0, "bitmap container present");
    check(stats.shard_count == 9, "multi-level shard count");
    check(bitmap.contains(bitmap_base + 2), "bitmap pattern present");
    check(!bitmap.contains(bitmap_base + 1), "bitmap pattern gap");
    const auto restored = round_trip(bitmap, limits);
    check(restored == bitmap, "all-container-shape round trip");
    check(restored.stats().bitmap_containers == stats.bitmap_containers,
          "bitmap container preserved by serialization");
}

void test_budgets_are_atomic() {
    sparsebitmap::Limits limits;
    limits.shard.max_cardinality = 10;
    limits.shard.max_containers = 2;
    limits.max_shards = 1;

    sparsebitmap::SparseBitmap cardinality_bitmap(limits);
    check_status(cardinality_bitmap.insert_range(0, 11),
                 sparsebitmap::Status::shard_cardinality_exceeded,
                 "range cardinality budget");
    check(cardinality_bitmap.cardinality() == 0,
          "range budget failure is atomic");

    for (std::uint64_t value = 0; value < 10; ++value) {
        check_status(cardinality_bitmap.insert(value * 2),
                     sparsebitmap::Status::ok, "fill cardinality budget");
    }
    check_status(cardinality_bitmap.insert(100),
                 sparsebitmap::Status::shard_cardinality_exceeded,
                 "single value over cardinality budget");
    check(cardinality_bitmap.cardinality() == 10,
          "single-value budget failure leaves state intact");

    sparsebitmap::Limits container_limits;
    container_limits.shard.max_cardinality = 1ULL << 20;
    container_limits.shard.max_containers = 2;
    container_limits.max_shards = 1;
    sparsebitmap::SparseBitmap container_bitmap(container_limits);
    check_status(container_bitmap.insert_range(0, 10),
                 sparsebitmap::Status::ok, "first container");
    check_status(container_bitmap.insert_range(1ULL << 16, (1ULL << 16) + 10),
                 sparsebitmap::Status::ok, "second container");
    check_status(container_bitmap.insert_range(2ULL << 16, (2ULL << 16) + 10),
                 sparsebitmap::Status::shard_container_limit_exceeded,
                 "container budget");
    check(container_bitmap.cardinality() == 20,
          "container budget failure is atomic");

    sparsebitmap::SparseBitmap shard_bitmap(limits);
    check_status(shard_bitmap.insert(1),
                 sparsebitmap::Status::ok, "first shard");
    check_status(shard_bitmap.insert(1ULL << 32),
                 sparsebitmap::Status::shard_limit_exceeded,
                 "shard budget");

    sparsebitmap::Limits cross_limits;
    cross_limits.shard.max_cardinality = 16;
    cross_limits.shard.max_containers = 4;
    cross_limits.max_shards = 4;
    sparsebitmap::SparseBitmap cross_bitmap(cross_limits);
    check_status(cross_bitmap.insert((1ULL << 32) - 1),
                 sparsebitmap::Status::ok, "range preflight seed");
    check_status(cross_bitmap.insert_range((1ULL << 32) - 1, (1ULL << 32) + 17),
                 sparsebitmap::Status::shard_cardinality_exceeded,
                 "cross-shard budget failure");
    check(cross_bitmap.cardinality() == 1,
          "cross-shard budget failure is atomic");
}

void test_round_trip_and_malformed() {
    sparsebitmap::Limits limits;
    limits.shard.max_cardinality = 1ULL << 24;
    limits.shard.max_containers = 4096;
    limits.max_shards = 256;
    sparsebitmap::SparseBitmap original(limits);

    std::mt19937_64 random(0x5eed1234ULL);
    for (std::uint64_t shard = 0; shard < 32; ++shard) {
        for (int index = 0; index < 300; ++index) {
            const std::uint64_t high = shard << 32;
            const std::uint64_t value =
                high ^ (random() & 0xffffffffULL);
            check_status(original.insert(value), sparsebitmap::Status::ok,
                         "random insert");
        }
    }
    check_status(original.insert_range(1ULL << 40, (1ULL << 40) + 300000),
                 sparsebitmap::Status::ok, "mixed long run");

    const auto restored = round_trip(original, limits);
    check(restored == original, "random mixed-set round trip");
    check(restored.values() == original.values(), "ordered values restored");

    const std::vector<std::uint8_t> encoded = original.serialize();
    sparsebitmap::SparseBitmap parsed(limits);
    std::string error;

    auto damaged = encoded;
    damaged.back() ^= 0x40U;
    check_status(sparsebitmap::SparseBitmap::deserialize(damaged, parsed, &error),
                 sparsebitmap::Status::checksum_mismatch, "checksum rejection");

    auto truncated = encoded;
    truncated.resize(truncated.size() / 2);
    check_status(sparsebitmap::SparseBitmap::deserialize(truncated, parsed, &error),
                 sparsebitmap::Status::truncated_input, "truncation rejection");

    auto invalid_number = encoded;
    constexpr std::size_t kFirstContainerOffset = 40;
    check(read_u32(invalid_number, kFirstContainerOffset) <= 0xffffU,
          "first container offset sanity");
    write_u32(invalid_number, kFirstContainerOffset, 0x10000U);
    check_status(
        sparsebitmap::SparseBitmap::deserialize(invalid_number, parsed, &error),
        sparsebitmap::Status::invalid_container_number,
        "out-of-range container number rejection");

    auto invalid_kind = encoded;
    invalid_kind[kFirstContainerOffset + 4] = 99;
    check_status(
        sparsebitmap::SparseBitmap::deserialize(invalid_kind, parsed, &error),
        sparsebitmap::Status::invalid_container_kind,
        "invalid container kind rejection");

    const std::uint32_t first_payload_size =
        read_u32(encoded, kFirstContainerOffset + 12);
    const std::size_t second_container_offset =
        kFirstContainerOffset + 16 + first_payload_size;
    check(second_container_offset + 4 <= encoded.size(),
          "second container offset sanity");
    auto invalid_order = encoded;
    write_u32(invalid_order, second_container_offset,
              read_u32(invalid_order, kFirstContainerOffset));
    check_status(
        sparsebitmap::SparseBitmap::deserialize(invalid_order, parsed, &error),
        sparsebitmap::Status::invalid_container_order,
        "duplicate container number rejection");

    auto invalid_size = encoded;
    write_u32(invalid_size, kFirstContainerOffset + 12, 1);
    check_status(
        sparsebitmap::SparseBitmap::deserialize(invalid_size, parsed, &error),
        sparsebitmap::Status::invalid_payload,
        "invalid payload size rejection");

    auto bad_magic = encoded;
    bad_magic[0] = 'X';
    check_status(
        sparsebitmap::SparseBitmap::deserialize(bad_magic, parsed, &error),
        sparsebitmap::Status::bad_magic, "bad magic rejection");

    sparsebitmap::Limits tight = limits;
    tight.shard.max_cardinality = 8;
    sparsebitmap::SparseBitmap restrictive(tight);
    check_status(
        sparsebitmap::SparseBitmap::deserialize(encoded, restrictive, &error),
        sparsebitmap::Status::budget_mismatch,
        "restrictive deserialize budget");
}

void test_randomized_against_reference() {
    sparsebitmap::Limits limits;
    limits.shard.max_cardinality = 1ULL << 24;
    limits.shard.max_containers = 65536;
    limits.max_shards = 65536;
    sparsebitmap::SparseBitmap bitmap(limits);
    std::set<std::uint64_t> reference;
    std::mt19937_64 random(0x123456789abcdef0ULL);
    constexpr std::uint64_t kDomainMask = (1ULL << 40) - 1U;

    for (int operation = 0; operation < 2000; ++operation) {
        if ((random() & 1U) == 0) {
            const std::uint64_t value = random() & kDomainMask;
            check_status(bitmap.insert(value), sparsebitmap::Status::ok,
                         "random reference insert");
            reference.insert(value);
        } else {
            const std::uint64_t first = random() & kDomainMask;
            const std::uint64_t length = random() % 513U;
            const std::uint64_t last =
                std::min<std::uint64_t>(first + length, kDomainMask + 1U);
            check_status(bitmap.insert_range(first, last),
                         sparsebitmap::Status::ok,
                         "random reference range");
            for (std::uint64_t value = first; value < last; ++value) {
                reference.insert(value);
            }
        }
    }
    check_status(bitmap.insert_range((1ULL << 32) - 10, (1ULL << 32) + 10),
                 sparsebitmap::Status::ok, "cross-shard boundary range");
    for (std::uint64_t value = (1ULL << 32) - 10;
         value < (1ULL << 32) + 10;
         ++value) {
        reference.insert(value);
    }

    check(bitmap.cardinality() == reference.size(),
          "reference cardinality");
    std::vector<std::uint64_t> reference_values(reference.begin(),
                                                reference.end());
    check(bitmap.values() == reference_values, "reference ordered values");
    for (const std::uint64_t value : reference) {
        if (!bitmap.contains(value)) {
            check(false, "reference membership");
            break;
        }
    }

    const auto restored = round_trip(bitmap, limits);
    check(restored == bitmap, "reference round trip");
}

}  // namespace

int main() {
    test_basic_and_long_runs();
    test_all_container_shapes();
    test_budgets_are_atomic();
    test_round_trip_and_malformed();
    test_randomized_against_reference();

    if (failures != 0) {
        std::cerr << failures << " test(s) failed\n";
        return 1;
    }
    std::cout << "all sparse bitmap tests passed\n";
    return 0;
}
