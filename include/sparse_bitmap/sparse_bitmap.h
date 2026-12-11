#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace sparsebitmap {

enum class Status : std::uint8_t {
    ok = 0,
    invalid_argument,
    shard_cardinality_exceeded,
    shard_container_limit_exceeded,
    shard_limit_exceeded,
    bad_magic,
    unsupported_version,
    truncated_input,
    invalid_container_number,
    invalid_container_order,
    invalid_container_kind,
    invalid_payload,
    budget_mismatch,
    checksum_mismatch,
    serialized_size_exceeded,
};

std::string_view status_message(Status status) noexcept;

struct ShardBudget {
    // Logical values stored in one shard. A run still counts every value it
    // represents, so this is an exact per-shard cardinality ceiling.
    std::uint64_t max_cardinality = 1ULL << 24;
    std::uint32_t max_containers = 65536;
};

struct Limits {
    ShardBudget shard{};
    std::uint32_t max_shards = 65536;
    std::size_t max_serialized_bytes = 192ULL << 20;
};

constexpr std::uint64_t kNoValue = UINT64_MAX;

struct Stats {
    std::uint64_t cardinality = 0;
    std::uint32_t shard_count = 0;
    std::uint32_t container_count = 0;
    std::uint32_t array_containers = 0;
    std::uint32_t bitmap_containers = 0;
    std::uint32_t run_containers = 0;
    std::size_t estimated_memory_bytes = 0;
};

class SparseBitmap {
public:
    SparseBitmap();
    explicit SparseBitmap(Limits limits);
    ~SparseBitmap();

    SparseBitmap(const SparseBitmap& other);
    SparseBitmap& operator=(const SparseBitmap& other);
    SparseBitmap(SparseBitmap&& other) noexcept;
    SparseBitmap& operator=(SparseBitmap&& other) noexcept;

    const Limits& limits() const noexcept;

    Status insert(std::uint64_t value);
    // Half-open interval [first, last).
    Status insert_range(std::uint64_t first, std::uint64_t last);
    void clear() noexcept;

    bool contains(std::uint64_t value) const noexcept;
    std::uint64_t cardinality() const noexcept;
    Stats stats() const;
    std::vector<std::uint64_t> values() const;

    Status serialize(std::vector<std::uint8_t>& output,
                     std::string* error = nullptr) const;
    std::vector<std::uint8_t> serialize() const;

    // Parses into a temporary and only commits on success. The limits of
    // `output` are the resource policy applied to untrusted input.
    static Status deserialize(std::span<const std::uint8_t> input,
                              SparseBitmap& output,
                              std::string* error = nullptr);

    bool operator==(const SparseBitmap& other) const;
    bool operator!=(const SparseBitmap& other) const { return !(*this == other); }

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace sparsebitmap
