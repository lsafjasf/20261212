#include "sparse_bitmap/sparse_bitmap.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace sparsebitmap {
namespace {

constexpr std::size_t kBitmapWords = 1024;
constexpr std::uint32_t kMaxContainerCardinality = 1U << 16;
constexpr std::uint64_t kContainerSpan = 1ULL << 16;
constexpr std::uint64_t kShardSpan = 1ULL << 32;

enum class Kind : std::uint8_t {
    array = 1,
    bitmap = 2,
    run = 3,
};

struct Run {
    std::uint16_t first;
    std::uint16_t last;
};

struct Container {
    std::uint16_t number = 0;
    Kind kind = Kind::array;
    std::uint32_t cardinality = 0;
    std::vector<std::uint64_t> data;
};

struct Shard {
    std::uint64_t cardinality = 0;
    std::vector<Container> containers;
};

std::uint64_t pack_run(const Run& run) {
    return static_cast<std::uint64_t>(run.first) |
           (static_cast<std::uint64_t>(run.last) << 16);
}

Run unpack_run(std::uint64_t word) {
    return Run{static_cast<std::uint16_t>(word),
               static_cast<std::uint16_t>(word >> 16)};
}

bool container_less(const Container& container, std::uint16_t number) {
    return container.number < number;
}

auto find_container(std::vector<Container>& containers, std::uint16_t number) {
    return std::lower_bound(containers.begin(), containers.end(), number,
                            container_less);
}

auto find_container(const std::vector<Container>& containers,
                    std::uint16_t number) {
    return std::lower_bound(containers.begin(), containers.end(), number,
                            container_less);
}

std::vector<Run> runs_from_array(const std::vector<std::uint64_t>& data) {
    std::vector<Run> runs;
    runs.reserve(data.size());
    for (const std::uint64_t raw : data) {
        const auto value = static_cast<std::uint16_t>(raw);
        if (!runs.empty() && runs.back().last != 0xffffU &&
            static_cast<std::uint32_t>(runs.back().last) + 1U == value) {
            runs.back().last = value;
        } else {
            runs.push_back(Run{value, value});
        }
    }
    return runs;
}

std::vector<Run> runs_from_bitmap(const std::vector<std::uint64_t>& data) {
    std::vector<Run> runs;
    std::uint32_t value = 0;
    while (value < kMaxContainerCardinality) {
        const std::uint64_t word = data[value >> 6];
        const std::uint32_t bit = value & 63U;
        const std::uint64_t pending = word & (~0ULL << bit);
        if (pending == 0) {
            value = (value & ~63U) + 64U;
            continue;
        }
        const std::uint32_t start =
            (value & ~63U) +
            static_cast<std::uint32_t>(std::countr_zero(pending));
        std::uint32_t end = start;
        while (end + 1U < kMaxContainerCardinality &&
               (data[(end + 1U) >> 6] & (1ULL << ((end + 1U) & 63U))) != 0) {
            ++end;
        }
        runs.push_back(Run{static_cast<std::uint16_t>(start),
                           static_cast<std::uint16_t>(end)});
        value = end + 1U;
    }
    return runs;
}

std::vector<Run> runs_from_container(const Container& container) {
    if (container.kind == Kind::array) {
        return runs_from_array(container.data);
    }
    if (container.kind == Kind::bitmap) {
        return runs_from_bitmap(container.data);
    }
    std::vector<Run> runs;
    runs.reserve(container.data.size());
    for (const std::uint64_t word : container.data) {
        runs.push_back(unpack_run(word));
    }
    return runs;
}

std::uint32_t cardinality_of_runs(const std::vector<Run>& runs) {
    std::uint32_t cardinality = 0;
    for (const Run& run : runs) {
        cardinality += static_cast<std::uint32_t>(run.last) - run.first + 1U;
    }
    return cardinality;
}

bool containers_equal(const Container& left, const Container& right) {
    if (left.cardinality != right.cardinality) {
        return false;
    }
    if (left.kind == right.kind && left.data == right.data) {
        return true;
    }
    const std::vector<Run> left_runs = runs_from_container(left);
    const std::vector<Run> right_runs = runs_from_container(right);
    if (left_runs.size() != right_runs.size()) {
        return false;
    }
    for (std::size_t index = 0; index < left_runs.size(); ++index) {
        if (left_runs[index].first != right_runs[index].first ||
            left_runs[index].last != right_runs[index].last) {
            return false;
        }
    }
    return true;
}

void assign_array(Container& container, const std::vector<Run>& runs) {
    container.kind = Kind::array;
    container.data.clear();
    container.data.reserve(container.cardinality);
    for (const Run& run : runs) {
        for (std::uint32_t value = run.first; value <= run.last; ++value) {
            container.data.push_back(value);
        }
    }
}

void assign_bitmap(Container& container, const std::vector<Run>& runs) {
    container.kind = Kind::bitmap;
    container.data.assign(kBitmapWords, 0);
    for (const Run& run : runs) {
        for (std::uint32_t value = run.first; value <= run.last; ++value) {
            container.data[value >> 6] |= 1ULL << (value & 63U);
        }
    }
}

void assign_runs(Container& container, const std::vector<Run>& runs) {
    container.kind = Kind::run;
    container.data.clear();
    container.data.reserve(runs.size());
    for (const Run& run : runs) {
        container.data.push_back(pack_run(run));
    }
}

void assign_best(Container& container, std::vector<Run> runs) {
    container.cardinality = cardinality_of_runs(runs);
    const std::uint64_t array_cost =
        static_cast<std::uint64_t>(container.cardinality) * sizeof(std::uint64_t);
    const std::uint64_t run_cost =
        static_cast<std::uint64_t>(runs.size()) * sizeof(std::uint64_t);
    constexpr std::uint64_t bitmap_cost =
        kBitmapWords * sizeof(std::uint64_t);

    if (array_cost <= run_cost && array_cost <= bitmap_cost) {
        assign_array(container, runs);
    } else if (run_cost <= bitmap_cost) {
        assign_runs(container, runs);
    } else {
        assign_bitmap(container, runs);
    }
}

void optimize(Container& container) {
    assign_best(container, runs_from_container(container));
}

std::uint32_t count_bits_in_range(const std::vector<std::uint64_t>& data,
                                  std::uint32_t first,
                                  std::uint32_t last) {
    const std::uint32_t first_word = first >> 6;
    const std::uint32_t last_word = last >> 6;
    const std::uint64_t first_mask = ~0ULL << (first & 63U);
    const std::uint64_t last_mask =
        (last & 63U) == 63U ? ~0ULL : ((1ULL << ((last & 63U) + 1U)) - 1U);

    std::uint32_t count = 0;
    for (std::uint32_t word = first_word; word <= last_word; ++word) {
        std::uint64_t value = data[word];
        if (word == first_word) {
            value &= first_mask;
        }
        if (word == last_word) {
            value &= last_mask;
        }
        count += static_cast<std::uint32_t>(std::popcount(value));
    }
    return count;
}

std::uint32_t count_present(const Container& container,
                            std::uint16_t first,
                            std::uint16_t last) {
    if (container.kind == Kind::array) {
        const auto begin =
            std::lower_bound(container.data.begin(), container.data.end(), first);
        const auto end =
            std::upper_bound(begin, container.data.end(), last);
        return static_cast<std::uint32_t>(end - begin);
    }
    if (container.kind == Kind::bitmap) {
        return count_bits_in_range(container.data, first, last);
    }

    std::uint32_t count = 0;
    for (const std::uint64_t word : container.data) {
        const Run run = unpack_run(word);
        if (run.first > last) {
            break;
        }
        if (run.last < first) {
            continue;
        }
        count += static_cast<std::uint32_t>(std::min(run.last, last)) -
                 std::max(run.first, first) + 1U;
    }
    return count;
}

std::uint32_t count_missing(const Container& container,
                            std::uint16_t first,
                            std::uint16_t last) {
    const std::uint32_t span =
        static_cast<std::uint32_t>(last) - first + 1U;
    return span - count_present(container, first, last);
}

void add_interval(Container& container,
                  std::uint16_t first,
                  std::uint16_t last) {
    std::vector<Run> runs = runs_from_container(container);
    std::uint32_t merged_first = first;
    std::uint32_t merged_last = last;
    std::vector<Run> merged;
    merged.reserve(runs.size() + 1U);
    bool inserted = false;

    for (const Run& run : runs) {
        if (static_cast<std::uint32_t>(run.last) + 1U < merged_first) {
            merged.push_back(run);
            continue;
        }
        if (merged_last + 1U < run.first) {
            if (!inserted) {
                merged.push_back(Run{static_cast<std::uint16_t>(merged_first),
                                     static_cast<std::uint16_t>(merged_last)});
                inserted = true;
            }
            merged.push_back(run);
            continue;
        }
        merged_first = std::min<std::uint32_t>(merged_first, run.first);
        merged_last = std::max<std::uint32_t>(merged_last, run.last);
    }
    if (!inserted) {
        merged.push_back(Run{static_cast<std::uint16_t>(merged_first),
                             static_cast<std::uint16_t>(merged_last)});
    }
    assign_best(container, std::move(merged));
}

std::uint32_t insert_one(Container& container, std::uint16_t value) {
    if (container.kind == Kind::bitmap) {
        std::uint64_t& word = container.data[value >> 6];
        const std::uint64_t mask = 1ULL << (value & 63U);
        if ((word & mask) != 0) {
            return 0;
        }
        word |= mask;
        ++container.cardinality;
        if (container.cardinality >= 1024U &&
            std::has_single_bit(container.cardinality)) {
            optimize(container);
        }
        return 1;
    }

    if (container.kind == Kind::array) {
        auto position = std::lower_bound(container.data.begin(),
                                         container.data.end(), value);
        if (position != container.data.end() && *position == value) {
            return 0;
        }
        const bool adjacent =
            (position != container.data.begin() &&
             static_cast<std::uint32_t>(*(position - 1)) + 1U == value) ||
            (position != container.data.end() &&
             static_cast<std::uint32_t>(value) + 1U == *position);
        container.data.insert(position, value);
        ++container.cardinality;
        if ((adjacent && container.cardinality >= 16U) ||
            (container.cardinality >= 1024U &&
             std::has_single_bit(container.cardinality))) {
            optimize(container);
        }
        return 1;
    }

    const auto position =
        std::lower_bound(container.data.begin(), container.data.end(), value,
                         [](std::uint64_t word, std::uint16_t target) {
                             return unpack_run(word).first < target;
                         });
    bool joins_previous = false;
    if (position != container.data.begin()) {
        const Run previous = unpack_run(*(position - 1));
        if (value <= previous.last) {
            return 0;
        }
        joins_previous = previous.last != 0xffffU &&
                         static_cast<std::uint32_t>(previous.last) + 1U ==
                             value;
    }

    bool joins_next = false;
    if (position != container.data.end()) {
        const Run run = unpack_run(*position);
        if (value >= run.first && value <= run.last) {
            return 0;
        }
        joins_next = value != 0xffffU &&
                     static_cast<std::uint32_t>(value) + 1U == run.first;
        if (joins_previous && joins_next) {
            const Run previous = unpack_run(*(position - 1));
            *(position - 1) = pack_run(Run{previous.first, run.last});
            container.data.erase(position);
        } else if (joins_previous) {
            const Run previous = unpack_run(*(position - 1));
            *(position - 1) = pack_run(Run{previous.first, value});
        } else if (joins_next) {
            *position = pack_run(Run{value, run.last});
        } else {
            container.data.insert(position, pack_run(Run{value, value}));
        }
        ++container.cardinality;
        if (container.data.size() >= 1024U &&
            std::has_single_bit(container.data.size())) {
            optimize(container);
        }
        return 1;
    }

    if (joins_previous) {
        const Run previous = unpack_run(*(position - 1));
        if (previous.last != 0xffffU) {
            container.data.back() = pack_run(Run{previous.first, value});
            ++container.cardinality;
            return 1;
        }
    }
    container.data.push_back(pack_run(Run{value, value}));
    ++container.cardinality;
    if (container.data.size() >= 1024U &&
        std::has_single_bit(container.data.size())) {
        optimize(container);
    }
    return 1;
}

Status preflight_shard(const Shard& shard,
                       std::uint32_t first,
                       std::uint32_t last,
                       const ShardBudget& budget) {
    std::uint64_t additions = 0;
    std::uint32_t new_containers = 0;
    const std::uint32_t first_container = first >> 16;
    const std::uint32_t last_container = last >> 16;

    for (std::uint32_t number = first_container;
         number <= last_container;
         ++number) {
        const std::uint32_t container_first =
            std::max<std::uint32_t>(first, number << 16);
        const std::uint32_t container_last =
            std::min<std::uint32_t>(last, (number << 16) | 0xffffU);
        const auto position =
            find_container(shard.containers, static_cast<std::uint16_t>(number));
        if (position == shard.containers.end() ||
            position->number != number) {
            additions += static_cast<std::uint32_t>(container_last) -
                         container_first + 1U;
            ++new_containers;
        } else {
            additions += count_missing(*position,
                                       static_cast<std::uint16_t>(container_first),
                                       static_cast<std::uint16_t>(container_last));
        }
    }

    if (shard.cardinality + additions > budget.max_cardinality) {
        return Status::shard_cardinality_exceeded;
    }
    if (shard.containers.size() + new_containers > budget.max_containers) {
        return Status::shard_container_limit_exceeded;
    }
    return Status::ok;
}

void apply_shard_span(Shard& shard,
                      std::uint32_t first,
                      std::uint32_t last) {
    const std::uint32_t first_container = first >> 16;
    const std::uint32_t last_container = last >> 16;

    for (std::uint32_t number = first_container;
         number <= last_container;
         ++number) {
        const auto container_first = static_cast<std::uint16_t>(
            std::max<std::uint32_t>(first, number << 16));
        const auto container_last = static_cast<std::uint16_t>(
            std::min<std::uint32_t>(last, (number << 16) | 0xffffU));
        auto position =
            find_container(shard.containers, static_cast<std::uint16_t>(number));
        if (position == shard.containers.end() ||
            position->number != number) {
            Container container;
            container.number = static_cast<std::uint16_t>(number);
            add_interval(container, container_first, container_last);
            shard.cardinality += container.cardinality;
            shard.containers.insert(position, std::move(container));
        } else {
            const std::uint32_t before = position->cardinality;
            add_interval(*position, container_first, container_last);
            shard.cardinality += position->cardinality - before;
        }
    }
}

std::uint32_t insert_point(Shard& shard, std::uint32_t local_value) {
    const auto number = static_cast<std::uint16_t>(local_value >> 16);
    const auto value = static_cast<std::uint16_t>(local_value & 0xffffU);
    auto position = find_container(shard.containers, number);
    if (position == shard.containers.end() || position->number != number) {
        Container container;
        container.number = number;
        const std::uint32_t added = insert_one(container, value);
        shard.cardinality += added;
        shard.containers.insert(position, std::move(container));
        return added;
    }
    const std::uint32_t added = insert_one(*position, value);
    shard.cardinality += added;
    return added;
}

struct ByteWriter {
    std::vector<std::uint8_t>& output;

    void u8(std::uint8_t value) { output.push_back(value); }

    void u16(std::uint16_t value) {
        output.push_back(static_cast<std::uint8_t>(value));
        output.push_back(static_cast<std::uint8_t>(value >> 8));
    }

    void u32(std::uint32_t value) {
        for (unsigned shift = 0; shift < 32; shift += 8) {
            output.push_back(static_cast<std::uint8_t>(value >> shift));
        }
    }

    void u64(std::uint64_t value) {
        for (unsigned shift = 0; shift < 64; shift += 8) {
            output.push_back(static_cast<std::uint8_t>(value >> shift));
        }
    }
};

struct ByteReader {
    std::span<const std::uint8_t> input;
    std::size_t position = 0;

    std::size_t remaining() const { return input.size() - position; }

    bool u8(std::uint8_t& value) {
        if (remaining() < 1) {
            return false;
        }
        value = input[position++];
        return true;
    }

    bool u16(std::uint16_t& value) {
        if (remaining() < 2) {
            return false;
        }
        value = static_cast<std::uint16_t>(input[position]) |
                static_cast<std::uint16_t>(input[position + 1] << 8);
        position += 2;
        return true;
    }

    bool u32(std::uint32_t& value) {
        if (remaining() < 4) {
            return false;
        }
        value = 0;
        for (unsigned shift = 0; shift < 32; shift += 8) {
            value |= static_cast<std::uint32_t>(input[position++]) << shift;
        }
        return true;
    }

    bool u64(std::uint64_t& value) {
        if (remaining() < 8) {
            return false;
        }
        value = 0;
        for (unsigned shift = 0; shift < 64; shift += 8) {
            value |= static_cast<std::uint64_t>(input[position++]) << shift;
        }
        return true;
    }
};

const std::array<std::uint32_t, 256>& crc_table() {
    static const std::array<std::uint32_t, 256> table = [] {
        std::array<std::uint32_t, 256> values{};
        for (std::uint32_t index = 0; index < values.size(); ++index) {
            std::uint32_t value = index;
            for (unsigned bit = 0; bit < 8; ++bit) {
                value = (value >> 1) ^
                        ((value & 1U) != 0 ? 0xedb88320U : 0U);
            }
            values[index] = value;
        }
        return values;
    }();
    return table;
}

std::uint32_t crc32(std::span<const std::uint8_t> input) {
    std::uint32_t value = 0xffffffffU;
    for (const std::uint8_t byte : input) {
        value = crc_table()[(value ^ byte) & 0xffU] ^ (value >> 8);
    }
    return ~value;
}

void set_error(std::string* error, Status status, std::string detail = {}) {
    if (error == nullptr) {
        return;
    }
    *error = std::string(status_message(status));
    if (!detail.empty()) {
        *error += ": ";
        *error += detail;
    }
}

}  // namespace

struct SparseBitmap::Impl {
    explicit Impl(Limits value) : limits(value) {}

    Limits limits;
    std::unordered_map<std::uint32_t, Shard> shards;
    std::uint64_t cardinality = 0;
};

std::string_view status_message(Status status) noexcept {
    switch (status) {
        case Status::ok:
            return "ok";
        case Status::invalid_argument:
            return "invalid argument";
        case Status::shard_cardinality_exceeded:
            return "shard cardinality budget exceeded";
        case Status::shard_container_limit_exceeded:
            return "shard container limit exceeded";
        case Status::shard_limit_exceeded:
            return "shard count limit exceeded";
        case Status::bad_magic:
            return "bad serialization magic";
        case Status::unsupported_version:
            return "unsupported serialization version";
        case Status::truncated_input:
            return "truncated input";
        case Status::invalid_container_number:
            return "invalid container number";
        case Status::invalid_container_order:
            return "invalid container order";
        case Status::invalid_container_kind:
            return "invalid container kind";
        case Status::invalid_payload:
            return "invalid container payload";
        case Status::budget_mismatch:
            return "serialized data exceeds budget";
        case Status::checksum_mismatch:
            return "checksum mismatch";
        case Status::serialized_size_exceeded:
            return "serialized size limit exceeded";
    }
    return "unknown status";
}

SparseBitmap::SparseBitmap()
    : impl_(std::make_unique<Impl>(Limits{})) {}

SparseBitmap::SparseBitmap(Limits limits)
    : impl_(std::make_unique<Impl>(limits)) {}

SparseBitmap::~SparseBitmap() = default;

SparseBitmap::SparseBitmap(const SparseBitmap& other)
    : impl_(std::make_unique<Impl>(*other.impl_)) {}

SparseBitmap& SparseBitmap::operator=(const SparseBitmap& other) {
    if (this != &other) {
        impl_ = std::make_unique<Impl>(*other.impl_);
    }
    return *this;
}

SparseBitmap::SparseBitmap(SparseBitmap&& other) noexcept = default;

SparseBitmap& SparseBitmap::operator=(SparseBitmap&& other) noexcept = default;

const Limits& SparseBitmap::limits() const noexcept {
    return impl_->limits;
}

Status SparseBitmap::insert(std::uint64_t value) {
    const auto shard_key = static_cast<std::uint32_t>(value >> 32);
    const auto local = static_cast<std::uint32_t>(value & 0xffffffffU);

    auto shard_position = impl_->shards.find(shard_key);
    if (shard_position == impl_->shards.end()) {
        if (impl_->shards.size() >= impl_->limits.max_shards) {
            return Status::shard_limit_exceeded;
        }
        Shard shard;
        const Status status =
            preflight_shard(shard, local, local, impl_->limits.shard);
        if (status != Status::ok) {
            return status;
        }
        const std::uint32_t added = insert_point(shard, local);
        impl_->cardinality += added;
        impl_->shards.emplace(shard_key, std::move(shard));
        return Status::ok;
    }

    const Status status =
        preflight_shard(shard_position->second, local, local,
                        impl_->limits.shard);
    if (status != Status::ok) {
        return status;
    }
    impl_->cardinality += insert_point(shard_position->second, local);
    return Status::ok;
}

Status SparseBitmap::insert_range(std::uint64_t first, std::uint64_t last) {
    if (first > last) {
        return Status::invalid_argument;
    }
    if (first == last) {
        return Status::ok;
    }

    const std::uint64_t first_shard = first >> 32;
    const std::uint64_t last_shard = (last - 1U) >> 32;
    const std::uint64_t shard_span = last_shard - first_shard + 1U;
    if (shard_span > impl_->limits.max_shards) {
        return Status::shard_limit_exceeded;
    }

    std::uint64_t new_shards = 0;
    for (std::uint64_t key = first_shard; key <= last_shard; ++key) {
        if (impl_->shards.find(static_cast<std::uint32_t>(key)) ==
            impl_->shards.end()) {
            ++new_shards;
        }
    }
    if (impl_->shards.size() + new_shards > impl_->limits.max_shards) {
        return Status::shard_limit_exceeded;
    }

    for (std::uint64_t key = first_shard; key <= last_shard; ++key) {
        const std::uint64_t shard_begin = key << 32;
        const std::uint64_t shard_end =
            key == std::numeric_limits<std::uint32_t>::max()
                ? std::numeric_limits<std::uint64_t>::max()
                : shard_begin + kShardSpan;
        const std::uint64_t segment_begin = std::max(first, shard_begin);
        const std::uint64_t segment_end = std::min(last, shard_end);
        const auto local_first =
            static_cast<std::uint32_t>(segment_begin & 0xffffffffU);
        const auto local_last =
            static_cast<std::uint32_t>((segment_end - 1U) & 0xffffffffU);

        const auto found =
            impl_->shards.find(static_cast<std::uint32_t>(key));
        Status status = Status::ok;
        if (found == impl_->shards.end()) {
            const std::uint64_t segment_cardinality =
                segment_end - segment_begin;
            if (segment_cardinality > impl_->limits.shard.max_cardinality) {
                status = Status::shard_cardinality_exceeded;
            } else if (static_cast<std::uint64_t>(local_last >> 16) -
                           (local_first >> 16) + 1U >
                       impl_->limits.shard.max_containers) {
                status = Status::shard_container_limit_exceeded;
            }
        } else {
            status = preflight_shard(found->second, local_first, local_last,
                                     impl_->limits.shard);
        }
        if (status != Status::ok) {
            return status;
        }
    }

    for (std::uint64_t key = first_shard; key <= last_shard; ++key) {
        const std::uint64_t shard_begin = key << 32;
        const std::uint64_t shard_end =
            key == std::numeric_limits<std::uint32_t>::max()
                ? std::numeric_limits<std::uint64_t>::max()
                : shard_begin + kShardSpan;
        const std::uint64_t segment_begin = std::max(first, shard_begin);
        const std::uint64_t segment_end = std::min(last, shard_end);
        const auto local_first =
            static_cast<std::uint32_t>(segment_begin & 0xffffffffU);
        const auto local_last =
            static_cast<std::uint32_t>((segment_end - 1U) & 0xffffffffU);

        auto found = impl_->shards.find(static_cast<std::uint32_t>(key));
        if (found == impl_->shards.end()) {
            Shard shard;
            apply_shard_span(shard, local_first, local_last);
            impl_->cardinality += shard.cardinality;
            impl_->shards.emplace(static_cast<std::uint32_t>(key),
                                  std::move(shard));
        } else {
            const std::uint64_t before = found->second.cardinality;
            apply_shard_span(found->second, local_first, local_last);
            impl_->cardinality += found->second.cardinality - before;
        }
    }
    return Status::ok;
}

void SparseBitmap::clear() noexcept {
    impl_->shards.clear();
    impl_->cardinality = 0;
}

bool SparseBitmap::contains(std::uint64_t value) const noexcept {
    const auto shard =
        impl_->shards.find(static_cast<std::uint32_t>(value >> 32));
    if (shard == impl_->shards.end()) {
        return false;
    }
    const auto number = static_cast<std::uint16_t>((value >> 16) & 0xffffU);
    const auto container = find_container(shard->second.containers, number);
    if (container == shard->second.containers.end() ||
        container->number != number) {
        return false;
    }

    const auto local = static_cast<std::uint16_t>(value & 0xffffU);
    if (container->kind == Kind::array) {
        return std::binary_search(container->data.begin(),
                                  container->data.end(), local);
    }
    if (container->kind == Kind::bitmap) {
        return (container->data[local >> 6] & (1ULL << (local & 63U))) != 0;
    }
    const auto run =
        std::upper_bound(container->data.begin(), container->data.end(), local,
                         [](std::uint16_t target, std::uint64_t word) {
                             return target < unpack_run(word).first;
                         });
    return run != container->data.begin() &&
           local <= unpack_run(*(run - 1)).last;
}

std::uint64_t SparseBitmap::cardinality() const noexcept {
    return impl_->cardinality;
}

Stats SparseBitmap::stats() const {
    Stats result;
    result.cardinality = impl_->cardinality;
    result.shard_count = static_cast<std::uint32_t>(impl_->shards.size());
    result.estimated_memory_bytes =
        sizeof(SparseBitmap) + sizeof(Impl) +
        impl_->shards.bucket_count() * sizeof(void*) +
        impl_->shards.size() *
            (sizeof(std::pair<const std::uint32_t, Shard>) + 32U);

    for (const auto& [key, shard] : impl_->shards) {
        (void)key;
        result.estimated_memory_bytes +=
            shard.containers.capacity() * sizeof(Container);
        for (const Container& container : shard.containers) {
            ++result.container_count;
            result.estimated_memory_bytes +=
                container.data.capacity() * sizeof(std::uint64_t);
            switch (container.kind) {
                case Kind::array:
                    ++result.array_containers;
                    break;
                case Kind::bitmap:
                    ++result.bitmap_containers;
                    break;
                case Kind::run:
                    ++result.run_containers;
                    break;
            }
        }
    }
    return result;
}

std::vector<std::uint64_t> SparseBitmap::values() const {
    std::vector<std::uint32_t> keys;
    keys.reserve(impl_->shards.size());
    for (const auto& [key, shard] : impl_->shards) {
        (void)shard;
        keys.push_back(key);
    }
    std::sort(keys.begin(), keys.end());

    std::vector<std::uint64_t> result;
    constexpr std::uint64_t kReserveLimit = 1ULL << 26;
    if (impl_->cardinality <= kReserveLimit) {
        result.reserve(static_cast<std::size_t>(impl_->cardinality));
    }
    for (const std::uint32_t key : keys) {
        const Shard& shard = impl_->shards.at(key);
        const std::uint64_t shard_base = static_cast<std::uint64_t>(key) << 32;
        for (const Container& container : shard.containers) {
            const std::uint64_t container_base =
                shard_base | (static_cast<std::uint64_t>(container.number) << 16);
            if (container.kind == Kind::array) {
                for (const std::uint64_t value : container.data) {
                    result.push_back(container_base | value);
                }
            } else if (container.kind == Kind::bitmap) {
                for (std::uint32_t word_index = 0; word_index < kBitmapWords;
                     ++word_index) {
                    std::uint64_t word = container.data[word_index];
                    while (word != 0) {
                        const std::uint32_t bit =
                            static_cast<std::uint32_t>(std::countr_zero(word));
                        result.push_back(container_base |
                                         (word_index * 64U + bit));
                        word &= word - 1U;
                    }
                }
            } else {
                for (const std::uint64_t raw : container.data) {
                    const Run run = unpack_run(raw);
                    for (std::uint32_t value = run.first; value <= run.last;
                         ++value) {
                        result.push_back(container_base | value);
                    }
                }
            }
        }
    }
    return result;
}

Status SparseBitmap::serialize(std::vector<std::uint8_t>& output,
                               std::string* error) const {
    std::uint64_t total = 32U + 4U;
    for (const auto& [key, shard] : impl_->shards) {
        (void)key;
        total += 8U;
        for (const Container& container : shard.containers) {
            total += 16U;
            if (container.kind == Kind::bitmap) {
                total += kBitmapWords * sizeof(std::uint64_t);
            } else if (container.kind == Kind::array) {
                total += container.data.size() * sizeof(std::uint16_t);
            } else {
                total += container.data.size() * 2U * sizeof(std::uint16_t);
            }
        }
    }
    if (total > impl_->limits.max_serialized_bytes ||
        total > std::numeric_limits<std::size_t>::max()) {
        set_error(error, Status::serialized_size_exceeded);
        return Status::serialized_size_exceeded;
    }

    output.clear();
    output.reserve(static_cast<std::size_t>(total));
    ByteWriter writer{output};
    constexpr std::array<std::uint8_t, 8> magic{
        'S', 'B', 'M', 'A', 'P', '0', '0', '1'};
    output.insert(output.end(), magic.begin(), magic.end());
    writer.u16(1);
    writer.u16(0);
    writer.u64(impl_->limits.shard.max_cardinality);
    writer.u32(impl_->limits.shard.max_containers);
    writer.u32(impl_->limits.max_shards);
    writer.u32(static_cast<std::uint32_t>(impl_->shards.size()));

    std::vector<std::uint32_t> keys;
    keys.reserve(impl_->shards.size());
    for (const auto& [key, shard] : impl_->shards) {
        (void)shard;
        keys.push_back(key);
    }
    std::sort(keys.begin(), keys.end());

    for (const std::uint32_t key : keys) {
        const Shard& shard = impl_->shards.at(key);
        writer.u32(key);
        writer.u32(static_cast<std::uint32_t>(shard.containers.size()));
        for (const Container& container : shard.containers) {
            const std::uint32_t payload_size =
                container.kind == Kind::bitmap
                    ? static_cast<std::uint32_t>(kBitmapWords *
                                                 sizeof(std::uint64_t))
                    : container.kind == Kind::array
                          ? static_cast<std::uint32_t>(
                                container.data.size() * sizeof(std::uint16_t))
                          : static_cast<std::uint32_t>(
                                container.data.size() * 2U *
                                sizeof(std::uint16_t));
            writer.u32(container.number);
            writer.u8(static_cast<std::uint8_t>(container.kind));
            writer.u8(0);
            writer.u8(0);
            writer.u8(0);
            writer.u32(container.cardinality);
            writer.u32(payload_size);
            if (container.kind == Kind::array) {
                for (const std::uint64_t value : container.data) {
                    writer.u16(static_cast<std::uint16_t>(value));
                }
            } else if (container.kind == Kind::bitmap) {
                for (const std::uint64_t word : container.data) {
                    writer.u64(word);
                }
            } else {
                for (const std::uint64_t raw : container.data) {
                    const Run run = unpack_run(raw);
                    writer.u16(run.first);
                    writer.u16(run.last);
                }
            }
        }
    }
    if (output.size() + 4U != total) {
        set_error(error, Status::invalid_payload, "internal size mismatch");
        return Status::invalid_payload;
    }
    writer.u32(crc32(output));
    return Status::ok;
}

std::vector<std::uint8_t> SparseBitmap::serialize() const {
    std::vector<std::uint8_t> output;
    std::string error;
    const Status status = serialize(output, &error);
    if (status != Status::ok) {
        throw std::runtime_error(error);
    }
    return output;
}

Status SparseBitmap::deserialize(std::span<const std::uint8_t> input,
                                 SparseBitmap& output,
                                 std::string* error) {
    auto fail = [error](Status status, const std::string& detail = {}) {
        set_error(error, status, detail);
        return status;
    };

    if (input.size() < 36U) {
        return fail(Status::truncated_input);
    }
    if (input.size() > output.impl_->limits.max_serialized_bytes) {
        return fail(Status::serialized_size_exceeded);
    }

    ByteReader checksum_reader{input.last(4)};
    std::uint32_t expected_checksum = 0;
    checksum_reader.u32(expected_checksum);
    const auto payload = input.first(input.size() - 4U);
    ByteReader reader{payload};

    constexpr std::array<std::uint8_t, 8> magic{
        'S', 'B', 'M', 'A', 'P', '0', '0', '1'};
    for (const std::uint8_t expected : magic) {
        std::uint8_t actual = 0;
        if (!reader.u8(actual)) {
            return fail(Status::truncated_input);
        }
        if (actual != expected) {
            return fail(Status::bad_magic);
        }
    }

    std::uint16_t version = 0;
    std::uint16_t flags = 0;
    if (!reader.u16(version) || !reader.u16(flags)) {
        return fail(Status::truncated_input);
    }
    if (version != 1) {
        return fail(Status::unsupported_version);
    }
    if (flags != 0) {
        return fail(Status::invalid_payload, "unknown flags");
    }

    std::uint64_t header_max_cardinality = 0;
    std::uint32_t header_max_containers = 0;
    std::uint32_t header_max_shards = 0;
    std::uint32_t shard_count = 0;
    if (!reader.u64(header_max_cardinality) ||
        !reader.u32(header_max_containers) ||
        !reader.u32(header_max_shards) ||
        !reader.u32(shard_count)) {
        return fail(Status::truncated_input);
    }
    if (header_max_cardinality == 0 ||
        header_max_cardinality > kMaxContainerCardinality * kContainerSpan ||
        header_max_containers == 0 ||
        header_max_containers > kMaxContainerCardinality ||
        header_max_shards == 0) {
        return fail(Status::invalid_payload, "invalid serialized limits");
    }

    const std::uint64_t max_cardinality =
        std::min(header_max_cardinality,
                 output.impl_->limits.shard.max_cardinality);
    const std::uint32_t max_containers =
        std::min(header_max_containers,
                 output.impl_->limits.shard.max_containers);
    const std::uint32_t max_shards =
        std::min(header_max_shards, output.impl_->limits.max_shards);
    if (shard_count > max_shards) {
        return fail(Status::budget_mismatch, "shard count");
    }
    if (static_cast<std::uint64_t>(shard_count) * 8U > reader.remaining()) {
        return fail(Status::truncated_input, "shard table");
    }

    Impl parsed(output.impl_->limits);
    parsed.shards.reserve(shard_count);
    std::uint32_t previous_shard = 0;
    bool has_previous_shard = false;

    for (std::uint32_t shard_index = 0; shard_index < shard_count;
         ++shard_index) {
        std::uint32_t shard_key = 0;
        std::uint32_t container_count = 0;
        if (!reader.u32(shard_key) || !reader.u32(container_count)) {
            return fail(Status::truncated_input);
        }
        if (has_previous_shard && shard_key <= previous_shard) {
            return fail(Status::invalid_payload, "unsorted shard key");
        }
        previous_shard = shard_key;
        has_previous_shard = true;
        if (container_count > max_containers) {
            return fail(Status::budget_mismatch, "container count");
        }
        if (static_cast<std::uint64_t>(container_count) * 16U >
            reader.remaining()) {
            return fail(Status::truncated_input, "container table");
        }

        Shard shard;
        shard.containers.reserve(container_count);
        std::uint32_t previous_container = 0;
        bool has_previous_container = false;

        for (std::uint32_t container_index = 0;
             container_index < container_count;
             ++container_index) {
            std::uint32_t number = 0;
            std::uint8_t kind_byte = 0;
            std::uint8_t reserved1 = 0;
            std::uint8_t reserved2 = 0;
            std::uint8_t reserved3 = 0;
            std::uint32_t cardinality = 0;
            std::uint32_t payload_size = 0;
            if (!reader.u32(number) || !reader.u8(kind_byte) ||
                !reader.u8(reserved1) || !reader.u8(reserved2) ||
                !reader.u8(reserved3) || !reader.u32(cardinality) ||
                !reader.u32(payload_size)) {
                return fail(Status::truncated_input, "container header");
            }
            if (number > 0xffffU) {
                return fail(Status::invalid_container_number);
            }
            if (has_previous_container && number <= previous_container) {
                return fail(Status::invalid_container_order);
            }
            previous_container = number;
            has_previous_container = true;
            if (reserved1 != 0 || reserved2 != 0 || reserved3 != 0) {
                return fail(Status::invalid_payload, "reserved bytes");
            }
            if (cardinality == 0 ||
                cardinality > kMaxContainerCardinality) {
                return fail(Status::invalid_payload, "container cardinality");
            }
            if (payload_size > reader.remaining()) {
                return fail(Status::truncated_input, "container payload");
            }

            Container container;
            container.number = static_cast<std::uint16_t>(number);
            container.cardinality = cardinality;
            container.kind = static_cast<Kind>(kind_byte);

            if (container.kind == Kind::array) {
                if (payload_size != cardinality * 2U) {
                    return fail(Status::invalid_payload, "array size");
                }
                container.data.reserve(cardinality);
                std::uint16_t previous = 0;
                for (std::uint32_t index = 0; index < cardinality; ++index) {
                    std::uint16_t value = 0;
                    if (!reader.u16(value)) {
                        return fail(Status::truncated_input, "array values");
                    }
                    if (index != 0 && value <= previous) {
                        return fail(Status::invalid_payload,
                                    "array values not unique");
                    }
                    previous = value;
                    container.data.push_back(value);
                }
            } else if (container.kind == Kind::bitmap) {
                if (payload_size != kBitmapWords * sizeof(std::uint64_t)) {
                    return fail(Status::invalid_payload, "bitmap size");
                }
                container.data.reserve(kBitmapWords);
                std::uint32_t counted = 0;
                for (std::size_t index = 0; index < kBitmapWords; ++index) {
                    std::uint64_t word = 0;
                    if (!reader.u64(word)) {
                        return fail(Status::truncated_input, "bitmap words");
                    }
                    counted += static_cast<std::uint32_t>(std::popcount(word));
                    if (counted > cardinality) {
                        return fail(Status::invalid_payload,
                                    "bitmap cardinality");
                    }
                    container.data.push_back(word);
                }
                if (counted != cardinality) {
                    return fail(Status::invalid_payload,
                                "bitmap cardinality");
                }
            } else if (container.kind == Kind::run) {
                if (payload_size % 4U != 0) {
                    return fail(Status::invalid_payload, "run size");
                }
                const std::uint32_t run_count = payload_size / 4U;
                if (run_count == 0 || run_count > cardinality) {
                    return fail(Status::invalid_payload, "run count");
                }
                container.data.reserve(run_count);
                std::uint64_t counted = 0;
                std::uint32_t previous_last = 0;
                for (std::uint32_t index = 0; index < run_count; ++index) {
                    std::uint16_t first = 0;
                    std::uint16_t last = 0;
                    if (!reader.u16(first) || !reader.u16(last)) {
                        return fail(Status::truncated_input, "run values");
                    }
                    if (first > last) {
                        return fail(Status::invalid_payload, "reversed run");
                    }
                    if (index != 0 &&
                        static_cast<std::uint32_t>(first) <=
                            previous_last + 1U) {
                        return fail(Status::invalid_payload,
                                    "overlapping or adjacent runs");
                    }
                    previous_last = last;
                    counted += static_cast<std::uint32_t>(last) - first + 1U;
                    if (counted > cardinality) {
                        return fail(Status::invalid_payload,
                                    "run cardinality");
                    }
                    container.data.push_back(pack_run(Run{first, last}));
                }
                if (counted != cardinality) {
                    return fail(Status::invalid_payload, "run cardinality");
                }
            } else {
                return fail(Status::invalid_container_kind);
            }

            shard.cardinality += cardinality;
            if (shard.cardinality > max_cardinality) {
                return fail(Status::budget_mismatch, "shard cardinality");
            }
            shard.containers.push_back(std::move(container));
        }

        parsed.cardinality += shard.cardinality;
        parsed.shards.emplace(shard_key, std::move(shard));
    }

    if (reader.remaining() != 0) {
        return fail(Status::invalid_payload, "trailing bytes");
    }
    if (crc32(payload) != expected_checksum) {
        return fail(Status::checksum_mismatch);
    }

    output.impl_ = std::make_unique<Impl>(std::move(parsed));
    return Status::ok;
}

bool SparseBitmap::operator==(const SparseBitmap& other) const {
    if (impl_->cardinality != other.impl_->cardinality ||
        impl_->shards.size() != other.impl_->shards.size()) {
        return false;
    }
    for (const auto& [key, shard] : impl_->shards) {
        const auto other_shard = other.impl_->shards.find(key);
        if (other_shard == other.impl_->shards.end() ||
            shard.cardinality != other_shard->second.cardinality ||
            shard.containers.size() !=
                other_shard->second.containers.size()) {
            return false;
        }
        for (const Container& container : shard.containers) {
            const auto other_container = find_container(
                other_shard->second.containers, container.number);
            if (other_container == other_shard->second.containers.end() ||
                other_container->number != container.number ||
                !containers_equal(container, *other_container)) {
                return false;
            }
        }
    }
    return true;
}

}  // namespace sparsebitmap
