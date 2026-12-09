#pragma once

#include <cstdint>
#include <string>

// Transient measurements for one import batch; never persisted or returned.
struct import_timing_t {
    uint64_t queue_wait_us = 0, prep_us = 0, schema_copy_us = 0, validate_us = 0;
    uint64_t lock_wait_us = 0, locked_remove_us = 0, locked_insert_us = 0, persist_us = 0;
    uint64_t slowest_field_us = 0;
    std::string slowest_field = "none";
};
