#include "pq_internal.h"

#include <stddef.h>
#include <stdint.h>
#include <string.h>

static void clear_bit_range(uint8_t *bitmap, size_t bit_start, size_t count) {
    size_t bit_pos = bit_start;
    size_t rem = count;

    if ((bit_pos & 7u) != 0u && rem > 0) {
        const size_t shift = bit_pos & 7u;
        const size_t take = (rem < (8u - shift)) ? rem : (8u - shift);
        const uint8_t clear_mask = (uint8_t)(((1u << take) - 1u) << shift);
        bitmap[bit_pos >> 3] &= (uint8_t)(~clear_mask);
        bit_pos += take;
        rem -= take;
    }

    const size_t full_bytes = rem >> 3;
    if (full_bytes > 0) {
        memset(bitmap + (bit_pos >> 3), 0, full_bytes);
        bit_pos += full_bytes << 3;
        rem -= full_bytes << 3;
    }

    if (rem > 0) {
        const uint8_t clear_mask = (uint8_t)((1u << rem) - 1u);
        bitmap[bit_pos >> 3] &= (uint8_t)(~clear_mask);
    }
}

void pq_bitmap_write_defs(
    const pq_validity_dst_t *valid,
    size_t                   row_in_slice,
    const uint32_t          *def_levels,
    size_t                   count,
    size_t                   n_present
) {
    if (valid == NULL || valid->bitmap == NULL || valid->max_def <= 0 ||
        count == 0 || n_present == count) {
        return;
    }
    /* Missing def levels are only valid for all-null or all-present pages. */
    assert(def_levels != NULL || n_present == 0 || n_present == count);

    if (valid->out_has_null != NULL) {
        *valid->out_has_null = 1u;
    }

    uint8_t *bitmap = valid->bitmap;
    size_t bit_pos = (size_t)valid->row_offset + row_in_slice;

    if (n_present == 0) {
        clear_bit_range(bitmap, bit_pos, count);
        return;
    }

    const uint32_t umax = (uint32_t)valid->max_def;
    size_t i = 0;

    if ((bit_pos & 7u) != 0u) {
        const size_t shift = bit_pos & 7u;
        const size_t take = (count < (8u - shift)) ? count : (8u - shift);
        uint8_t clear_mask = 0;
        for (size_t k = 0; k < take; k++) {
            if (def_levels[k] != umax) {
                clear_mask |= (uint8_t)(1u << (shift + k));
            }
        }
        bitmap[bit_pos >> 3] &= (uint8_t)(~clear_mask);
        bit_pos += take;
        i += take;
    }

    size_t byte_idx = bit_pos >> 3;
    while (i + 8u <= count) {
        const uint8_t byte_val = (uint8_t)(
            ((uint8_t)(def_levels[i + 0] == umax) << 0) |
            ((uint8_t)(def_levels[i + 1] == umax) << 1) |
            ((uint8_t)(def_levels[i + 2] == umax) << 2) |
            ((uint8_t)(def_levels[i + 3] == umax) << 3) |
            ((uint8_t)(def_levels[i + 4] == umax) << 4) |
            ((uint8_t)(def_levels[i + 5] == umax) << 5) |
            ((uint8_t)(def_levels[i + 6] == umax) << 6) |
            ((uint8_t)(def_levels[i + 7] == umax) << 7)
        );
        bitmap[byte_idx++] = byte_val;
        i += 8u;
    }

    if (i < count) {
        uint8_t clear_mask = 0;
        for (size_t k = 0; i + k < count; k++) {
            if (def_levels[i + k] != umax) {
                clear_mask |= (uint8_t)(1u << k);
            }
        }
        bitmap[byte_idx] &= (uint8_t)(~clear_mask);
    }
}
