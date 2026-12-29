#include "pq_internal.h"

#include <stddef.h>
#include <stdint.h>
#include <string.h>
#ifdef __ARM_NEON
#include <arm_neon.h>
#endif

static inline uint32_t bw_mask(int32_t bw) {
    return (bw == 32) ? UINT32_MAX : ((1u << (unsigned)bw) - 1u);
}

static inline uint32_t load_le_n(const uint8_t *p, size_t n) {
    uint32_t v = p[0];
    if (n > 1u) v |= (uint32_t)p[1] << 8u;
    if (n > 2u) v |= (uint32_t)p[2] << 16u;
    if (n > 3u) v |= (uint32_t)p[3] << 24u;
    return v;
}

static inline uint32_t extract_u128(
    uint64_t lo, uint64_t hi, unsigned bit_pos, unsigned bw, uint32_t mask
) {
    if (bit_pos + bw <= 64u) {
        return (uint32_t)(lo >> bit_pos) & mask;
    }
    if (bit_pos >= 64u) {
        return (uint32_t)(hi >> (bit_pos - 64u)) & mask;
    }
    return (uint32_t)((lo >> bit_pos) | (hi << (64u - bit_pos))) & mask;
}

#define UNPACK8_NARROW(BW)                                                      \
    do {                                                                        \
        uint64_t w = 0;                                                         \
        memcpy(&w, in, (size_t)(BW));                                           \
        const uint32_t m = (1u << (BW)) - 1u;                                   \
        for (unsigned k = 0; k < 8u; k++)                                       \
            out[k] = (uint32_t)((w >> (k * (BW))) & m);                         \
    } while (0)

#define UNPACK8_WIDE(BW)                                                        \
    do {                                                                        \
        uint64_t lo = 0, hi = 0;                                                \
        memcpy(&lo, in, 8u);                                                    \
        memcpy(&hi, in + 8u, (size_t)((BW) - 8));                               \
        const uint32_t m = (1u << (BW)) - 1u;                                   \
        for (unsigned k = 0; k < 8u; k++)                                       \
            out[k] = extract_u128(lo, hi, k * (BW), (BW), m);                   \
    } while (0)

#define CASE_UNPACK(BW, KERNEL)                                                 \
    case BW:                                                                    \
        for (size_t g = 0; g < num_groups; g++, in += (BW), out += 8)           \
            KERNEL(BW);                                                         \
        break

static __attribute__((noinline)) void unpack_bits_generic(
    const uint8_t *in, size_t in_bytes, int32_t bw, uint32_t *out, size_t count
) {
    const uint32_t mask = bw_mask(bw);
    const unsigned ubw = (unsigned)bw;
    uint64_t acc = 0;
    unsigned avail = 0;
    size_t byte_pos = 0;

    for (size_t i = 0; i < count; i++) {
        while (avail < ubw && byte_pos < in_bytes) {
            acc |= (uint64_t)in[byte_pos++] << avail;
            avail += 8u;
        }
        out[i] = (uint32_t)acc & mask;
        acc >>= ubw;
        avail -= ubw;
    }
}

static void unpack_groups_fast(
    const uint8_t *in, size_t num_groups, int32_t bw, uint32_t *out
) {
    switch (bw) {
    CASE_UNPACK(1, UNPACK8_NARROW);
    CASE_UNPACK(2, UNPACK8_NARROW);
    CASE_UNPACK(3, UNPACK8_NARROW);
    case 4: {
        size_t g = 0;
#ifdef __ARM_NEON
        for (; g + 2u <= num_groups; g += 2u, in += 8u, out += 16u) {
            const uint8x8_t bytes = vld1_u8(in);
            const uint8x8x2_t zipped = vzip_u8(
                vand_u8(bytes, vdup_n_u8(0x0Fu)), vshr_n_u8(bytes, 4)
            );
            const uint16x8_t lo16 = vmovl_u8(zipped.val[0]);
            const uint16x8_t hi16 = vmovl_u8(zipped.val[1]);
            vst1q_u32(out + 0, vmovl_u16(vget_low_u16(lo16)));
            vst1q_u32(out + 4, vmovl_u16(vget_high_u16(lo16)));
            vst1q_u32(out + 8, vmovl_u16(vget_low_u16(hi16)));
            vst1q_u32(out + 12, vmovl_u16(vget_high_u16(hi16)));
        }
#endif
        for (; g < num_groups; g++, in += 4u, out += 8u) {
            UNPACK8_NARROW(4);
        }
        break;
    }
    CASE_UNPACK(5, UNPACK8_NARROW);
    CASE_UNPACK(6, UNPACK8_NARROW);
    CASE_UNPACK(7, UNPACK8_NARROW);
    CASE_UNPACK(8, UNPACK8_NARROW);
    CASE_UNPACK(9, UNPACK8_WIDE);
    CASE_UNPACK(10, UNPACK8_WIDE);
    CASE_UNPACK(11, UNPACK8_WIDE);
    CASE_UNPACK(12, UNPACK8_WIDE);
    CASE_UNPACK(13, UNPACK8_WIDE);
    CASE_UNPACK(14, UNPACK8_WIDE);
    CASE_UNPACK(15, UNPACK8_WIDE);
    CASE_UNPACK(16, UNPACK8_WIDE);
    default:
        unpack_bits_generic(in, num_groups * (size_t)bw, bw, out, num_groups * 8u);
        break;
    }
}

int32_t pq_rle_probe_uniform(
    const uint8_t *src,
    size_t         src_len,
    int32_t        bit_width,
    uint32_t       max_val,
    size_t         count,
    uint32_t      *out_val,
    int           *out_is_uniform
) {
    *out_is_uniform = 0;
    if (bit_width <= 0 || bit_width > 32 || count == 0 || src == NULL) {
        return PQ_OK;
    }
    size_t pos = 0;
    uint32_t header = 0;
    if (!pq_read_uvarint32(src, src_len, &pos, &header) || (header & 1u) != 0u) {
        return PQ_OK;
    }
    const size_t run_len = (size_t)(header >> 1);
    const size_t val_bytes = (size_t)(bit_width + 7) / 8u;
    if (run_len < count || val_bytes > src_len - pos) {
        return PQ_OK;
    }
    uint32_t val = load_le_n(src + pos, val_bytes);
    val &= bw_mask(bit_width);
    if (val > max_val) {
        return PQ_ERR_CORRUPT;
    }
    *out_val = val;
    *out_is_uniform = 1;
    return PQ_OK;
}

int32_t pq_rle_decode_hybrid(
    const uint8_t *src,
    size_t         src_len,
    int32_t        bit_width,
    uint32_t       max_val,
    uint32_t      *out,
    size_t         count,
    size_t        *out_consumed,
    size_t        *out_eq_max
) {
    if (bit_width < 0 || bit_width > 32) {
        return PQ_ERR_CORRUPT;
    }
    if (count == 0) {
        if (out_consumed != NULL) *out_consumed = 0;
        if (out_eq_max != NULL) *out_eq_max = 0;
        return PQ_OK;
    }
    if (bit_width == 0) {
        memset(out, 0, count * sizeof(uint32_t));
        if (out_consumed != NULL) *out_consumed = 0;
        if (out_eq_max != NULL) *out_eq_max = (max_val == 0u) ? count : 0u;
        return PQ_OK;
    }
    if (src == NULL || out == NULL) {
        return PQ_ERR_CORRUPT;
    }

    const size_t ubw = (size_t)bit_width;
    const size_t val_bytes = (size_t)(bit_width + 7) / 8u;
    const uint32_t mask = bw_mask(bit_width);
    const bool check_max = max_val < mask; /* otherwise every bit_width-bit value is in range */
    size_t pos = 0;
    size_t written = 0;
    size_t eq_max = 0;

    while (written < count) {
        uint32_t header = 0;
        if (!pq_read_uvarint32(src, src_len, &pos, &header)) {
            return PQ_ERR_CORRUPT;
        }
        const size_t remaining = count - written;

        if ((header & 1u) != 0u) {
            /* Bit-packed run: (header >> 1) groups of 8 values. */
            const size_t num_groups = (size_t)(header >> 1);
            if (num_groups == 0) {
                continue;
            }
            const size_t to_emit =
                (num_groups > remaining / 8u) ? remaining : num_groups * 8u;
            const size_t full_groups = to_emit / 8u;
            const size_t tail = to_emit % 8u;
            /* The run must be physically complete: num_groups * bit_width bytes. */
            const size_t tail_bytes = (tail * ubw + 7u) / 8u;
            if (num_groups > SIZE_MAX / ubw || num_groups * ubw > src_len - pos) {
                return PQ_ERR_CORRUPT;
            }
            uint32_t *dst = out + written;

            if (full_groups > 0) {
                unpack_groups_fast(src + pos, full_groups, bit_width, dst);
            }
            if (tail > 0) {
                unpack_bits_generic(
                    src + pos + full_groups * ubw, tail_bytes, bit_width,
                    dst + full_groups * 8u, tail
                );
            }
            if (out_eq_max != NULL) {
                uint32_t max_seen = 0;
                for (size_t i = 0; i < to_emit; i++) {
                    if (dst[i] > max_seen) max_seen = dst[i];
                    eq_max += (size_t)(dst[i] == max_val);
                }
                if (max_seen > max_val) return PQ_ERR_CORRUPT;
            } else if (check_max) {
                uint32_t max_seen = 0;
                for (size_t i = 0; i < to_emit; i++) {
                    if (dst[i] > max_seen) max_seen = dst[i];
                }
                if (max_seen > max_val) return PQ_ERR_CORRUPT;
            }
            pos += num_groups * ubw;
            written += to_emit;
        } else {
            /* RLE run: (header >> 1) copies of one little-endian value. */
            const size_t run_len = (size_t)(header >> 1);
            if (val_bytes > src_len - pos) {
                return PQ_ERR_CORRUPT;
            }
            uint32_t val = load_le_n(src + pos, val_bytes);
            val &= mask;
            pos += val_bytes;
            if (run_len == 0) {
                continue;
            }
            if (val > max_val) {
                return PQ_ERR_CORRUPT;
            }
            const size_t to_emit = (run_len < remaining) ? run_len : remaining;
            for (size_t i = 0; i < to_emit; i++) {
                out[written + i] = val;
            }
            if (val == max_val) {
                eq_max += to_emit;
            }
            written += to_emit;
        }
    }

    if (out_consumed != NULL) *out_consumed = pos;
    if (out_eq_max != NULL) *out_eq_max = eq_max;
    return PQ_OK;
}

int32_t pq_rle_decode_v1_levels(
    const uint8_t *src,
    size_t         src_len,
    int32_t        max_level,
    uint32_t      *out,
    size_t         count,
    size_t        *out_consumed
) {
    if (max_level <= 0 || count == 0) {
        if (max_level <= 0 && out != NULL && count > 0) memset(out, 0, count * sizeof(*out));
        if (out_consumed != NULL) *out_consumed = 0;
        return PQ_OK;
    }
    if (src == NULL || src_len < 4u) {
        return PQ_ERR_CORRUPT;
    }
    const uint32_t block_len = pq_load_u32_le(src);
    if ((size_t)block_len > src_len - 4u) {
        return PQ_ERR_CORRUPT;
    }
    int32_t rc = pq_rle_decode_hybrid(
        src + 4u, (size_t)block_len, pq_bit_width(max_level),
        (uint32_t)max_level, out, count, NULL, NULL
    );
    if (rc != PQ_OK) {
        return rc;
    }
    if (out_consumed != NULL) {
        *out_consumed = 4u + (size_t)block_len;
    }
    return PQ_OK;
}