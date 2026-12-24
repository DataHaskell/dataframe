#ifndef DATAFRAME_PARQUET_INTERNAL_H
#define DATAFRAME_PARQUET_INTERNAL_H

#include "pq_types.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#if defined(__BYTE_ORDER__) && defined(__ORDER_LITTLE_ENDIAN__) && \
    (__BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__)
#error "dataframe-parquet C kernels require a little-endian host"
#endif

typedef struct {
    const uint8_t *ptr;
    uint32_t       len;
} pq_str_ref_t;

struct pq_scratch {
    pq_ext_decompress_fn ext_decompress;

    uint8_t      *decomp_buf;
    size_t        decomp_cap;

    uint8_t      *dict_raw;
    size_t        dict_raw_cap;
    size_t        dict_raw_len;
    int32_t       dict_num_values;

    uint8_t      *dict_conv;
    size_t        dict_conv_cap;

    pq_str_ref_t *dict_strs;
    size_t        dict_str_cap;

    uint32_t     *def_buf;
    size_t        def_cap;
    uint32_t     *rep_buf;
    size_t        rep_cap;
    uint32_t     *idx_buf;
    size_t        idx_cap;
};

/* Unified overflow-checked geometric growth (implemented in pq_scratch.c). */
int32_t pq_grow(void **buf, size_t *cap, size_t need, size_t elem_size, size_t min_cap);
void    pq_scratch_reset_dict(pq_scratch_t *s);

/* Safe unaligned little-endian loads. */
static inline uint32_t pq_load_u32_le(const uint8_t *p) {
    uint32_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline int32_t pq_load_i32_le(const uint8_t *p) {
    int32_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline int64_t pq_load_i64_le(const uint8_t *p) {
    int64_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

/* Minimum bit width required to represent integers in [0 .. max_val]. */
static inline int32_t pq_bit_width(int32_t max_val) {
    return (max_val <= 0) ? 0 : (32 - __builtin_clz((uint32_t)max_val));
}

/* Unsigned LEB128 varint reader shared by Thrift and RLE decoders. */
static inline bool pq_read_uvarint64(
    const uint8_t *buf, size_t len, size_t *pos, uint64_t *out
) {
    uint64_t res = 0;
    for (unsigned shift = 0; shift < 64u; shift += 7u) {
        if (*pos >= len) {
            return false;
        }
        uint8_t b = buf[(*pos)++];
        if (shift == 63u && b > 1u) {
            return false;
        }
        res |= (uint64_t)(b & 0x7Fu) << shift;
        if ((b & 0x80u) == 0u) {
            *out = res;
            return true;
        }
    }
    return false;
}

static inline bool pq_read_uvarint32(
    const uint8_t *buf, size_t len, size_t *pos, uint32_t *out
) {
    uint64_t v = 0;
    if (!pq_read_uvarint64(buf, len, pos, &v) || v > UINT32_MAX) {
        return false;
    }
    *out = (uint32_t)v;
    return true;
}

/* RLE/bit-packed hybrid decoders (implemented in pq_rle.c).
 * Pass max_val = UINT32_MAX to skip range validation. */
int32_t pq_rle_decode_hybrid(
    const uint8_t *src,
    size_t         src_len,
    int32_t        bit_width,
    uint32_t       max_val,
    uint32_t      *out,
    size_t         count,
    size_t        *out_consumed,
    size_t        *out_eq_max
);

int32_t pq_rle_probe_uniform(
    const uint8_t *src,
    size_t         src_len,
    int32_t        bit_width,
    uint32_t       max_val,
    size_t         count,
    uint32_t      *out_val
);

int32_t pq_rle_decode_v1_levels(
    const uint8_t *src,
    size_t         src_len,
    int32_t        max_level,
    uint32_t      *out,
    size_t         count,
    size_t        *out_consumed,
    size_t        *out_eq_max
);

/* Unified page iterator, decompression, and shared dictionary helpers (pq_decompress.c). */
typedef struct {
    const pq_slice_source_t *src;
    size_t                   pos;
    size_t                   end;
    size_t                   page_idx;
    int                      yielded_dict;
} pq_page_iter_t;

typedef struct {
    const uint8_t *values;
    size_t         values_len;
    uint32_t      *def_levels;
    uint32_t      *rep_levels;
    size_t         num_values;
    size_t         n_present;
} pq_data_page_view_t;

int32_t pq_page_iter_init(pq_page_iter_t *it, const pq_slice_source_t *src);
int32_t pq_page_iter_next(pq_page_iter_t *it, pq_page_header_t *out_hdr);

int32_t pq_decompress_dict_page(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    pq_scratch_t            *scratch
);

int32_t pq_load_bytes_dict(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    pq_scratch_t            *scratch
);

int32_t pq_decode_dict_indices(
    const pq_data_page_view_t *view,
    int                        has_dict,
    pq_scratch_t              *scratch,
    uint32_t                 **out_indices
);

int32_t pq_prepare_data_page(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    int32_t                  max_rep,
    int32_t                  max_def,
    pq_scratch_t            *scratch,
    pq_data_page_view_t     *out_view
);

/* Shared fixed-width unpack & dictionary gather helpers (pq_fixed.c). */
void    pq_unpack_bools(const uint8_t *src, uint8_t *dst, size_t count);
int32_t pq_decode_rle_bools(
    const uint8_t *src,
    size_t         src_len,
    uint8_t       *dst,
    size_t         count,
    pq_scratch_t  *scratch
);
void    pq_gather_dict(
    size_t          stride,
    const uint8_t  *dict,
    const uint32_t *indices,
    uint8_t        *dst,
    size_t          count
);

/* Race-free validity bitmap writer (pq_bitmap.c). */
void pq_bitmap_write_defs(
    const pq_validity_dst_t *valid,
    size_t                   row_in_slice,
    const uint32_t          *def_levels,
    size_t                   count,
    size_t                   n_present
);

#endif /* DATAFRAME_PARQUET_INTERNAL_H */