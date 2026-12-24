#include "pq_internal.h"

#include <stddef.h>
#include <stdint.h>
#include <string.h>
#ifdef __ARM_NEON
#include <arm_neon.h>
#endif

typedef struct {
    int32_t phys_a;
    int32_t phys_b;
    uint8_t src_stride;
    uint8_t dst_stride;
} fixed_spec_t;

static const fixed_spec_t FIXED_SPECS[7] = {
    [PQ_OUT_RAW32]         = { PQ_TYPE_INT32,   PQ_TYPE_FLOAT,  4,  4 },
    [PQ_OUT_RAW64]         = { PQ_TYPE_INT64,   PQ_TYPE_DOUBLE, 8,  8 },
    [PQ_OUT_RAW96]         = { PQ_TYPE_INT96,   PQ_TYPE_INT96,  12, 12 },
    [PQ_OUT_WIDEN_I32_I64] = { PQ_TYPE_INT32,   PQ_TYPE_INT32,  4,  8 },
    [PQ_OUT_BOOL_U8]       = { PQ_TYPE_BOOLEAN, PQ_TYPE_BOOLEAN, 0, 1 },
    [PQ_OUT_DEC32_F64]     = { PQ_TYPE_INT32,   PQ_TYPE_INT32,  4,  8 },
    [PQ_OUT_DEC64_F64]     = { PQ_TYPE_INT64,   PQ_TYPE_INT64,  8,  8 },
};

void pq_unpack_bools(const uint8_t *src, uint8_t *dst, size_t count) {
    size_t i = 0;
#ifdef __ARM_NEON
    static const uint8_t bit_mask_data[8] = { 1, 2, 4, 8, 16, 32, 64, 128 };
    const uint8x8_t masks = vld1_u8(bit_mask_data);
    const uint8x8_t ones = vdup_n_u8(1);
    for (; i + 64u <= count; i += 64u) {
        const uint8_t *in = src + (i >> 3);
        for (size_t b = 0; b < 8u; b++) {
            vst1_u8(dst + i + b * 8u, vmin_u8(vand_u8(vdup_n_u8(in[b]), masks), ones));
        }
    }
#endif
    for (; i + 8u <= count; i += 8u) {
        const uint8_t b = src[i >> 3];
        for (unsigned k = 0; k < 8u; k++) {
            dst[i + k] = (uint8_t)((b >> k) & 1u);
        }
    }
    for (; i < count; i++) {
        dst[i] = (uint8_t)((src[i >> 3] >> (i & 7u)) & 1u);
    }
}

int32_t pq_decode_rle_bools(
    const uint8_t *src, size_t src_len, uint8_t *dst, size_t count, pq_scratch_t *scratch
) {
    if (count == 0) return PQ_OK;
    if (src == NULL || src_len < 4u) return PQ_ERR_CORRUPT;
    const uint32_t rle_len = pq_load_u32_le(src);
    if ((size_t)rle_len > src_len - 4u) return PQ_ERR_CORRUPT;
    int32_t rc = pq_grow(
        (void **)&scratch->idx_buf, &scratch->idx_cap, count, sizeof(uint32_t), 1024u
    );
    if (rc != PQ_OK) return rc;
    rc = pq_rle_decode_hybrid(
        src + 4u, (size_t)rle_len, 1, 1u, scratch->idx_buf, count, NULL, NULL
    );
    if (rc != PQ_OK) return rc;
    for (size_t i = 0; i < count; i++) {
        dst[i] = (uint8_t)(scratch->idx_buf[i] & 1u);
    }
    return PQ_OK;
}

/* Uses fixed-size memcpy to avoid strict-aliasing UB while emitting single loads/stores. */
void pq_gather_dict(
    size_t          stride,
    const uint8_t  *dict,
    const uint32_t *indices,
    uint8_t        *dst,
    size_t          count
) {
    switch (stride) {
    case 1u:
        for (size_t i = 0; i < count; i++) dst[i] = dict[indices[i]];
        break;
    case 4u:
        for (size_t i = 0; i < count; i++)
            memcpy(dst + i * 4u, dict + (size_t)indices[i] * 4u, 4u);
        break;
    case 8u:
        for (size_t i = 0; i < count; i++)
            memcpy(dst + i * 8u, dict + (size_t)indices[i] * 8u, 8u);
        break;
    case 12u:
        for (size_t i = 0; i < count; i++)
            memcpy(dst + i * 12u, dict + (size_t)indices[i] * 12u, 12u);
        break;
    default:
        break;
    }
}

static void convert_plain_dense(
    int32_t out_kind, size_t dst_stride, double dec_div,
    const uint8_t *src, uint8_t *dst, size_t count
) {
    switch (out_kind) {
    case PQ_OUT_RAW32:
    case PQ_OUT_RAW64:
    case PQ_OUT_RAW96:
        if (count > 0) memcpy(dst, src, count * dst_stride);
        break;
    case PQ_OUT_WIDEN_I32_I64:
        for (size_t i = 0; i < count; i++) {
            int64_t v = (int64_t)pq_load_i32_le(src + i * 4u);
            memcpy(dst + i * 8u, &v, 8u);
        }
        break;
    case PQ_OUT_DEC32_F64:
        for (size_t i = 0; i < count; i++) {
            double v = (double)pq_load_i32_le(src + i * 4u) / dec_div;
            memcpy(dst + i * 8u, &v, 8u);
        }
        break;
    case PQ_OUT_DEC64_F64:
        for (size_t i = 0; i < count; i++) {
            double v = (double)pq_load_i64_le(src + i * 8u) / dec_div;
            memcpy(dst + i * 8u, &v, 8u);
        }
        break;
    case PQ_OUT_BOOL_U8:
        pq_unpack_bools(src, dst, count);
        break;
    default:
        break;
    }
}

/* Scatters n_present dense values in-place across num_values slots, zero-filling nulls.
 * Backward traversal guarantees target index >= source index (never overlaps unread data). */
static void spread_by_defs(
    uint8_t *dst, size_t stride, const uint32_t *defs,
    size_t num_values, size_t n_present, uint32_t max_def
) {
    size_t src_i = n_present;
    for (size_t i = num_values; i > 0; i--) {
        const size_t dst_i = i - 1u;
        if (defs[dst_i] == max_def) {
            src_i--;
            if (dst_i != src_i) {
                memcpy(dst + dst_i * stride, dst + src_i * stride, stride);
            }
        } else {
            memset(dst + dst_i * stride, 0, stride);
        }
    }
}

static int32_t load_fixed_dict(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    int32_t                  out_kind,
    double                   dec_div,
    size_t                   src_stride,
    size_t                   dst_stride,
    pq_scratch_t            *scratch,
    const uint8_t          **out_dict_ptr
) {
    int32_t rc = pq_decompress_dict_page(src, hdr, scratch);
    if (rc != PQ_OK) return rc;

    const size_t n = (size_t)scratch->dict_num_values;
    if (out_kind == PQ_OUT_BOOL_U8) {
        if ((n + 7u) / 8u > scratch->dict_raw_len) return PQ_ERR_CORRUPT;
    } else if (n > scratch->dict_raw_len / src_stride) {
        return PQ_ERR_CORRUPT;
    }

    if (out_kind == PQ_OUT_RAW32 || out_kind == PQ_OUT_RAW64 || out_kind == PQ_OUT_RAW96) {
        *out_dict_ptr = scratch->dict_raw;
        return PQ_OK;
    }

    rc = pq_grow(
        (void **)&scratch->dict_conv, &scratch->dict_conv_cap, n * dst_stride, 1u, 4096u
    );
    if (rc != PQ_OK) return rc;
    convert_plain_dense(out_kind, dst_stride, dec_div, scratch->dict_raw, scratch->dict_conv, n);
    *out_dict_ptr = scratch->dict_conv;
    return PQ_OK;
}

int32_t pq_decode_fixed_slice(
    const pq_slice_source_t *src,
    const pq_fixed_dst_t    *dst,
    const pq_validity_dst_t *valid,
    pq_scratch_t            *scratch
) {
    if (src == NULL || dst == NULL || scratch == NULL ||
        dst->expected_rows < 0 || dst->dst_row_offset < 0 ||
        (dst->expected_rows > 0 && dst->values == NULL)) {
        return PQ_ERR_CORRUPT;
    }
    if (dst->out_kind < 0 || dst->out_kind >= 7) {
        return PQ_ERR_UNSUPPORTED;
    }
    const fixed_spec_t spec = FIXED_SPECS[dst->out_kind];
    if (dst->phys_type != spec.phys_a && dst->phys_type != spec.phys_b) {
        return PQ_ERR_UNSUPPORTED;
    }

    const size_t src_stride = spec.src_stride;
    const size_t dst_stride = spec.dst_stride;
    const int32_t max_def = (valid != NULL && valid->max_def > 0) ? valid->max_def : 0;
    const size_t expected_rows = (size_t)dst->expected_rows;
    uint8_t *base_dst = dst->values + (size_t)dst->dst_row_offset * dst_stride;

    pq_scratch_reset_dict(scratch);
    const uint8_t *dict_ptr = NULL;
    int has_dict = 0;

    pq_page_iter_t iter;
    int32_t rc = pq_page_iter_init(&iter, src);
    if (rc != PQ_OK) return rc;

    size_t rows_written = 0;
    pq_page_header_t hdr;
    int32_t next_rc;
    while ((next_rc = pq_page_iter_next(&iter, &hdr)) > 0) {
        if (hdr.page_kind == PQ_PAGE_DICTIONARY) {
            if (has_dict) return PQ_ERR_CORRUPT;
            rc = load_fixed_dict(
                src, &hdr, dst->out_kind, dst->decimal_divisor,
                src_stride, dst_stride, scratch, &dict_ptr
            );
            if (rc != PQ_OK) return rc;
            has_dict = 1;
            continue;
        }
        if ((size_t)hdr.num_values > expected_rows - rows_written) {
            return PQ_ERR_CORRUPT;
        }

        pq_data_page_view_t view;
        rc = pq_prepare_data_page(src, &hdr, 0, max_def, scratch, &view);
        if (rc != PQ_OK) return rc;

        pq_bitmap_write_defs(
            valid, rows_written, view.def_levels, view.num_values, view.n_present
        );

        uint8_t *page_dst = base_dst + rows_written * dst_stride;
        if (view.n_present == 0) {
            if (view.num_values > 0) memset(page_dst, 0, view.num_values * dst_stride);
            rows_written += view.num_values;
            if (rows_written == expected_rows) break;
            continue;
        }

        if (hdr.encoding == PQ_ENC_PLAIN) {
            if (dst->out_kind == PQ_OUT_BOOL_U8) {
                if ((view.n_present + 7u) / 8u > view.values_len) return PQ_ERR_CORRUPT;
            } else if (view.n_present > view.values_len / src_stride) {
                return PQ_ERR_CORRUPT;
            }
            convert_plain_dense(
                dst->out_kind, dst_stride, dst->decimal_divisor,
                view.values, page_dst, view.n_present
            );
        } else if (hdr.encoding == PQ_ENC_DICT) {
            uint32_t *indices = NULL;
            rc = pq_decode_dict_indices(&view, has_dict, scratch, &indices);
            if (rc != PQ_OK) return rc;
            pq_gather_dict(dst_stride, dict_ptr, indices, page_dst, view.n_present);
        } else if (hdr.encoding == PQ_ENC_RLE && dst->out_kind == PQ_OUT_BOOL_U8) {
            rc = pq_decode_rle_bools(
                view.values, view.values_len, page_dst, view.n_present, scratch
            );
            if (rc != PQ_OK) return rc;
        } else {
            return PQ_ERR_UNSUPPORTED;
        }

        if (view.n_present < view.num_values) {
            spread_by_defs(
                page_dst, dst_stride, view.def_levels,
                view.num_values, view.n_present, (uint32_t)max_def
            );
        }
        rows_written += view.num_values;
        if (rows_written == expected_rows) break;
    }

    if (next_rc < 0) return next_rc;
    return (rows_written == expected_rows) ? PQ_OK : PQ_ERR_CORRUPT;
}