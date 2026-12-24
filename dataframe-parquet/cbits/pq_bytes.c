#include "pq_internal.h"

#include <limits.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

struct pq_byte_slab {
    uint8_t *bytes;
    size_t   bytes_len;
    size_t   bytes_cap;
    int64_t *offs;
    size_t   rows;
};

typedef struct {
    int             growable;
    pq_byte_slab_t *slab;
    uint8_t        *bytes;
    size_t          bytes_len;
    size_t          bytes_cap;
    int32_t        *offs32;
    int64_t        *offs64;
} bytes_writer_t;

static inline void writer_set_off(bytes_writer_t *w, size_t idx, size_t val) {
    if (w->growable) {
        w->offs64[idx] = (int64_t)val;
    } else {
        w->offs32[idx] = (int32_t)val;
    }
}

static int32_t writer_reserve(bytes_writer_t *w, size_t add_bytes) {
    if (add_bytes > SIZE_MAX - w->bytes_len) {
        return w->growable ? PQ_ERR_OOM : PQ_ERR_OVERFLOW;
    }
    const size_t need = w->bytes_len + add_bytes;
    if (!w->growable) {
        return (need <= w->bytes_cap && need <= (size_t)INT32_MAX) ? PQ_OK : PQ_ERR_OVERFLOW;
    }
    int32_t rc = pq_grow((void **)&w->bytes, &w->bytes_cap, need, 1u, 4096u);
    if (rc == PQ_OK) {
        w->slab->bytes = w->bytes;
        w->slab->bytes_cap = w->bytes_cap;
    }
    return rc;
}

static int32_t decode_plain_fixed_bytes(
    bytes_writer_t *w, const pq_data_page_view_t *view,
    size_t flen, size_t row_base, uint32_t max_def
) {
    if (view->n_present > view->values_len / flen) return PQ_ERR_CORRUPT;
    const size_t page_bytes = view->n_present * flen;
    int32_t rc = writer_reserve(w, page_bytes);
    if (rc != PQ_OK) return rc;

    size_t cur = w->bytes_len;
    if (view->n_present == view->num_values) {
        if (page_bytes > 0) memcpy(w->bytes + cur, view->values, page_bytes);
        for (size_t i = 0; i < view->num_values; i++) {
            cur += flen;
            writer_set_off(w, row_base + i + 1u, cur);
        }
    } else {
        size_t j = 0;
        for (size_t i = 0; i < view->num_values; i++) {
            if (view->def_levels[i] == max_def) {
                memcpy(w->bytes + cur, view->values + j * flen, flen);
                cur += flen;
                j++;
            }
            writer_set_off(w, row_base + i + 1u, cur);
        }
    }
    w->bytes_len = cur;
    return PQ_OK;
}

static int32_t decode_plain_var_bytes(
    bytes_writer_t *w, const pq_data_page_view_t *view,
    size_t row_base, uint32_t max_def
) {
    if (view->n_present > view->values_len / 4u) return PQ_ERR_CORRUPT;
    if (w->growable) {
        int32_t rc = writer_reserve(w, view->values_len - view->n_present * 4u);
        if (rc != PQ_OK) return rc;
    }

    const uint8_t *src = view->values;
    const size_t src_len = view->values_len;
    const uint32_t *defs = (view->n_present == view->num_values) ? NULL : view->def_levels;
    size_t pos = 0;
    size_t cur = w->bytes_len;

    for (size_t i = 0; i < view->num_values; i++) {
        if (defs == NULL || defs[i] == max_def) {
            if (4u > src_len - pos) return PQ_ERR_CORRUPT;
            const uint32_t slen = pq_load_u32_le(src + pos);
            pos += 4u;
            if ((size_t)slen > src_len - pos) return PQ_ERR_CORRUPT;
            if (!w->growable &&
                ((size_t)slen > w->bytes_cap - cur ||
                 (size_t)slen > (size_t)INT32_MAX - cur)) {
                return PQ_ERR_OVERFLOW;
            }
            if (slen > 0) {
                memcpy(w->bytes + cur, src + pos, (size_t)slen);
                cur += (size_t)slen;
                pos += (size_t)slen;
            }
        }
        writer_set_off(w, row_base + i + 1u, cur);
    }
    w->bytes_len = cur;
    return PQ_OK;
}

static int32_t decode_dict_bytes(
    bytes_writer_t *w, const pq_data_page_view_t *view,
    size_t row_base, uint32_t max_def, int has_dict, pq_scratch_t *scratch
) {
    uint32_t *indices = NULL;
    int32_t rc = pq_decode_dict_indices(view, has_dict, scratch, &indices);
    if (rc != PQ_OK) return rc;

    const pq_str_ref_t *dict = scratch->dict_strs;
    size_t page_bytes = 0;
    for (size_t j = 0; j < view->n_present; j++) {
        const size_t slen = (size_t)dict[indices[j]].len;
        if (slen > SIZE_MAX - page_bytes) {
            return w->growable ? PQ_ERR_OOM : PQ_ERR_OVERFLOW;
        }
        page_bytes += slen;
    }

    rc = writer_reserve(w, page_bytes);
    if (rc != PQ_OK) return rc;

    const uint32_t *defs = (view->n_present == view->num_values) ? NULL : view->def_levels;
    size_t cur = w->bytes_len;
    size_t j = 0;
    for (size_t i = 0; i < view->num_values; i++) {
        if (defs == NULL || defs[i] == max_def) {
            const pq_str_ref_t ref = dict[indices[j++]];
            if (ref.len > 0) {
                memcpy(w->bytes + cur, ref.ptr, (size_t)ref.len);
                cur += (size_t)ref.len;
            }
        }
        writer_set_off(w, row_base + i + 1u, cur);
    }
    w->bytes_len = cur;
    return PQ_OK;
}

static int32_t decode_bytes_common(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    size_t                   expected_rows,
    const pq_validity_dst_t *valid,
    bytes_writer_t          *w,
    pq_scratch_t            *scratch
) {
    if (phys_type != PQ_TYPE_BYTE_ARRAY &&
        !(phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY && fixed_byte_len > 0)) {
        return PQ_ERR_UNSUPPORTED;
    }

    const int32_t max_def = (valid != NULL && valid->max_def > 0) ? valid->max_def : 0;
    pq_scratch_reset_dict(scratch);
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
            rc = pq_load_bytes_dict(src, &hdr, phys_type, fixed_byte_len, scratch);
            if (rc != PQ_OK) return rc;
            has_dict = 1;
            continue;
        }
        if ((size_t)hdr.num_values > expected_rows - rows_written) return PQ_ERR_CORRUPT;

        pq_data_page_view_t view;
        rc = pq_prepare_data_page(src, &hdr, 0, max_def, scratch, &view);
        if (rc != PQ_OK) return rc;

        pq_bitmap_write_defs(
            valid, rows_written, view.def_levels, view.num_values, view.n_present
        );

        if (view.n_present == 0) {
            for (size_t i = 0; i < view.num_values; i++) {
                writer_set_off(w, rows_written + i + 1u, w->bytes_len);
            }
            rows_written += view.num_values;
            if (rows_written == expected_rows) break;
            continue;
        }

        if (hdr.encoding == PQ_ENC_PLAIN) {
            rc = (phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY)
                ? decode_plain_fixed_bytes(
                      w, &view, (size_t)fixed_byte_len, rows_written, (uint32_t)max_def
                  )
                : decode_plain_var_bytes(w, &view, rows_written, (uint32_t)max_def);
        } else if (hdr.encoding == PQ_ENC_DICT) {
            rc = decode_dict_bytes(
                w, &view, rows_written, (uint32_t)max_def, has_dict, scratch
            );
        } else {
            return PQ_ERR_UNSUPPORTED;
        }
        if (rc != PQ_OK) return rc;
        rows_written += view.num_values;
        if (rows_written == expected_rows) break;
    }

    if (next_rc < 0) return next_rc;
    return (rows_written == expected_rows) ? PQ_OK : PQ_ERR_CORRUPT;
}

size_t pq_byte_slab_length(const pq_byte_slab_t *slab) {
    return (slab != NULL) ? slab->bytes_len : 0u;
}

void pq_byte_slab_free(pq_byte_slab_t *slab) {
    if (slab == NULL) return;
    free(slab->bytes);
    free(slab->offs);
    free(slab);
}

void pq_byte_slab_splice(
    const pq_byte_slab_t *slab,
    size_t                byte_base,
    int64_t               row_base,
    uint8_t              *dst_bytes,
    void                 *dst_offsets,
    int32_t               use_offs64
) {
    if (slab == NULL) return;
    if (slab->bytes_len > 0 && slab->bytes != NULL) {
        memcpy(dst_bytes + byte_base, slab->bytes, slab->bytes_len);
    }
    if (use_offs64) {
        int64_t *out64 = (int64_t *)dst_offsets + row_base + 1;
        const int64_t base64 = (int64_t)byte_base;
        for (size_t i = 0; i < slab->rows; i++) out64[i] = base64 + slab->offs[i + 1u];
    } else {
        int32_t *out32 = (int32_t *)dst_offsets + row_base + 1;
        const int32_t base32 = (int32_t)byte_base;
        for (size_t i = 0; i < slab->rows; i++) out32[i] = base32 + (int32_t)slab->offs[i + 1u];
    }
}

int32_t pq_decode_bytes_direct(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    int64_t                  expected_rows,
    uint8_t                 *dst_bytes,
    size_t                   dst_bytes_cap,
    int32_t                 *dst_offs32,
    const pq_validity_dst_t *valid,
    pq_scratch_t            *scratch
) {
    if (src == NULL || scratch == NULL || expected_rows < 0 || dst_offs32 == NULL ||
        (dst_bytes_cap > 0 && dst_bytes == NULL)) {
        return PQ_ERR_CORRUPT;
    }
    dst_offs32[0] = 0;
    bytes_writer_t w = {
        .growable = 0,
        .bytes = dst_bytes,
        .bytes_cap = dst_bytes_cap,
        .offs32 = dst_offs32,
    };
    return decode_bytes_common(
        src, phys_type, fixed_byte_len, (size_t)expected_rows, valid, &w, scratch
    );
}

int32_t pq_decode_bytes_slab(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    int64_t                  expected_rows,
    const pq_validity_dst_t *valid,
    pq_byte_slab_t         **out_slab,
    pq_scratch_t            *scratch
) {
    if (out_slab != NULL) *out_slab = NULL;
    if (src == NULL || scratch == NULL || out_slab == NULL || expected_rows < 0) {
        return PQ_ERR_CORRUPT;
    }

    const size_t rows = (size_t)expected_rows;
    if (rows > SIZE_MAX / sizeof(int64_t) - 1u) return PQ_ERR_OOM;

    pq_byte_slab_t *slab = (pq_byte_slab_t *)calloc(1, sizeof(*slab));
    if (slab == NULL) return PQ_ERR_OOM;
    slab->offs = (int64_t *)malloc((rows + 1u) * sizeof(int64_t));
    if (slab->offs == NULL) {
        free(slab);
        return PQ_ERR_OOM;
    }
    slab->offs[0] = 0;
    slab->rows = rows;

    bytes_writer_t w = { .growable = 1, .slab = slab, .offs64 = slab->offs };
    int32_t rc = decode_bytes_common(
        src, phys_type, fixed_byte_len, rows, valid, &w, scratch
    );
    if (rc != PQ_OK) {
        pq_byte_slab_free(slab);
        return rc;
    }
    slab->bytes_len = w.bytes_len;
    *out_slab = slab;
    return PQ_OK;
}