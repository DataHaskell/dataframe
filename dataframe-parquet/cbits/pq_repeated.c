#include "pq_internal.h"

#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define PQ_MAX_REPEATED_LEVELS (128u * 1024u * 1024u)
#define PQ_MAX_REPEATED_BYTES  (512u * 1024u * 1024u)

typedef struct {
    pq_repeated_slab_t *slab;
    size_t              rep_cap;
    size_t              def_cap;
    size_t              val_bytes_len;
    size_t              val_bytes_cap;
    size_t              offs_cap;
} rep_builder_t;

static size_t fixed_phys_stride(int32_t phys_type) {
    switch (phys_type) {
    case PQ_TYPE_BOOLEAN: return 1u;
    case PQ_TYPE_INT32:
    case PQ_TYPE_FLOAT:   return 4u;
    case PQ_TYPE_INT64:
    case PQ_TYPE_DOUBLE:  return 8u;
    case PQ_TYPE_INT96:   return 12u;
    default:              return 0u;
    }
}

static int32_t load_repeated_fixed_dict(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    int32_t                  phys_type,
    size_t                   stride,
    pq_scratch_t            *scratch
) {
    int32_t rc = pq_decompress_dict_page(src, hdr, scratch);
    if (rc != PQ_OK) return rc;

    const size_t n = (size_t)scratch->dict_num_values;
    if (phys_type == PQ_TYPE_BOOLEAN) {
        if (!pq_values_fit(true, n, 1u, scratch->dict_raw_len)) return PQ_ERR_CORRUPT;
        rc = pq_grow((void **)&scratch->dict_conv, &scratch->dict_conv_cap, n, 1u, 1024u);
        if (rc != PQ_OK) return rc;
        pq_unpack_bools(scratch->dict_raw, scratch->dict_conv, n);
        return PQ_OK;
    }
    return pq_values_fit(false, n, stride, scratch->dict_raw_len) ? PQ_OK : PQ_ERR_CORRUPT;
}

static int32_t append_fixed_values(
    rep_builder_t *b, int32_t phys_type, size_t stride,
    int32_t encoding, const pq_data_page_view_t *view, int has_dict, pq_scratch_t *scratch
) {
    const size_t n = view->n_present;
    if (n == 0) return PQ_OK;
    if (n > ((size_t)PQ_MAX_REPEATED_BYTES - b->val_bytes_len) / stride) return PQ_ERR_OOM;

    const size_t add_bytes = n * stride;
    int32_t rc = pq_grow(
        (void **)&b->slab->values, &b->val_bytes_cap, b->val_bytes_len + add_bytes, 1u, 1024u
    );
    if (rc != PQ_OK) return rc;
    uint8_t *dst = b->slab->values + b->val_bytes_len;

    if (encoding == PQ_ENC_PLAIN) {
        if (phys_type == PQ_TYPE_BOOLEAN) {
            if (!pq_values_fit(true, n, 1u, view->values_len)) return PQ_ERR_CORRUPT;
            pq_unpack_bools(view->values, dst, n);
        } else {
            if (!pq_values_fit(false, n, stride, view->values_len)) return PQ_ERR_CORRUPT;
            memcpy(dst, view->values, add_bytes);
        }
    } else if (encoding == PQ_ENC_DICT) {
        uint32_t *indices = NULL;
        rc = pq_decode_dict_indices(view, has_dict, scratch, &indices);
        if (rc != PQ_OK) return rc;
        const uint8_t *dict =
            (phys_type == PQ_TYPE_BOOLEAN) ? scratch->dict_conv : scratch->dict_raw;
        pq_gather_dict(stride, dict, indices, dst, n);
    } else if (encoding == PQ_ENC_RLE && phys_type == PQ_TYPE_BOOLEAN) {
        rc = pq_decode_rle_bools(view->values, view->values_len, dst, n, scratch);
        if (rc != PQ_OK) return rc;
    } else {
        return PQ_ERR_UNSUPPORTED;
    }

    b->val_bytes_len += add_bytes;
    b->slab->n_values += n;
    return PQ_OK;
}

static int32_t append_bytes_values(
    rep_builder_t *b, int32_t phys_type, int32_t fixed_byte_len,
    int32_t encoding, const pq_data_page_view_t *view, int has_dict, pq_scratch_t *scratch
) {
    const size_t n = view->n_present;
    if (n == 0) return PQ_OK;
    if (n > SIZE_MAX - 1u - b->slab->n_values) return PQ_ERR_OOM;

    int32_t rc = pq_grow(
        (void **)&b->slab->value_offsets, &b->offs_cap,
        b->slab->n_values + n + 1u, sizeof(int64_t), 256u
    );
    if (rc != PQ_OK) return rc;

    pq_byte_src_t s;
    rc = pq_byte_src_open(&s, phys_type, fixed_byte_len, encoding, view, has_dict, scratch);
    if (rc == PQ_ERR_OVERFLOW) rc = PQ_ERR_OOM; /* dict length sum overflowed size_t */
    if (rc != PQ_OK) return rc;
    size_t cur = b->val_bytes_len;
    if (s.max_bytes > (size_t)PQ_MAX_REPEATED_BYTES - cur) return PQ_ERR_OOM;
    rc = pq_grow((void **)&b->slab->values, &b->val_bytes_cap, cur + s.max_bytes, 1u, 1024u);
    if (rc != PQ_OK) return rc;

    int64_t *offs = b->slab->value_offsets + b->slab->n_values + 1u;
    for (size_t i = 0; i < n; i++) {
        const uint8_t *ptr = NULL;
        size_t len = 0;
        rc = pq_byte_src_next(&s, &ptr, &len);
        if (rc != PQ_OK) return rc;
        if (len > 0) {
            memcpy(b->slab->values + cur, ptr, len);
            cur += len;
        }
        offs[i] = (int64_t)cur;
    }

    b->val_bytes_len = cur;
    b->slab->n_values += n;
    return PQ_OK;
}

int32_t pq_decode_repeated_slice(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    int32_t                  max_rep,
    int32_t                  max_def,
    pq_repeated_slab_t      *out_slab,
    pq_scratch_t            *scratch
) {
    if (src == NULL || out_slab == NULL || scratch == NULL || max_rep <= 0 || max_def < 0) {
        return PQ_ERR_CORRUPT;
    }
    memset(out_slab, 0, sizeof(*out_slab));

    const int is_bytes =
        (phys_type == PQ_TYPE_BYTE_ARRAY || phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY);
    const size_t fixed_stride = is_bytes ? 0u : fixed_phys_stride(phys_type);
    if (is_bytes && phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY && fixed_byte_len <= 0) {
        return PQ_ERR_CORRUPT;
    }
    if (!is_bytes && fixed_stride == 0u) {
        return PQ_ERR_UNSUPPORTED;
    }

    rep_builder_t b = { .slab = out_slab };
    int32_t rc = PQ_OK;

    if (is_bytes) {
        rc = pq_grow((void **)&out_slab->value_offsets, &b.offs_cap, 1u, sizeof(int64_t), 256u);
        if (rc != PQ_OK) goto fail;
        out_slab->value_offsets[0] = 0;
    }

    pq_scratch_reset_dict(scratch);
    int has_dict = 0, seen_data = 0;

    pq_page_iter_t iter;
    rc = pq_page_iter_init(&iter, src);
    if (rc != PQ_OK) goto fail;

    pq_page_header_t hdr;
    int32_t next_rc;
    int has_page;
    while ((next_rc = pq_page_iter_next(&iter, &hdr, &has_page)) == PQ_OK && has_page) {
        if (hdr.page_kind == PQ_PAGE_DICTIONARY) {
            if (has_dict || seen_data) { rc = PQ_ERR_CORRUPT; goto fail; }
            rc = is_bytes
                ? pq_load_bytes_dict(src, &hdr, phys_type, fixed_byte_len, scratch)
                : load_repeated_fixed_dict(src, &hdr, phys_type, fixed_stride, scratch);
            if (rc != PQ_OK) goto fail;
            has_dict = 1;
            continue;
        }
        seen_data = 1;
        pq_data_page_view_t view;
        rc = pq_prepare_data_page(src, &hdr, max_rep, max_def, scratch, &view);
        if (rc != PQ_OK) goto fail;

        if (view.num_values > 0) {
            if (view.num_values > (size_t)PQ_MAX_REPEATED_LEVELS - out_slab->n_levels) {
                rc = PQ_ERR_OOM;
                goto fail;
            }
            const size_t new_n = out_slab->n_levels + view.num_values;
            rc = pq_grow((void **)&out_slab->rep_levels, &b.rep_cap, new_n, sizeof(int32_t), 256u);
            if (rc != PQ_OK) goto fail;
            rc = pq_grow((void **)&out_slab->def_levels, &b.def_cap, new_n, sizeof(int32_t), 256u);
            if (rc != PQ_OK) goto fail;

            int32_t *rep_dst = out_slab->rep_levels + out_slab->n_levels;
            int32_t *def_dst = out_slab->def_levels + out_slab->n_levels;
            for (size_t i = 0; i < view.num_values; i++) {
                rep_dst[i] = (int32_t)view.rep_levels[i];
                def_dst[i] = (max_def > 0) ? (int32_t)view.def_levels[i] : 0;
            }
            out_slab->n_levels = new_n;
        }

        rc = is_bytes
            ? append_bytes_values(
                  &b, phys_type, fixed_byte_len, hdr.encoding, &view, has_dict, scratch
              )
            : append_fixed_values(
                  &b, phys_type, fixed_stride, hdr.encoding, &view, has_dict, scratch
              );
        if (rc != PQ_OK) goto fail;
    }

    if (next_rc != PQ_OK) { rc = next_rc; goto fail; }
    return PQ_OK;

fail:
    pq_repeated_slab_free(out_slab);
    return rc;
}

void pq_repeated_slab_free(pq_repeated_slab_t *slab) {
    if (slab == NULL) return;
    free(slab->rep_levels);
    free(slab->def_levels);
    free(slab->values);
    free(slab->value_offsets);
    memset(slab, 0, sizeof(*slab));
}