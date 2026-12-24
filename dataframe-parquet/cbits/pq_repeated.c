#include "pq_internal.h"

#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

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
        if ((n + 7u) / 8u > scratch->dict_raw_len) return PQ_ERR_CORRUPT;
        rc = pq_grow((void **)&scratch->dict_conv, &scratch->dict_conv_cap, n, 1u, 1024u);
        if (rc != PQ_OK) return rc;
        pq_unpack_bools(scratch->dict_raw, scratch->dict_conv, n);
        return PQ_OK;
    }
    return (n <= scratch->dict_raw_len / stride) ? PQ_OK : PQ_ERR_CORRUPT;
}

static int32_t append_fixed_values(
    rep_builder_t *b, int32_t phys_type, size_t stride,
    int32_t encoding, const pq_data_page_view_t *view, int has_dict, pq_scratch_t *scratch
) {
    const size_t n = view->n_present;
    if (n == 0) return PQ_OK;
    if (n > SIZE_MAX / stride || n * stride > SIZE_MAX - b->val_bytes_len) return PQ_ERR_OOM;

    const size_t add_bytes = n * stride;
    int32_t rc = pq_grow(
        (void **)&b->slab->values, &b->val_bytes_cap, b->val_bytes_len + add_bytes, 1u, 1024u
    );
    if (rc != PQ_OK) return rc;
    uint8_t *dst = b->slab->values + b->val_bytes_len;

    if (encoding == PQ_ENC_PLAIN) {
        if (phys_type == PQ_TYPE_BOOLEAN) {
            if ((n + 7u) / 8u > view->values_len) return PQ_ERR_CORRUPT;
            pq_unpack_bools(view->values, dst, n);
        } else {
            if (n > view->values_len / stride) return PQ_ERR_CORRUPT;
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

    size_t cur = b->val_bytes_len;
    int64_t *offs = b->slab->value_offsets + b->slab->n_values + 1u;

    if (encoding == PQ_ENC_PLAIN && phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY) {
        const size_t flen = (size_t)fixed_byte_len;
        if (n > view->values_len / flen) return PQ_ERR_CORRUPT;
        const size_t add = n * flen;
        if (add > SIZE_MAX - cur) return PQ_ERR_OOM;
        rc = pq_grow((void **)&b->slab->values, &b->val_bytes_cap, cur + add, 1u, 1024u);
        if (rc != PQ_OK) return rc;
        memcpy(b->slab->values + cur, view->values, add);
        for (size_t i = 0; i < n; i++) {
            cur += flen;
            offs[i] = (int64_t)cur;
        }
    } else if (encoding == PQ_ENC_PLAIN) {
        if (n > view->values_len / 4u) return PQ_ERR_CORRUPT;
        const size_t max_add = view->values_len - n * 4u;
        if (max_add > SIZE_MAX - cur) return PQ_ERR_OOM;
        rc = pq_grow((void **)&b->slab->values, &b->val_bytes_cap, cur + max_add, 1u, 1024u);
        if (rc != PQ_OK) return rc;
        size_t pos = 0;
        for (size_t i = 0; i < n; i++) {
            if (4u > view->values_len - pos) return PQ_ERR_CORRUPT;
            const uint32_t slen = pq_load_u32_le(view->values + pos);
            pos += 4u;
            if ((size_t)slen > view->values_len - pos) return PQ_ERR_CORRUPT;
            if (slen > 0) {
                memcpy(b->slab->values + cur, view->values + pos, (size_t)slen);
                cur += (size_t)slen;
                pos += (size_t)slen;
            }
            offs[i] = (int64_t)cur;
        }
    } else if (encoding == PQ_ENC_DICT) {
        uint32_t *indices = NULL;
        rc = pq_decode_dict_indices(view, has_dict, scratch, &indices);
        if (rc != PQ_OK) return rc;
        const pq_str_ref_t *dict = scratch->dict_strs;
        size_t add = 0;
        for (size_t i = 0; i < n; i++) {
            if ((size_t)dict[indices[i]].len > SIZE_MAX - add) return PQ_ERR_OOM;
            add += (size_t)dict[indices[i]].len;
        }
        if (add > SIZE_MAX - cur) return PQ_ERR_OOM;
        rc = pq_grow((void **)&b->slab->values, &b->val_bytes_cap, cur + add, 1u, 1024u);
        if (rc != PQ_OK) return rc;
        for (size_t i = 0; i < n; i++) {
            const pq_str_ref_t ref = dict[indices[i]];
            if (ref.len > 0) {
                memcpy(b->slab->values + cur, ref.ptr, (size_t)ref.len);
                cur += (size_t)ref.len;
            }
            offs[i] = (int64_t)cur;
        }
    } else {
        return PQ_ERR_UNSUPPORTED;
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
    int has_dict = 0;

    pq_page_iter_t iter;
    rc = pq_page_iter_init(&iter, src);
    if (rc != PQ_OK) goto fail;

    pq_page_header_t hdr;
    int32_t next_rc;
    while ((next_rc = pq_page_iter_next(&iter, &hdr)) > 0) {
        if (hdr.page_kind == PQ_PAGE_DICTIONARY) {
            if (has_dict) { rc = PQ_ERR_CORRUPT; goto fail; }
            rc = is_bytes
                ? pq_load_bytes_dict(src, &hdr, phys_type, fixed_byte_len, scratch)
                : load_repeated_fixed_dict(src, &hdr, phys_type, fixed_stride, scratch);
            if (rc != PQ_OK) goto fail;
            has_dict = 1;
            continue;
        }

        pq_data_page_view_t view;
        rc = pq_prepare_data_page(src, &hdr, max_rep, max_def, scratch, &view);
        if (rc != PQ_OK) goto fail;

        if (view.num_values > 0) {
            if (view.num_values > SIZE_MAX - out_slab->n_levels) { rc = PQ_ERR_OOM; goto fail; }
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

    if (next_rc < 0) { rc = next_rc; goto fail; }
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