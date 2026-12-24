#include "pq_internal.h"

#include <stddef.h>
#include <stdint.h>
#include <string.h>

static int32_t validate_range(size_t file_len, int64_t offset, int64_t length) {
    if (offset < 0 || length < 0 ||
        (uint64_t)offset > (uint64_t)file_len ||
        (uint64_t)length > (uint64_t)(file_len - (size_t)offset)) {
        return PQ_ERR_CORRUPT;
    }
    return PQ_OK;
}

static int32_t decompress_into(
    const pq_slice_source_t *src,
    pq_scratch_t            *scratch,
    const uint8_t           *comp,
    size_t                   comp_len,
    size_t                   uncomp_len,
    int32_t                  is_compressed,
    uint8_t                 *dst_buf,
    const uint8_t          **out_ptr
) {
    if (src->codec == PQ_CODEC_UNCOMPRESSED || !is_compressed) {
        if (comp_len != uncomp_len) {
            return PQ_ERR_CORRUPT;
        }
        *out_ptr = comp;
        return PQ_OK;
    }
    if (comp_len == 0 && uncomp_len == 0) {
        *out_ptr = comp;
        return PQ_OK;
    }
    if (scratch->ext_decompress == NULL) {
        return PQ_ERR_UNSUPPORTED;
    }
    int64_t got = scratch->ext_decompress(
        src->codec, comp, comp_len, dst_buf, uncomp_len
    );
    if (got < 0 || (uint64_t)got != (uint64_t)uncomp_len) {
        return PQ_ERR_DECOMPRESS;
    }
    *out_ptr = dst_buf;
    return PQ_OK;
}

int32_t pq_page_iter_init(pq_page_iter_t *it, const pq_slice_source_t *src) {
    if (it == NULL || src == NULL || (src->file_len > 0 && src->file_bytes == NULL)) {
        return PQ_ERR_CORRUPT;
    }
    memset(it, 0, sizeof(*it));
    it->src = src;

    if (src->is_parsed) {
        if (src->num_parsed_pages > 0 && src->parsed_pages == NULL) {
            return PQ_ERR_CORRUPT;
        }
        it->yielded_dict = (src->parsed_dict == NULL);
        return PQ_OK;
    }

    if (src->raw_dict_offset >= 0) {
        if (src->raw_dict_len <= 0 ||
            validate_range(src->file_len, src->raw_dict_offset, src->raw_dict_len) != PQ_OK) {
            return PQ_ERR_CORRUPT;
        }
        it->yielded_dict = 0;
    } else {
        it->yielded_dict = 1;
    }

    if (validate_range(src->file_len, src->raw_data_offset, src->raw_data_len) != PQ_OK) {
        return PQ_ERR_CORRUPT;
    }
    it->pos = (size_t)src->raw_data_offset;
    it->end = it->pos + (size_t)src->raw_data_len;
    return PQ_OK;
}

int32_t pq_page_iter_next(pq_page_iter_t *it, pq_page_header_t *out_hdr) {
    const pq_slice_source_t *src = it->src;

    if (src->is_parsed) {
        if (!it->yielded_dict) {
            it->yielded_dict = 1;
            const pq_page_header_t *dh = src->parsed_dict;
            if (dh->page_kind != PQ_PAGE_DICTIONARY ||
                dh->uncompressed_bytes < 0 || dh->compressed_bytes < 0 ||
                validate_range(src->file_len, dh->payload_offset, dh->compressed_bytes) != PQ_OK) {
                return PQ_ERR_CORRUPT;
            }
            *out_hdr = *dh;
            return 1;
        }
        while (it->page_idx < src->num_parsed_pages) {
            const pq_page_header_t *ph = &src->parsed_pages[it->page_idx++];
            if (ph->uncompressed_bytes < 0 || ph->compressed_bytes < 0 ||
                validate_range(src->file_len, ph->payload_offset, ph->compressed_bytes) != PQ_OK) {
                return PQ_ERR_CORRUPT;
            }
            if (ph->page_kind == PQ_PAGE_INDEX) {
                continue;
            }
            *out_hdr = *ph;
            return 1;
        }
        return 0;
    }

    if (!it->yielded_dict) {
        it->yielded_dict = 1;
        const size_t off = (size_t)src->raw_dict_offset;
        const size_t len = (size_t)src->raw_dict_len;
        pq_page_header_t dh;
        int32_t rc = pq_parse_page_header(src->file_bytes + off, len, &dh);
        if (rc != PQ_OK) {
            return rc;
        }
        if (dh.page_kind != PQ_PAGE_DICTIONARY ||
            dh.header_bytes <= 0 || (size_t)dh.header_bytes > len ||
            (size_t)dh.compressed_bytes > len - (size_t)dh.header_bytes) {
            return PQ_ERR_CORRUPT;
        }
        dh.payload_offset = (int64_t)(off + (size_t)dh.header_bytes);
        *out_hdr = dh;
        return 1;
    }

    while (it->pos < it->end) {
        const size_t rem = it->end - it->pos;
        pq_page_header_t ph;
        int32_t rc = pq_parse_page_header(src->file_bytes + it->pos, rem, &ph);
        if (rc != PQ_OK) {
            return rc;
        }
        if (ph.header_bytes <= 0 || (size_t)ph.header_bytes > rem ||
            (size_t)ph.compressed_bytes > rem - (size_t)ph.header_bytes) {
            return PQ_ERR_CORRUPT;
        }
        ph.payload_offset = (int64_t)(it->pos + (size_t)ph.header_bytes);
        it->pos += (size_t)ph.header_bytes + (size_t)ph.compressed_bytes;
        if (ph.page_kind == PQ_PAGE_INDEX) {
            continue;
        }
        *out_hdr = ph;
        return 1;
    }
    return 0;
}

int32_t pq_decompress_dict_page(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    pq_scratch_t            *scratch
) {
    if (hdr->page_kind != PQ_PAGE_DICTIONARY ||
        hdr->num_values < 0 || hdr->uncompressed_bytes < 0 || hdr->compressed_bytes < 0) {
        return PQ_ERR_CORRUPT;
    }
    if (hdr->encoding != PQ_ENC_PLAIN && hdr->encoding != PQ_ENC_DICT) {
        return PQ_ERR_UNSUPPORTED;
    }

    const size_t uncomp_len = (size_t)hdr->uncompressed_bytes;
    int32_t rc = pq_grow(
        (void **)&scratch->dict_raw, &scratch->dict_raw_cap, uncomp_len, 1u, 4096u
    );
    if (rc != PQ_OK) {
        return rc;
    }

    const uint8_t *out_ptr = NULL;
    rc = decompress_into(
        src, scratch, src->file_bytes + (size_t)hdr->payload_offset,
        (size_t)hdr->compressed_bytes, uncomp_len, 1, scratch->dict_raw, &out_ptr
    );
    if (rc != PQ_OK) {
        return rc;
    }
    if (out_ptr != scratch->dict_raw && uncomp_len > 0) {
        memcpy(scratch->dict_raw, out_ptr, uncomp_len);
    }
    scratch->dict_raw_len = uncomp_len;
    scratch->dict_num_values = hdr->num_values;
    return PQ_OK;
}

int32_t pq_load_bytes_dict(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    pq_scratch_t            *scratch
) {
    int32_t rc = pq_decompress_dict_page(src, hdr, scratch);
    if (rc != PQ_OK) {
        return rc;
    }
    const size_t n = (size_t)scratch->dict_num_values;
    const uint8_t *raw = scratch->dict_raw;
    const size_t raw_len = scratch->dict_raw_len;
    const size_t min_entry =
        (phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY) ? (size_t)fixed_byte_len : 4u;
    if (min_entry == 0u || n > raw_len / min_entry) {
        return PQ_ERR_CORRUPT;
    }

    rc = pq_grow(
        (void **)&scratch->dict_strs, &scratch->dict_str_cap, n, sizeof(pq_str_ref_t), 1024u
    );
    if (rc != PQ_OK) {
        return rc;
    }

    if (phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY) {
        const size_t flen = (size_t)fixed_byte_len;
        for (size_t k = 0; k < n; k++) {
            scratch->dict_strs[k].ptr = raw + k * flen;
            scratch->dict_strs[k].len = (uint32_t)flen;
        }
        return PQ_OK;
    }

    size_t pos = 0;
    for (size_t k = 0; k < n; k++) {
        if (4u > raw_len - pos) {
            return PQ_ERR_CORRUPT;
        }
        const uint32_t slen = pq_load_u32_le(raw + pos);
        pos += 4u;
        if ((size_t)slen > raw_len - pos) {
            return PQ_ERR_CORRUPT;
        }
        scratch->dict_strs[k].ptr = raw + pos;
        scratch->dict_strs[k].len = slen;
        pos += (size_t)slen;
    }
    return PQ_OK;
}

int32_t pq_decode_dict_indices(
    const pq_data_page_view_t *view,
    int                        has_dict,
    pq_scratch_t              *scratch,
    uint32_t                 **out_indices
) {
    if (!has_dict || scratch->dict_num_values <= 0) {
        return PQ_ERR_CORRUPT;
    }
    if (view->n_present == 0) {
        *out_indices = NULL;
        return PQ_OK;
    }
    if (view->values == NULL || view->values_len == 0) {
        return PQ_ERR_CORRUPT;
    }
    int32_t rc = pq_grow(
        (void **)&scratch->idx_buf, &scratch->idx_cap, view->n_present, sizeof(uint32_t), 1024u
    );
    if (rc != PQ_OK) {
        return rc;
    }
    rc = pq_rle_decode_hybrid(
        view->values + 1u, view->values_len - 1u, (int32_t)view->values[0],
        (uint32_t)(scratch->dict_num_values - 1), scratch->idx_buf, view->n_present,
        NULL, NULL
    );
    if (rc != PQ_OK) {
        return rc;
    }
    *out_indices = scratch->idx_buf;
    return PQ_OK;
}

/* Decodes a raw RLE/bit-packed def-level block; on flat pages (max_rep == 0),
 * skips def_buf allocation/fill when a single RLE run covers the entire page. */
static int32_t decode_def_block(
    const uint8_t       *lvl,
    size_t               lvl_len,
    int32_t              max_rep,
    int32_t              max_def,
    size_t               num_values,
    pq_scratch_t        *scratch,
    pq_data_page_view_t *out_view
) {
    const int32_t bw = pq_bit_width(max_def);
    if (max_rep == 0) {
        uint32_t uniform_val = 0;
        int32_t probe = pq_rle_probe_uniform(
            lvl, lvl_len, bw, (uint32_t)max_def, num_values, &uniform_val
        );
        if (probe < 0) return probe;
        if (probe > 0) {
            out_view->def_levels = NULL;
            out_view->n_present = (uniform_val == (uint32_t)max_def) ? num_values : 0u;
            return PQ_OK;
        }
    }
    int32_t rc = pq_grow(
        (void **)&scratch->def_buf, &scratch->def_cap, num_values, sizeof(uint32_t), 1024u
    );
    if (rc != PQ_OK) return rc;

    size_t n_present = 0;
    rc = pq_rle_decode_hybrid(
        lvl, lvl_len, bw, (uint32_t)max_def, scratch->def_buf, num_values,
        NULL, &n_present
    );
    if (rc != PQ_OK) return rc;
    out_view->def_levels = scratch->def_buf;
    out_view->n_present = n_present;
    return PQ_OK;
}

int32_t pq_prepare_data_page(
    const pq_slice_source_t *src,
    const pq_page_header_t  *hdr,
    int32_t                  max_rep,
    int32_t                  max_def,
    pq_scratch_t            *scratch,
    pq_data_page_view_t     *out_view
) {
    if (hdr->num_values < 0 || hdr->uncompressed_bytes < 0 || hdr->compressed_bytes < 0) {
        return PQ_ERR_CORRUPT;
    }
    if (hdr->encoding != PQ_ENC_PLAIN && hdr->encoding != PQ_ENC_DICT &&
        hdr->encoding != PQ_ENC_RLE) {
        return PQ_ERR_UNSUPPORTED;
    }

    memset(out_view, 0, sizeof(*out_view));
    const size_t num_values = (size_t)hdr->num_values;
    if (num_values == 0) {
        return PQ_OK;
    }
    out_view->num_values = num_values;
    out_view->n_present = num_values;

    const size_t comp_len = (size_t)hdr->compressed_bytes;
    const size_t uncomp_len = (size_t)hdr->uncompressed_bytes;
    const uint8_t *payload = src->file_bytes + (size_t)hdr->payload_offset;

    if (max_rep > 0) {
        int32_t rc = pq_grow(
            (void **)&scratch->rep_buf, &scratch->rep_cap, num_values, sizeof(uint32_t), 1024u
        );
        if (rc != PQ_OK) return rc;
    }

    if (hdr->page_kind == PQ_PAGE_DATA) {
        if ((max_rep > 0 && hdr->rep_encoding != PQ_ENC_RLE) ||
            (max_def > 0 && hdr->def_encoding != PQ_ENC_RLE)) {
            return PQ_ERR_UNSUPPORTED;
        }
        if (src->codec != PQ_CODEC_UNCOMPRESSED) {
            int32_t rc = pq_grow(
                (void **)&scratch->decomp_buf, &scratch->decomp_cap, uncomp_len, 1u, 4096u
            );
            if (rc != PQ_OK) return rc;
        }
        const uint8_t *page_buf = NULL;
        int32_t rc = decompress_into(
            src, scratch, payload, comp_len, uncomp_len, 1, scratch->decomp_buf, &page_buf
        );
        if (rc != PQ_OK) return rc;

        size_t off = 0;
        if (max_rep > 0) {
            size_t consumed = 0;
            rc = pq_rle_decode_v1_levels(
                page_buf + off, uncomp_len - off, max_rep, scratch->rep_buf,
                num_values, &consumed, NULL
            );
            if (rc != PQ_OK) return rc;
            off += consumed;
            out_view->rep_levels = scratch->rep_buf;
        }
        if (max_def > 0) {
            if (4u > uncomp_len - off) return PQ_ERR_CORRUPT;
            const uint32_t block_len = pq_load_u32_le(page_buf + off);
            if ((size_t)block_len > uncomp_len - off - 4u) return PQ_ERR_CORRUPT;
            rc = decode_def_block(
                page_buf + off + 4u, (size_t)block_len, max_rep, max_def,
                num_values, scratch, out_view
            );
            if (rc != PQ_OK) return rc;
            off += 4u + (size_t)block_len;
        }
        out_view->values = page_buf + off;
        out_view->values_len = uncomp_len - off;
    } else if (hdr->page_kind == PQ_PAGE_DATA_V2) {
        if (hdr->rep_byte_len < 0 || hdr->def_byte_len < 0) {
            return PQ_ERR_CORRUPT;
        }
        const size_t rep_len = (size_t)hdr->rep_byte_len;
        const size_t def_len = (size_t)hdr->def_byte_len;
        if (rep_len > comp_len || def_len > comp_len - rep_len ||
            rep_len > uncomp_len || def_len > uncomp_len - rep_len) {
            return PQ_ERR_CORRUPT;
        }
        const size_t level_bytes = rep_len + def_len;
        const size_t uncomp_val_len = uncomp_len - level_bytes;

        if (max_rep > 0) {
            int32_t rc = pq_rle_decode_hybrid(
                payload, rep_len, pq_bit_width(max_rep), (uint32_t)max_rep,
                scratch->rep_buf, num_values, NULL, NULL
            );
            if (rc != PQ_OK) return rc;
            out_view->rep_levels = scratch->rep_buf;
        }
        if (max_def > 0) {
            int32_t rc = decode_def_block(
                payload + rep_len, def_len, max_rep, max_def,
                num_values, scratch, out_view
            );
            if (rc != PQ_OK) return rc;
        }
        if (src->codec != PQ_CODEC_UNCOMPRESSED && hdr->is_compressed) {
            int32_t rc = pq_grow(
                (void **)&scratch->decomp_buf, &scratch->decomp_cap, uncomp_val_len, 1u, 4096u
            );
            if (rc != PQ_OK) return rc;
        }
        const uint8_t *val_buf = NULL;
        int32_t rc = decompress_into(
            src, scratch, payload + level_bytes, comp_len - level_bytes,
            uncomp_val_len, hdr->is_compressed, scratch->decomp_buf, &val_buf
        );
        if (rc != PQ_OK) return rc;
        out_view->values = val_buf;
        out_view->values_len = uncomp_val_len;
    } else {
        return PQ_ERR_CORRUPT;
    }
    return PQ_OK;
}