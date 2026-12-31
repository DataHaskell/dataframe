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
    const pq_slice_source_t *src, pq_scratch_t *scratch, const uint8_t *comp,
    size_t comp_len, size_t uncomp_len, int32_t is_compressed,
    uint8_t *dst_buf, const uint8_t **out_ptr
) {
    if (src->codec == PQ_CODEC_UNCOMPRESSED || !is_compressed) {
        if (comp_len != uncomp_len) return PQ_ERR_CORRUPT;
        *out_ptr = comp;
        return PQ_OK;
    }
    if (comp_len == 0 && uncomp_len == 0) {
        *out_ptr = comp;
        return PQ_OK;
    }
    if (scratch->ext_decompress == NULL) return PQ_ERR_UNSUPPORTED;
    int64_t got = scratch->ext_decompress(src->codec, comp, comp_len, dst_buf, uncomp_len);
    if (got < 0) return PQ_ERR_DECOMPRESS;
    if ((uint64_t)got != uncomp_len) return PQ_ERR_CORRUPT;
    *out_ptr = dst_buf;
    return PQ_OK;
}

int32_t pq_page_iter_init(pq_page_iter_t *it, const pq_slice_source_t *src) {
    if (it == NULL || src == NULL || (src->file_len > 0 && src->file_bytes == NULL)) return PQ_ERR_CORRUPT;
    memset(it, 0, sizeof(*it));
    it->src = src;

    if (src->is_parsed) {
        if (src->num_parsed_pages > 0 && src->parsed_pages == NULL) return PQ_ERR_CORRUPT;
        it->yielded_dict = (src->parsed_dict == NULL);
        return PQ_OK;
    }

    if (validate_range(src->file_len, src->raw_data_offset, src->raw_data_len) != PQ_OK) return PQ_ERR_CORRUPT;
    if (src->raw_dict_offset >= 0) {
        if (src->raw_dict_len <= 0 ||
            validate_range(src->file_len, src->raw_dict_offset, src->raw_dict_len) != PQ_OK) {
            return PQ_ERR_CORRUPT;
        }
        it->in_dict = 1;
        it->pos = (size_t)src->raw_dict_offset;
        it->end = it->pos + (size_t)src->raw_dict_len;
    } else {
        if (src->raw_dict_offset != -1 || src->raw_dict_len != 0) return PQ_ERR_CORRUPT;
        it->pos = (size_t)src->raw_data_offset;
        it->end = it->pos + (size_t)src->raw_data_len;
    }
    return PQ_OK;
}

static bool is_skippable(int32_t page_kind) {
    return page_kind == PQ_PAGE_INDEX || page_kind == PQ_PAGE_SKIP;
}

static int32_t read_raw_header(const uint8_t *file, size_t off, size_t len, pq_page_header_t *hdr) {
    int32_t rc = pq_parse_page_header(file + off, len, hdr);
    if (rc != PQ_OK) return rc;
    if (hdr->header_bytes <= 0 || (size_t)hdr->header_bytes > len ||
        (size_t)hdr->compressed_bytes > len - (size_t)hdr->header_bytes ||
        off + (size_t)hdr->header_bytes > INT64_MAX) return PQ_ERR_CORRUPT;
    hdr->payload_offset = (int64_t)(off + (size_t)hdr->header_bytes);
    return PQ_OK;
}

int32_t pq_page_iter_next(pq_page_iter_t *it, pq_page_header_t *out_hdr, int *out_has_page) {
    const pq_slice_source_t *src = it->src;
    *out_has_page = 0;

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
            *out_has_page = 1;
            return PQ_OK;
        }
        while (it->page_idx < src->num_parsed_pages) {
            const pq_page_header_t *ph = &src->parsed_pages[it->page_idx++];
            if (ph->uncompressed_bytes < 0 || ph->compressed_bytes < 0 ||
                validate_range(src->file_len, ph->payload_offset, ph->compressed_bytes) != PQ_OK) {
                return PQ_ERR_CORRUPT;
            }
            if (is_skippable(ph->page_kind)) continue;
            *out_hdr = *ph;
            *out_has_page = 1;
            return PQ_OK;
        }
        return PQ_OK;
    }

    for (;;) {
        while (it->pos < it->end) {
            int32_t rc = read_raw_header(src->file_bytes, it->pos, it->end - it->pos, out_hdr);
            if (rc != PQ_OK) return rc;
            it->pos += (size_t)out_hdr->header_bytes + (size_t)out_hdr->compressed_bytes;
            if (is_skippable(out_hdr->page_kind)) continue;
            if (it->in_dict) {
                if (out_hdr->page_kind != PQ_PAGE_DICTIONARY || it->yielded_dict) return PQ_ERR_CORRUPT;
                it->yielded_dict = 1;
            }
            *out_has_page = 1;
            return PQ_OK;
        }
        if (!it->in_dict) return PQ_OK;
        if (!it->yielded_dict) return PQ_ERR_CORRUPT;
        it->in_dict = 0;
        it->pos = (size_t)src->raw_data_offset;
        it->end = it->pos + (size_t)src->raw_data_len;
    }
}

/* Bound scratch allocations before passing any page to a codec. */
#define PQ_MAX_PAGE_BYTES  (128 * 1024 * 1024)
#define PQ_MAX_PAGE_VALUES (32 * 1024 * 1024)

static int32_t dict_status(const pq_page_header_t *hdr) {
    if (hdr->page_kind != PQ_PAGE_DICTIONARY ||
        hdr->num_values < 0 || hdr->num_values > PQ_MAX_PAGE_VALUES ||
        hdr->compressed_bytes < 0 || hdr->uncompressed_bytes < 0 ||
        hdr->uncompressed_bytes > PQ_MAX_PAGE_BYTES) return PQ_ERR_CORRUPT;
    return (hdr->encoding == PQ_ENC_PLAIN || hdr->encoding == PQ_ENC_DICT)
        ? PQ_OK : PQ_ERR_UNSUPPORTED;
}

static int32_t data_status(const pq_page_header_t *hdr, int32_t phys_type,
                           int32_t max_rep, int32_t max_def) {
    if (hdr->num_values < 0 || hdr->num_values > PQ_MAX_PAGE_VALUES ||
        hdr->compressed_bytes < 0 || hdr->uncompressed_bytes < 0 ||
        hdr->uncompressed_bytes > PQ_MAX_PAGE_BYTES) return PQ_ERR_CORRUPT;
    if (hdr->page_kind == PQ_PAGE_DATA_V2) {
        const int64_t levels = (int64_t)hdr->rep_byte_len + hdr->def_byte_len;
        if (hdr->rep_byte_len < 0 || hdr->def_byte_len < 0 ||
            levels > hdr->compressed_bytes || levels > hdr->uncompressed_bytes) return PQ_ERR_CORRUPT;
    } else if (hdr->page_kind != PQ_PAGE_DATA) {
        return PQ_ERR_CORRUPT;
    } else if ((max_rep > 0 && hdr->rep_encoding != PQ_ENC_RLE) ||
               (max_def > 0 && hdr->def_encoding != PQ_ENC_RLE)) {
        return PQ_ERR_UNSUPPORTED;
    }
    return (hdr->encoding == PQ_ENC_PLAIN || hdr->encoding == PQ_ENC_DICT ||
            (phys_type == PQ_TYPE_BOOLEAN && hdr->encoding == PQ_ENC_RLE))
        ? PQ_OK : PQ_ERR_UNSUPPORTED;
}

int32_t pq_scan_raw_chunk(const pq_slice_source_t *src, int32_t max_def, int64_t expected_rows,
                          pq_page_header_t *dict, pq_page_header_t *pages, size_t cap,
                          size_t *out_count) {
    pq_page_iter_t it;
    if (src == NULL || src->is_parsed || expected_rows < 0 ||
        pq_page_iter_init(&it, src) != PQ_OK) return PQ_SCAN_INVALID;
    size_t count = 0;
    bool splittable = true, seen_data = false;
    dict->page_kind = PQ_PAGE_SKIP;
    pq_page_header_t hdr;
    int has_page;
    int32_t rc;
    while ((rc = pq_page_iter_next(&it, &hdr, &has_page)) == PQ_OK && has_page) {
        if (hdr.page_kind == PQ_PAGE_DICTIONARY) {
            if (dict->page_kind != PQ_PAGE_SKIP || seen_data) return PQ_SCAN_INVALID;
            rc = dict_status(&hdr);
            *dict = hdr;
        } else {
            seen_data = true;
            rc = data_status(&hdr, src->phys_type, 0, max_def);
            if (hdr.num_values < 0 || hdr.num_values > expected_rows) return PQ_SCAN_INVALID;
            expected_rows -= hdr.num_values;
            if (hdr.encoding == PQ_ENC_DICT && dict->page_kind == PQ_PAGE_SKIP) splittable = false;
            if (count < cap) pages[count++] = hdr;
            else splittable = false;
        }
        if (rc == PQ_ERR_CORRUPT) return PQ_SCAN_INVALID;
        if (rc != PQ_OK) splittable = false;
    }
    if (rc != PQ_OK || expected_rows != 0) return PQ_SCAN_INVALID;
    *out_count = count;
    return splittable && count > 1 ? PQ_SCAN_SPLITTABLE : PQ_SCAN_UNSPLITTABLE;
}

int32_t pq_decompress_dict_page(
    const pq_slice_source_t *src, const pq_page_header_t *hdr, pq_scratch_t *scratch
) {
    int32_t rc = dict_status(hdr);
    if (rc != PQ_OK) return rc;
    const size_t uncomp_len = (size_t)hdr->uncompressed_bytes;
    rc = pq_grow((void **)&scratch->dict_raw, &scratch->dict_raw_cap, uncomp_len, 1u, 4096u);
    if (rc != PQ_OK) return rc;
    const uint8_t *out_ptr = NULL;
    rc = decompress_into(
        src, scratch, src->file_bytes + (size_t)hdr->payload_offset,
        (size_t)hdr->compressed_bytes, uncomp_len, 1, scratch->dict_raw, &out_ptr
    );
    if (rc != PQ_OK) return rc;
    if (out_ptr != scratch->dict_raw && uncomp_len > 0) memcpy(scratch->dict_raw, out_ptr, uncomp_len);
    scratch->dict_raw_len = uncomp_len;
    scratch->dict_num_values = hdr->num_values;
    return PQ_OK;
}

int32_t pq_load_bytes_dict(
    const pq_slice_source_t *src, const pq_page_header_t *hdr,
    int32_t phys_type, int32_t fixed_byte_len, pq_scratch_t *scratch
) {
    int32_t rc = pq_decompress_dict_page(src, hdr, scratch);
    if (rc != PQ_OK) return rc;
    const size_t n = (size_t)scratch->dict_num_values;
    const uint8_t *raw = scratch->dict_raw;
    const size_t raw_len = scratch->dict_raw_len;
    const size_t min_entry = (phys_type == PQ_TYPE_FIXED_LEN_BYTE_ARRAY) ? (size_t)fixed_byte_len : 4u;
    if (min_entry == 0u || n > raw_len / min_entry) return PQ_ERR_CORRUPT;

    rc = pq_grow((void **)&scratch->dict_strs, &scratch->dict_str_cap, n, sizeof(pq_str_ref_t), 1024u);
    if (rc != PQ_OK) return rc;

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
        if (4u > raw_len - pos) return PQ_ERR_CORRUPT;
        const uint32_t slen = pq_load_u32_le(raw + pos);
        pos += 4u;
        if ((size_t)slen > raw_len - pos) return PQ_ERR_CORRUPT;
        scratch->dict_strs[k].ptr = raw + pos;
        scratch->dict_strs[k].len = slen;
        pos += (size_t)slen;
    }
    return PQ_OK;
}

int32_t pq_decode_dict_indices(
    const pq_data_page_view_t *view, int has_dict, pq_scratch_t *scratch, uint32_t **out_indices
) {
    if (!has_dict || scratch->dict_num_values <= 0) return PQ_ERR_CORRUPT;
    if (view->n_present == 0) {
        *out_indices = NULL;
        return PQ_OK;
    }
    if (view->values == NULL || view->values_len == 0) return PQ_ERR_CORRUPT;
    int32_t rc = pq_grow((void **)&scratch->idx_buf, &scratch->idx_cap, view->n_present, sizeof(uint32_t), 1024u);
    if (rc != PQ_OK) return rc;
    rc = pq_rle_decode_hybrid(
        view->values + 1u, view->values_len - 1u, (int32_t)view->values[0],
        (uint32_t)(scratch->dict_num_values - 1), scratch->idx_buf, view->n_present, NULL, NULL
    );
    if (rc != PQ_OK) return rc;
    *out_indices = scratch->idx_buf;
    return PQ_OK;
}

/* Decodes a raw RLE/bit-packed def-level block; on flat pages (max_rep == 0),
 * skips def_buf allocation/fill when a single RLE run covers the entire page. */
static int32_t decode_def_block(
    const uint8_t *lvl, size_t lvl_len, int32_t max_rep, int32_t max_def,
    size_t num_values, pq_scratch_t *scratch, pq_data_page_view_t *out_view
) {
    const int32_t bw = pq_bit_width(max_def);
    if (max_rep == 0) {
        uint32_t uniform_val = 0;
        int is_uniform = 0;
        int32_t probe = pq_rle_probe_uniform(
            lvl, lvl_len, bw, (uint32_t)max_def, num_values, &uniform_val, &is_uniform
        );
        if (probe != PQ_OK) return probe;
        if (is_uniform) {
            out_view->def_levels = NULL;
            out_view->n_present = (uniform_val == (uint32_t)max_def) ? num_values : 0u;
            return PQ_OK;
        }
    }
    int32_t rc = pq_grow((void **)&scratch->def_buf, &scratch->def_cap, num_values, sizeof(uint32_t), 1024u);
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
static bool is_width0_zero_run(const uint8_t *buf, size_t len, size_t n) {
    size_t pos = 0;
    uint32_t run = 0;
    return len == 0 || (n > 0 && pq_read_uvarint32(buf, len, &pos, &run) && pos == len && run == 2u * n);
}

int32_t pq_prepare_data_page(
    const pq_slice_source_t *src, const pq_page_header_t *hdr,
    int32_t max_rep, int32_t max_def, pq_scratch_t *scratch, pq_data_page_view_t *out_view
) {
    int32_t status = data_status(hdr, src->phys_type, max_rep, max_def);
    if (status != PQ_OK) return status;

    memset(out_view, 0, sizeof(*out_view));
    const size_t num_values = (size_t)hdr->num_values;
    out_view->num_values = num_values;
    out_view->n_present = num_values;

    const size_t comp_len = (size_t)hdr->compressed_bytes;
    const size_t uncomp_len = (size_t)hdr->uncompressed_bytes;
    const uint8_t *payload = src->file_bytes + (size_t)hdr->payload_offset;

    if (max_rep > 0 && num_values > 0) {
        int32_t rc = pq_grow(
            (void **)&scratch->rep_buf, &scratch->rep_cap, num_values, sizeof(uint32_t), 1024u
        );
        if (rc != PQ_OK) return rc;
    }

    if (hdr->page_kind == PQ_PAGE_DATA) {
        if (src->codec != PQ_CODEC_UNCOMPRESSED && uncomp_len > 0) {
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
        if (num_values == 0) {
            if (uncomp_len == 0) return PQ_OK;
            size_t off0 = 0;
            if (max_rep > 0) {
                if (4u > uncomp_len - off0 || pq_load_u32_le(page_buf + off0) != 0) return PQ_ERR_CORRUPT;
                off0 += 4u;
            }
            if (max_def > 0) {
                if (4u > uncomp_len - off0 || pq_load_u32_le(page_buf + off0) != 0) return PQ_ERR_CORRUPT;
                off0 += 4u;
            }
            return (off0 == uncomp_len) ? PQ_OK : PQ_ERR_CORRUPT;
        }

        size_t off = 0;
        if (max_rep > 0) {
            size_t consumed = 0;
            rc = pq_rle_decode_v1_levels(
                page_buf + off, uncomp_len - off, max_rep, scratch->rep_buf,
                num_values, &consumed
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
        const size_t rep_len = (size_t)hdr->rep_byte_len;
        const size_t def_len = (size_t)hdr->def_byte_len;
        /* Some writers emit width-zero RLE runs for flat/required V2 pages. */
        if ((max_rep == 0 && !is_width0_zero_run(payload, rep_len, num_values)) ||
            (max_def == 0 && !is_width0_zero_run(payload + rep_len, def_len, num_values)))
            return PQ_ERR_CORRUPT;
        const size_t level_bytes = rep_len + def_len;
        const size_t uncomp_val_len = uncomp_len - level_bytes;

        if (src->codec != PQ_CODEC_UNCOMPRESSED && hdr->is_compressed && uncomp_val_len > 0) {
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
        if (num_values == 0) return (rep_len == 0 && def_len == 0 && uncomp_val_len == 0) ? PQ_OK : PQ_ERR_CORRUPT;
        if (max_rep > 0) {
            rc = pq_rle_decode_hybrid(
                payload, rep_len, pq_bit_width(max_rep), (uint32_t)max_rep,
                scratch->rep_buf, num_values, NULL, NULL
            );
            if (rc != PQ_OK) return rc;
            out_view->rep_levels = scratch->rep_buf;
        }
        if (max_def > 0) {
            rc = decode_def_block(
                payload + rep_len, def_len, max_rep, max_def,
                num_values, scratch, out_view
            );
            if (rc != PQ_OK) return rc;
        }
        out_view->values = val_buf;
        out_view->values_len = uncomp_val_len;
    } else {
        return PQ_ERR_CORRUPT;
    }
    return PQ_OK;
}
