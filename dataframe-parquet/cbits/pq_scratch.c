#include "pq_internal.h"

#include <stdlib.h>

static uint8_t *ensure_bytes(uint8_t **buf, size_t *cap, size_t need) {
    if (need > SIZE_MAX - PQ_SCRATCH_PAD) {
        return NULL;
    }
    size_t required = need + PQ_SCRATCH_PAD;
    if (*cap >= required) {
        return *buf;
    }
    size_t next_cap = (*cap == 0) ? 4096u : *cap;
    while (next_cap < required) {
        if (next_cap > SIZE_MAX / 2u) {
            next_cap = required;
            break;
        }
        next_cap *= 2u;
    }
    uint8_t *grown = (uint8_t *)realloc(*buf, next_cap);
    if (grown == NULL) {
        return NULL;
    }
    *buf = grown;
    *cap = next_cap;
    return grown;
}

pq_scratch_t *pq_scratch_new(pq_ext_decompress_fn ext_decompress) {
    pq_scratch_t *scratch = (pq_scratch_t *)calloc(1, sizeof(*scratch));
    if (scratch != NULL) {
        scratch->ext_decompress = ext_decompress;
    }
    return scratch;
}

void pq_scratch_free(pq_scratch_t *scratch) {
    if (scratch == NULL) {
        return;
    }
    free(scratch->decomp_buf);
    free(scratch->dict_raw);
    free(scratch->dict_conv);
    free(scratch->dict_str_ptrs);
    free(scratch->dict_str_lens);
    free(scratch->def_buf);
    free(scratch->rep_buf);
    free(scratch->idx_buf);
    free(scratch);
}

void pq_scratch_reset_dict(pq_scratch_t *s) {
    s->dict_raw_len = 0;
    s->dict_num_values = 0;
}

uint8_t *pq_scratch_ensure_decomp(pq_scratch_t *s, size_t need) {
    return ensure_bytes(&s->decomp_buf, &s->decomp_cap, need);
}

uint8_t *pq_scratch_ensure_dict_raw(pq_scratch_t *s, size_t need) {
    return ensure_bytes(&s->dict_raw, &s->dict_raw_cap, need);
}

uint8_t *pq_scratch_ensure_dict_conv(pq_scratch_t *s, size_t need) {
    return ensure_bytes(&s->dict_conv, &s->dict_conv_cap, need);
}

int32_t pq_scratch_ensure_dict_strs(pq_scratch_t *s, size_t count) {
    if (s->dict_str_cap >= count) {
        return PQ_OK;
    }
    if (count > SIZE_MAX / sizeof(const uint8_t *)) {
        return PQ_ERR_OOM;
    }
    size_t next_cap = (s->dict_str_cap == 0) ? 1024u : s->dict_str_cap;
    while (next_cap < count) {
        if (next_cap > SIZE_MAX / 2u) {
            next_cap = count;
            break;
        }
        next_cap *= 2u;
    }
    if (next_cap > SIZE_MAX / sizeof(const uint8_t *)) {
        next_cap = count;
    }
    const uint8_t **ptrs =
        (const uint8_t **)realloc(s->dict_str_ptrs, next_cap * sizeof(*ptrs));
    if (ptrs == NULL) {
        return PQ_ERR_OOM;
    }
    s->dict_str_ptrs = ptrs;

    uint32_t *lens =
        (uint32_t *)realloc(s->dict_str_lens, next_cap * sizeof(*lens));
    if (lens == NULL) {
        return PQ_ERR_OOM;
    }
    s->dict_str_lens = lens;
    s->dict_str_cap = next_cap;
    return PQ_OK;
}

uint32_t *pq_scratch_ensure_u32(uint32_t **buf, size_t *cap, size_t count) {
    if (*cap >= count) {
        return *buf;
    }
    if (count > SIZE_MAX / sizeof(uint32_t)) {
        return NULL;
    }
    size_t next_cap = (*cap == 0) ? 1024u : *cap;
    while (next_cap < count) {
        if (next_cap > SIZE_MAX / 2u) {
            next_cap = count;
            break;
        }
        next_cap *= 2u;
    }
    if (next_cap > SIZE_MAX / sizeof(uint32_t)) {
        next_cap = count;
    }
    uint32_t *grown = (uint32_t *)realloc(*buf, next_cap * sizeof(uint32_t));
    if (grown == NULL) {
        return NULL;
    }
    *buf = grown;
    *cap = next_cap;
    return grown;
}