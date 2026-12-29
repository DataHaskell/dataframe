#include "pq_internal.h"

#include <stdlib.h>

int32_t pq_grow(
    void **buf, size_t *cap, size_t need, size_t elem_size, size_t min_cap
) {
    if (*cap >= need) {
        return PQ_OK;
    }
    if (elem_size == 0 || need > SIZE_MAX / elem_size) {
        return PQ_ERR_OOM;
    }
    const size_t max_elems = SIZE_MAX / elem_size;
    size_t next_cap = (*cap == 0) ? min_cap : *cap;
    if (next_cap == 0) {
        next_cap = 1u; /* min_cap == 0 must not stall the doubling loop */
    }
    if (next_cap > max_elems) {
        next_cap = max_elems;
    }
    while (next_cap < need) {
        next_cap = (next_cap > max_elems / 2u) ? need : (next_cap * 2u);
    }
    void *grown = realloc(*buf, next_cap * elem_size);
    if (grown == NULL) {
        return PQ_ERR_OOM;
    }
    *buf = grown;
    *cap = next_cap;
    return PQ_OK;
}

pq_scratch_t *pq_scratch_new(pq_ext_decompress_fn ext_decompress) {
    pq_scratch_t *s = (pq_scratch_t *)calloc(1, sizeof(*s));
    if (s != NULL) {
        s->ext_decompress = ext_decompress;
    }
    return s;
}

void pq_scratch_free(pq_scratch_t *s) {
    if (s == NULL) {
        return;
    }
    free(s->decomp_buf);
    free(s->dict_raw);
    free(s->dict_conv);
    free(s->dict_strs);
    free(s->def_buf);
    free(s->rep_buf);
    free(s->idx_buf);
    free(s);
}

void pq_scratch_reset_dict(pq_scratch_t *s) {
    s->dict_raw_len = 0;
    s->dict_num_values = 0;
}