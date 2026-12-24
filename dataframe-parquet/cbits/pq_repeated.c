#include "pq_types.h"

#include <stdlib.h>

int32_t pq_decode_repeated_slice(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    int32_t                  max_rep,
    int32_t                  max_def,
    pq_repeated_slab_t      *out_slab,
    pq_scratch_t            *scratch
) {
    (void)src;
    (void)phys_type;
    (void)fixed_byte_len;
    (void)max_rep;
    (void)max_def;
    (void)out_slab;
    (void)scratch;
    return PQ_ERR_UNSUPPORTED;
}

void pq_repeated_slab_free(pq_repeated_slab_t *slab) {
    if (slab == NULL) {
        return;
    }
    free(slab->rep_levels);
    free(slab->def_levels);
    free(slab->values);
    free(slab->value_offsets);
    slab->rep_levels = NULL;
    slab->def_levels = NULL;
    slab->n_levels = 0;
    slab->n_values = 0;
    slab->values = NULL;
    slab->value_offsets = NULL;
}
