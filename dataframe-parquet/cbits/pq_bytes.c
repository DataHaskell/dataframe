#include "pq_types.h"

#include <stdlib.h>

struct pq_byte_slab {
    size_t bytes_len;
};

size_t pq_byte_slab_length(const pq_byte_slab_t *slab) {
    return slab != NULL ? slab->bytes_len : 0;
}

void pq_byte_slab_free(pq_byte_slab_t *slab) {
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
    (void)slab;
    (void)byte_base;
    (void)row_base;
    (void)dst_bytes;
    (void)dst_offsets;
    (void)use_offs64;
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
    (void)src;
    (void)phys_type;
    (void)fixed_byte_len;
    (void)expected_rows;
    (void)dst_bytes;
    (void)dst_bytes_cap;
    (void)dst_offs32;
    (void)valid;
    (void)scratch;
    return PQ_ERR_UNSUPPORTED;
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
    (void)src;
    (void)phys_type;
    (void)fixed_byte_len;
    (void)expected_rows;
    (void)valid;
    (void)scratch;
    if (out_slab != NULL) {
        *out_slab = NULL;
    }
    return PQ_ERR_UNSUPPORTED;
}
