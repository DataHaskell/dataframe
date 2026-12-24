#include "pq_types.h"

int32_t pq_decode_fixed_slice(
    const pq_slice_source_t *src,
    const pq_fixed_dst_t    *dst,
    const pq_validity_dst_t *valid,
    pq_scratch_t            *scratch
) {
    (void)src;
    (void)dst;
    (void)valid;
    (void)scratch;
    return PQ_ERR_UNSUPPORTED;
}
