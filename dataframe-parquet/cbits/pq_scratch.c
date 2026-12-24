#include "pq_types.h"

#include <stdlib.h>

struct pq_scratch {
    pq_ext_decompress_fn ext_decompress;
};

pq_scratch_t *pq_scratch_new(pq_ext_decompress_fn ext_decompress) {
    pq_scratch_t *scratch = (pq_scratch_t *)calloc(1, sizeof(*scratch));
    if (scratch != NULL) {
        scratch->ext_decompress = ext_decompress;
    }
    return scratch;
}

void pq_scratch_free(pq_scratch_t *scratch) {
    free(scratch);
}
