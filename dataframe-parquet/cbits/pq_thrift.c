#include "pq_types.h"

int32_t pq_parse_page_header(
    const uint8_t    *buf,
    size_t            len,
    pq_page_header_t *out
) {
    (void)buf;
    (void)len;
    (void)out;
    return PQ_ERR_UNSUPPORTED;
}
