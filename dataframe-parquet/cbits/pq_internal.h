#ifndef DATAFRAME_PARQUET_INTERNAL_H
#define DATAFRAME_PARQUET_INTERNAL_H

#include "pq_types.h"

#include <stddef.h>
#include <stdint.h>
#include <string.h>

/* Extra trailing bytes on scratch byte buffers for safe wide loads. */
#define PQ_SCRATCH_PAD 32u

struct pq_scratch {
    pq_ext_decompress_fn ext_decompress;

    /* Reusable page decompression buffer. */
    uint8_t *decomp_buf;
    size_t   decomp_cap;

    /* Active dictionary page for the current slice. */
    uint8_t *dict_raw;
    size_t   dict_raw_cap;
    size_t   dict_raw_len;
    int32_t  dict_num_values;

    /* Pre-converted fixed-width dictionary entries (8B/12B/1B per entry). */
    uint8_t *dict_conv;
    size_t   dict_conv_cap;

    /* Indexed BYTE_ARRAY dictionary view pointing into dict_raw. */
    const uint8_t **dict_str_ptrs;
    uint32_t       *dict_str_lens;
    size_t          dict_str_cap;

    /* Per-page decoded levels and dictionary indices. */
    uint32_t *def_buf;
    size_t    def_cap;
    uint32_t *rep_buf;
    size_t    rep_cap;
    uint32_t *idx_buf;
    size_t    idx_cap;
};

/* Scratchpad buffer growth helpers (implemented in pq_scratch.c). */
void      pq_scratch_reset_dict(pq_scratch_t *s);
uint8_t  *pq_scratch_ensure_decomp(pq_scratch_t *s, size_t need);
uint8_t  *pq_scratch_ensure_dict_raw(pq_scratch_t *s, size_t need);
uint8_t  *pq_scratch_ensure_dict_conv(pq_scratch_t *s, size_t need);
int32_t   pq_scratch_ensure_dict_strs(pq_scratch_t *s, size_t count);
uint32_t *pq_scratch_ensure_u32(uint32_t **buf, size_t *cap, size_t count);

/* Safe unaligned little-endian memory helpers. */
static inline uint16_t pq_load_u16_le(const uint8_t *p) {
    uint16_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline uint32_t pq_load_u32_le(const uint8_t *p) {
    uint32_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline int32_t pq_load_i32_le(const uint8_t *p) {
    int32_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline uint64_t pq_load_u64_le(const uint8_t *p) {
    uint64_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline int64_t pq_load_i64_le(const uint8_t *p) {
    int64_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline void pq_store_i32_le(uint8_t *p, int32_t v) {
    memcpy(p, &v, sizeof(v));
}

static inline void pq_store_i64_le(uint8_t *p, int64_t v) {
    memcpy(p, &v, sizeof(v));
}

static inline void pq_store_f64_le(uint8_t *p, double v) {
    memcpy(p, &v, sizeof(v));
}

/* Minimum bit width required to represent integers in [0 .. max_val]. */
static inline int32_t pq_bit_width(int32_t max_val) {
    if (max_val <= 0) {
        return 0;
    }
    return 32 - __builtin_clz((uint32_t)max_val);
}

#endif /* DATAFRAME_PARQUET_INTERNAL_H */
