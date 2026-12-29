#ifndef DATAFRAME_PARQUET_TYPES_H
#define DATAFRAME_PARQUET_TYPES_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Status codes returned by C Parquet decoders. */
#define PQ_OK               0
#define PQ_ERR_OVERFLOW    -5
#define PQ_ERR_CORRUPT     -1
#define PQ_ERR_UNSUPPORTED -2
#define PQ_ERR_OOM         -3
#define PQ_ERR_DECOMPRESS  -4

/* Compression codecs (matches Parquet Thrift CompressionCodec). */
#define PQ_CODEC_UNCOMPRESSED 0
#define PQ_CODEC_SNAPPY       1
#define PQ_CODEC_GZIP         2
#define PQ_CODEC_ZSTD         6

/* Parquet physical types (matches Parquet Thrift Type). */
#define PQ_TYPE_BOOLEAN              0
#define PQ_TYPE_INT32                1
#define PQ_TYPE_INT64                2
#define PQ_TYPE_INT96                3
#define PQ_TYPE_FLOAT                4
#define PQ_TYPE_DOUBLE               5
#define PQ_TYPE_BYTE_ARRAY           6
#define PQ_TYPE_FIXED_LEN_BYTE_ARRAY 7

/* Output representation kinds for fixed-width columns. */
#define PQ_OUT_RAW32         0
#define PQ_OUT_RAW64         1
#define PQ_OUT_RAW96         2
#define PQ_OUT_WIDEN_I32_I64 3
#define PQ_OUT_BOOL_U8       4
#define PQ_OUT_DEC32_F64     5
#define PQ_OUT_DEC64_F64     6
#define PQ_OUT_COUNT         7

/* Parquet page types matching Reader.Types.PageKind. */
#define PQ_PAGE_DATA       0
#define PQ_PAGE_DATA_V2    1
#define PQ_PAGE_DICTIONARY 2
#define PQ_PAGE_INDEX      3
#define PQ_PAGE_SKIP       4 /* unknown future page type; iterators skip it */

/* Parquet encodings relevant to page slicing and decoding. */
#define PQ_ENC_PLAIN 0
#define PQ_ENC_DICT  1
#define PQ_ENC_RLE   2
#define PQ_ENC_OTHER 3

/* Callback used by C to delegate compressed codecs (SNAPPY/GZIP/ZSTD) to Haskell.
 * Returns the decompressed byte length (>= 0) on success, or < 0 on error. */
typedef int64_t (*pq_ext_decompress_fn)(
    int32_t        codec,
    const uint8_t *src,
    size_t         src_len,
    uint8_t       *dst,
    size_t         dst_cap
);

/* Opaque per-worker reusable decompression and dictionary scratchpad. */
typedef struct pq_scratch pq_scratch_t;

pq_scratch_t *pq_scratch_new(pq_ext_decompress_fn ext_decompress);
void          pq_scratch_free(pq_scratch_t *scratch);

/* Pre-parsed Parquet page header matching Reader.Types.ParsedPageHeader. */
typedef struct pq_page_header {
    int64_t payload_offset;
    int32_t page_kind;
    int32_t header_bytes;
    int32_t compressed_bytes;
    int32_t uncompressed_bytes;
    int32_t num_values;
    int32_t encoding;
    int32_t def_encoding;
    int32_t rep_encoding;
    int32_t def_byte_len;
    int32_t rep_byte_len;
    int32_t is_compressed;
} pq_page_header_t;

int32_t pq_parse_page_header(
    const uint8_t    *buf,
    size_t            len,
    pq_page_header_t *out
);

/* Unified slice input source supporting both RawSlice and ParsedSlice. */
typedef struct pq_slice_source {
    const uint8_t          *file_bytes;
    size_t                  file_len;
    int32_t                 codec;
    int32_t                 is_parsed;
    int32_t                 phys_type;
    int64_t                 raw_dict_offset;
    int64_t                 raw_dict_len;
    int64_t                 raw_data_offset;
    int64_t                 raw_data_len;
    const pq_page_header_t *parsed_dict;
    const pq_page_header_t *parsed_pages;
    size_t                  num_parsed_pages;
} pq_slice_source_t;

typedef enum { PQ_SCAN_SPLITTABLE, PQ_SCAN_UNSPLITTABLE, PQ_SCAN_INVALID } pq_scan_result_t;

/* dict has page_kind == PQ_PAGE_SKIP when absent; outputs are valid only on success. */
int32_t pq_scan_raw_chunk(const pq_slice_source_t *src, int32_t max_def, int64_t expected_rows,
                          pq_page_header_t *dict, pq_page_header_t *pages, size_t cap,
                          size_t *out_count);

/* Per-slice validity bitmap target (always byte-aligned, race-free).
 * Decoders only ever CLEAR bits (nulls), so the caller MUST pre-fill `bitmap`
 * with 0xFF (all-valid) before decoding. */
typedef struct pq_validity_dst {
    uint8_t *bitmap;
    int64_t  row_offset;
    uint8_t *out_has_null;
    int32_t  max_def;
} pq_validity_dst_t;

/* Destination descriptor for fixed-width column slices. */
typedef struct pq_fixed_dst {
    int32_t  phys_type;
    int32_t  out_kind;
    double   decimal_divisor;
    int64_t  expected_rows;
    int64_t  dst_row_offset;
    uint8_t *values;
} pq_fixed_dst_t;

int32_t pq_decode_fixed_slice(
    const pq_slice_source_t *src,
    const pq_fixed_dst_t    *dst,
    const pq_validity_dst_t *valid,
    pq_scratch_t            *scratch
);

/* Opaque C slab holding decoded UTF-8 bytes and row offsets for one slice. */
typedef struct pq_byte_slab pq_byte_slab_t;

size_t pq_byte_slab_length(const pq_byte_slab_t *slab);
void   pq_byte_slab_free(pq_byte_slab_t *slab);

/* Offset element width for pq_byte_slab_splice. */
#define PQ_OFFS_32 0
#define PQ_OFFS_64 1

/* Splices one byte slab into dst_bytes (capacity dst_bytes_cap) and dst_offsets
 * (dst_offsets_rows + 1 entries of the given width). Validates byte/row ranges and
 * INT32_MAX representability for PQ_OFFS_32 before writing; returns PQ_OK,
 * PQ_ERR_CORRUPT or PQ_ERR_OVERFLOW. */
int32_t pq_byte_slab_splice(
    const pq_byte_slab_t *slab,
    size_t                byte_base,
    int64_t               row_base,
    uint8_t              *dst_bytes,
    size_t                dst_bytes_cap,
    void                 *dst_offsets,
    int64_t               dst_offsets_rows,
    int32_t               offs_width
);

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
);

int32_t pq_decode_bytes_slab(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    int64_t                  expected_rows,
    const pq_validity_dst_t *valid,
    pq_byte_slab_t         **out_slab,
    pq_scratch_t            *scratch
);

/* Flat decoded levels and present values for one repeated column chunk. */
typedef struct pq_repeated_slab {
    int32_t *rep_levels;
    int32_t *def_levels;
    size_t   n_levels;
    size_t   n_values;
    uint8_t *values;
    int64_t *value_offsets;
} pq_repeated_slab_t;

int32_t pq_decode_repeated_slice(
    const pq_slice_source_t *src,
    int32_t                  phys_type,
    int32_t                  fixed_byte_len,
    int32_t                  max_rep,
    int32_t                  max_def,
    pq_repeated_slab_t      *out_slab,
    pq_scratch_t            *scratch
);

void pq_repeated_slab_free(pq_repeated_slab_t *slab);

#ifdef __cplusplus
}
#endif

#endif /* DATAFRAME_PARQUET_TYPES_H */
