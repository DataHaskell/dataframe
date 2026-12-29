#include "pq_internal.h"

#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

/* Thrift Compact Protocol wire types. */
enum {
    TC_STOP = 0, TC_BOOL_TRUE = 1, TC_BOOL_FALSE = 2, TC_BYTE = 3,
    TC_I16 = 4, TC_I32 = 5, TC_I64 = 6, TC_DOUBLE = 7, TC_BINARY = 8,
    TC_LIST = 9, TC_SET = 10, TC_MAP = 11, TC_STRUCT = 12, TC_UUID = 13
};

#define TC_MAX_SKIP_DEPTH 32

typedef struct {
    const uint8_t *buf;
    size_t         len;
    size_t         pos;
} tc_cursor_t;

static inline bool read_u8(tc_cursor_t *c, uint8_t *out) {
    if (c->pos >= c->len) {
        return false;
    }
    *out = c->buf[c->pos++];
    return true;
}

static inline bool skip_bytes(tc_cursor_t *c, size_t n) {
    if (n > c->len - c->pos) {
        return false;
    }
    c->pos += n;
    return true;
}

static bool read_zigzag32(tc_cursor_t *c, int32_t *out) {
    uint32_t u = 0;
    if (!pq_read_uvarint32(c->buf, c->len, &c->pos, &u)) {
        return false;
    }
    *out = (int32_t)((u >> 1) ^ (0u - (u & 1u)));
    return true;
}

static bool read_zigzag16(tc_cursor_t *c, int16_t *out) {
    int32_t v = 0;
    if (!read_zigzag32(c, &v) || v < INT16_MIN || v > INT16_MAX) {
        return false;
    }
    *out = (int16_t)v;
    return true;
}

static bool read_field_header(
    tc_cursor_t *c, int16_t *last_id, int16_t *field_id, uint8_t *field_type
) {
    uint8_t b = 0;
    if (!read_u8(c, &b)) {
        return false;
    }
    if (b == TC_STOP) {
        *field_type = TC_STOP;
        *field_id = 0;
        return true;
    }
    uint8_t delta = (uint8_t)(b >> 4);
    int16_t fid = 0;
    if (delta != 0) {
        int32_t next_id = (int32_t)(*last_id) + (int32_t)delta;
        if (next_id > INT16_MAX) {
            return false;
        }
        fid = (int16_t)next_id;
    } else if (!read_zigzag16(c, &fid)) {
        return false;
    }
    *last_id = fid;
    *field_id = fid;
    *field_type = (uint8_t)(b & 0x0Fu);
    return true;
}

static bool skip_value(tc_cursor_t *c, uint8_t wire_type, bool in_container, int depth);

static bool skip_struct(tc_cursor_t *c, int depth) {
    if (depth >= TC_MAX_SKIP_DEPTH) {
        return false;
    }
    int16_t last_id = 0;
    for (;;) {
        int16_t fid = 0;
        uint8_t ftype = 0;
        if (!read_field_header(c, &last_id, &fid, &ftype)) {
            return false;
        }
        if (ftype == TC_STOP) {
            return true;
        }
        if (!skip_value(c, ftype, false, depth + 1)) {
            return false;
        }
    }
}

static bool skip_value(tc_cursor_t *c, uint8_t wire_type, bool in_container, int depth) {
    if (depth >= TC_MAX_SKIP_DEPTH) {
        return false;
    }
    switch (wire_type) {
    case TC_BOOL_TRUE:
    case TC_BOOL_FALSE:
        return in_container ? skip_bytes(c, 1) : true;
    case TC_BYTE:
        return skip_bytes(c, 1);
    case TC_I16: {
        int16_t tmp = 0;
        return read_zigzag16(c, &tmp);
    }
    case TC_I32: {
        int32_t tmp = 0;
        return read_zigzag32(c, &tmp);
    }
    case TC_I64: {
        uint64_t tmp = 0;
        return pq_read_uvarint64(c->buf, c->len, &c->pos, &tmp);
    }
    case TC_DOUBLE:
        return skip_bytes(c, 8);
    case TC_UUID:
        return skip_bytes(c, 16);
    case TC_BINARY: {
        uint32_t n = 0;
        return pq_read_uvarint32(c->buf, c->len, &c->pos, &n) && skip_bytes(c, (size_t)n);
    }
    case TC_LIST:
    case TC_SET: {
        uint8_t hdr = 0;
        if (!read_u8(c, &hdr)) {
            return false;
        }
        uint32_t count = (uint32_t)(hdr >> 4);
        uint8_t elem_type = (uint8_t)(hdr & 0x0Fu);
        if (count == 15u && !pq_read_uvarint32(c->buf, c->len, &c->pos, &count)) {
            return false;
        }
        for (uint32_t i = 0; i < count; i++) {
            if (!skip_value(c, elem_type, true, depth + 1)) {
                return false;
            }
        }
        return true;
    }
    case TC_MAP: {
        uint32_t count = 0;
        if (!pq_read_uvarint32(c->buf, c->len, &c->pos, &count)) {
            return false;
        }
        if (count == 0) {
            return true;
        }
        uint8_t kv = 0;
        if (!read_u8(c, &kv)) {
            return false;
        }
        for (uint32_t i = 0; i < count; i++) {
            if (!skip_value(c, (uint8_t)(kv >> 4), true, depth + 1) ||
                !skip_value(c, (uint8_t)(kv & 0x0Fu), true, depth + 1)) {
                return false;
            }
        }
        return true;
    }
    case TC_STRUCT:
        return skip_struct(c, depth + 1);
    default:
        return false;
    }
}

static int32_t map_encoding(int32_t thrift_enc) {
    switch (thrift_enc) {
    case 0: return PQ_ENC_PLAIN;
    case 2: /* PLAIN_DICTIONARY */
    case 8: return PQ_ENC_DICT;
    case 3: return PQ_ENC_RLE;
    default: return PQ_ENC_OTHER;
    }
}

static bool read_enc_field(tc_cursor_t *c, int32_t *out) {
    int32_t raw = 0;
    if (!read_zigzag32(c, &raw)) {
        return false;
    }
    *out = map_encoding(raw);
    return true;
}

/* Table-driven struct reader: every target is an int32_t in parsed_hdr_t, so
 * DataPageHeader / DictionaryPageHeader / DataPageHeaderV2 parse in place. */
enum { K_I32, K_ENC, K_BOOL, K_SUB };

/* Required-field bits, tracked separately per struct level. */
enum {
    SEEN_NUM_VALUES = 1, SEEN_ENCODING = 2, SEEN_DEF_LEN = 4, SEEN_REP_LEN = 8,
    SEEN_NUM_NULLS = 16, SEEN_NUM_ROWS = 32,                                   /* sub-header */
    SEEN_TYPE = 1, SEEN_UNCOMP = 2, SEEN_COMP = 4,                             /* page header */
    SEEN_V1 = 8, SEEN_DICT = 16, SEEN_V2 = 32
};

typedef struct {
    pq_page_header_t h;
    int32_t          num_nulls;
    int32_t          num_rows;
} parsed_hdr_t;

typedef struct struct_spec struct_spec_t;
typedef struct {
    int16_t              id;
    uint8_t              kind;
    uint16_t             off;
    unsigned             seen;
    const struct_spec_t *sub;
} field_spec_t;

struct struct_spec {
    const field_spec_t *fields;
    size_t              n;
    unsigned            required;
    int32_t             level_enc; /* default def/rep level encoding */
};

#define FIELD(ID, KIND, MEMBER, SEEN) { ID, KIND, offsetof(parsed_hdr_t, MEMBER), SEEN, NULL }
#define SUBSTRUCT(ID, SEEN, SPEC)     { ID, K_SUB, 0, SEEN, &(SPEC) }
#define SPEC_OF(FIELDS, REQ, ENC)     { FIELDS, sizeof(FIELDS) / sizeof((FIELDS)[0]), REQ, ENC }

/* DataPageHeader and DictionaryPageHeader share ids 1..2 (dict field 3 is a bool, skipped). */
static const field_spec_t V1_FIELDS[] = {
    FIELD(1, K_I32, h.num_values, SEEN_NUM_VALUES),
    FIELD(2, K_ENC, h.encoding, SEEN_ENCODING),
    FIELD(3, K_ENC, h.def_encoding, 0),
    FIELD(4, K_ENC, h.rep_encoding, 0),
};
static const struct_spec_t V1_SPEC =
    SPEC_OF(V1_FIELDS, SEEN_NUM_VALUES | SEEN_ENCODING, PQ_ENC_OTHER);

static const field_spec_t V2_FIELDS[] = {
    FIELD(1, K_I32, h.num_values, SEEN_NUM_VALUES),
    FIELD(2, K_I32, num_nulls, SEEN_NUM_NULLS),
    FIELD(3, K_I32, num_rows, SEEN_NUM_ROWS),
    FIELD(4, K_ENC, h.encoding, SEEN_ENCODING),
    FIELD(5, K_I32, h.def_byte_len, SEEN_DEF_LEN),
    FIELD(6, K_I32, h.rep_byte_len, SEEN_REP_LEN),
    FIELD(7, K_BOOL, h.is_compressed, 0),
};
static const struct_spec_t V2_SPEC = SPEC_OF(
    V2_FIELDS,
    SEEN_NUM_VALUES | SEEN_NUM_NULLS | SEEN_NUM_ROWS | SEEN_ENCODING | SEEN_DEF_LEN | SEEN_REP_LEN,
    PQ_ENC_RLE
);

/* page_kind temporarily holds the raw Thrift PageType until pq_parse_page_header maps it. */
static const field_spec_t PAGE_FIELDS[] = {
    FIELD(1, K_I32, h.page_kind, SEEN_TYPE),
    FIELD(2, K_I32, h.uncompressed_bytes, SEEN_UNCOMP),
    FIELD(3, K_I32, h.compressed_bytes, SEEN_COMP),
    SUBSTRUCT(5, SEEN_V1, V1_SPEC),
    SUBSTRUCT(7, SEEN_DICT, V1_SPEC),
    SUBSTRUCT(8, SEEN_V2, V2_SPEC),
};
static const struct_spec_t PAGE_SPEC =
    SPEC_OF(PAGE_FIELDS, SEEN_TYPE | SEEN_UNCOMP | SEEN_COMP, PQ_ENC_OTHER);

static bool wire_matches(uint8_t kind, uint8_t wire_type) {
    switch (kind) {
    case K_BOOL: return wire_type == TC_BOOL_TRUE || wire_type == TC_BOOL_FALSE;
    case K_SUB:  return wire_type == TC_STRUCT;
    default:     return wire_type == TC_I32;
    }
}

static bool parse_struct(
    tc_cursor_t *c, const struct_spec_t *sp, parsed_hdr_t *out, unsigned *out_seen
) {
    out->h.def_encoding = out->h.rep_encoding = sp->level_enc;
    int16_t last_id = 0;
    unsigned seen = 0;

    for (;;) {
        int16_t fid = 0;
        uint8_t ftype = 0;
        if (!read_field_header(c, &last_id, &fid, &ftype)) return false;
        if (ftype == TC_STOP) break;
        const field_spec_t *f = NULL;
        for (size_t k = 0; k < sp->n && f == NULL; k++) {
            if (sp->fields[k].id == fid && wire_matches(sp->fields[k].kind, ftype)) {
                f = &sp->fields[k];
            }
        }
        if (f == NULL) {
            if (!skip_value(c, ftype, false, 1)) return false;
            continue;
        }
        int32_t *dst = (int32_t *)((uint8_t *)out + f->off);
        bool ok = true;
        unsigned sub_seen = 0;
        if (f->kind == K_SUB && (seen & f->seen)) return false; /* duplicate sub-header */
        switch (f->kind) {
        case K_I32:  ok = read_zigzag32(c, dst); break;
        case K_ENC:  ok = read_enc_field(c, dst); break;
        case K_BOOL: *dst = (ftype == TC_BOOL_TRUE); break;
        default:     ok = parse_struct(c, f->sub, out, &sub_seen); break;
        }
        if (!ok) return false;
        seen |= f->seen;
    }
    *out_seen = seen;
    return (seen & sp->required) == sp->required;
}

int32_t pq_parse_page_header(
    const uint8_t *buf, size_t len, pq_page_header_t *out
) {
    if (buf == NULL || out == NULL || len == 0) return PQ_ERR_CORRUPT;
    parsed_hdr_t p;
    memset(&p, 0, sizeof(p));
    p.h.is_compressed = 1; /* Parquet spec: DataPageHeaderV2.is_compressed defaults to true */
    p.h.encoding = PQ_ENC_OTHER;

    tc_cursor_t cur = { .buf = buf, .len = len, .pos = 0 };
    unsigned seen = 0;
    if (!parse_struct(&cur, &PAGE_SPEC, &p, &seen) ||
        p.h.uncompressed_bytes < 0 || p.h.compressed_bytes < 0 || p.h.num_values < 0 ||
        p.num_nulls < 0 || p.num_rows < 0 || p.num_nulls > p.h.num_values ||
        (p.h.num_values == 0 && p.num_rows > 0) ||
        p.h.def_byte_len < 0 || p.h.rep_byte_len < 0 || cur.pos > (size_t)INT32_MAX) {
        return PQ_ERR_CORRUPT;
    }

    unsigned want = 0; /* exactly one sub-header must accompany a data/dictionary page */
    switch (p.h.page_kind) {
    case 0: p.h.page_kind = PQ_PAGE_DATA; want = SEEN_V1; break;
    case 1: p.h.page_kind = PQ_PAGE_INDEX; break;
    case 2: p.h.page_kind = PQ_PAGE_DICTIONARY; want = SEEN_DICT; break;
    case 3: p.h.page_kind = PQ_PAGE_DATA_V2; want = SEEN_V2; break;
    default:
        /* Parquet spec: skip unknown future page types rather than failing. */
        if (p.h.page_kind < 0) return PQ_ERR_CORRUPT;
        p.h.page_kind = PQ_PAGE_SKIP;
        break;
    }
    if (want != 0 && (seen & (SEEN_V1 | SEEN_DICT | SEEN_V2)) != want) return PQ_ERR_CORRUPT;

    p.h.header_bytes = (int32_t)cur.pos;
    *out = p.h;
    return PQ_OK;
}