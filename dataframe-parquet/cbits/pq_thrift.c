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

typedef struct {
    int32_t num_values;
    int32_t encoding;
    int32_t def_encoding;
    int32_t rep_encoding;
    int32_t def_byte_len;
    int32_t rep_byte_len;
    int32_t is_compressed;
} sub_header_t;

/* Parses both DataPageHeader (fields 1..4) and DictionaryPageHeader (fields 1..2;
 * field 3 is a bool and naturally skipped by the TC_I32 check). */
static bool parse_v1_or_dict(tc_cursor_t *c, sub_header_t *sub) {
    memset(sub, 0, sizeof(*sub));
    sub->encoding = sub->def_encoding = sub->rep_encoding = PQ_ENC_OTHER;
    sub->is_compressed = 1;
    int16_t last_id = 0;
    unsigned seen = 0;

    for (;;) {
        int16_t fid = 0;
        uint8_t ftype = 0;
        if (!read_field_header(c, &last_id, &fid, &ftype)) {
            return false;
        }
        if (ftype == TC_STOP) {
            break;
        }
        if (fid == 1 && ftype == TC_I32) {
            if (!read_zigzag32(c, &sub->num_values)) return false;
            seen |= 1u;
        } else if (fid == 2 && ftype == TC_I32) {
            if (!read_enc_field(c, &sub->encoding)) return false;
            seen |= 2u;
        } else if (fid == 3 && ftype == TC_I32) {
            if (!read_enc_field(c, &sub->def_encoding)) return false;
        } else if (fid == 4 && ftype == TC_I32) {
            if (!read_enc_field(c, &sub->rep_encoding)) return false;
        } else if (!skip_value(c, ftype, false, 1)) {
            return false;
        }
    }
    return (seen == 3u) && sub->num_values >= 0;
}

static bool parse_data_page_v2(tc_cursor_t *c, sub_header_t *sub) {
    memset(sub, 0, sizeof(*sub));
    /* Parquet spec: DataPageHeaderV2.is_compressed defaults to true. */
    sub->is_compressed = 1;
    sub->encoding = PQ_ENC_OTHER;
    sub->def_encoding = sub->rep_encoding = PQ_ENC_RLE;
    int16_t last_id = 0;
    unsigned seen = 0;

    for (;;) {
        int16_t fid = 0;
        uint8_t ftype = 0;
        if (!read_field_header(c, &last_id, &fid, &ftype)) {
            return false;
        }
        if (ftype == TC_STOP) {
            break;
        }
        if (fid == 1 && ftype == TC_I32) {
            if (!read_zigzag32(c, &sub->num_values)) return false;
            seen |= 1u;
        } else if (fid == 4 && ftype == TC_I32) {
            if (!read_enc_field(c, &sub->encoding)) return false;
            seen |= 2u;
        } else if (fid == 5 && ftype == TC_I32) {
            if (!read_zigzag32(c, &sub->def_byte_len)) return false;
            seen |= 4u;
        } else if (fid == 6 && ftype == TC_I32) {
            if (!read_zigzag32(c, &sub->rep_byte_len)) return false;
            seen |= 8u;
        } else if (fid == 7 && (ftype == TC_BOOL_TRUE || ftype == TC_BOOL_FALSE)) {
            sub->is_compressed = (ftype == TC_BOOL_TRUE) ? 1 : 0;
        } else if (!skip_value(c, ftype, false, 1)) {
            return false;
        }
    }
    return (seen == 15u) && sub->num_values >= 0 &&
           sub->def_byte_len >= 0 && sub->rep_byte_len >= 0;
}

static void apply_sub_header(pq_page_header_t *out, const sub_header_t *sub) {
    out->num_values = sub->num_values;
    out->encoding = sub->encoding;
    out->def_encoding = sub->def_encoding;
    out->rep_encoding = sub->rep_encoding;
    out->def_byte_len = sub->def_byte_len;
    out->rep_byte_len = sub->rep_byte_len;
    out->is_compressed = sub->is_compressed;
}

int32_t pq_parse_page_header(
    const uint8_t *buf, size_t len, pq_page_header_t *out
) {
    if (buf == NULL || out == NULL || len == 0) {
        return PQ_ERR_CORRUPT;
    }
    memset(out, 0, sizeof(*out));
    out->is_compressed = 1;
    out->encoding = out->def_encoding = out->rep_encoding = PQ_ENC_OTHER;

    tc_cursor_t cur = { .buf = buf, .len = len, .pos = 0 };
    int16_t last_id = 0;
    int32_t raw_type = -1;
    unsigned seen = 0;
    sub_header_t sub_v1, sub_dict, sub_v2;

    for (;;) {
        int16_t fid = 0;
        uint8_t ftype = 0;
        if (!read_field_header(&cur, &last_id, &fid, &ftype)) {
            return PQ_ERR_CORRUPT;
        }
        if (ftype == TC_STOP) {
            break;
        }
        if (fid == 1 && ftype == TC_I32) {
            if (!read_zigzag32(&cur, &raw_type)) return PQ_ERR_CORRUPT;
            seen |= 1u;
        } else if (fid == 2 && ftype == TC_I32) {
            if (!read_zigzag32(&cur, &out->uncompressed_bytes)) return PQ_ERR_CORRUPT;
            seen |= 2u;
        } else if (fid == 3 && ftype == TC_I32) {
            if (!read_zigzag32(&cur, &out->compressed_bytes)) return PQ_ERR_CORRUPT;
            seen |= 4u;
        } else if (fid == 5 && ftype == TC_STRUCT) {
            if (!parse_v1_or_dict(&cur, &sub_v1)) return PQ_ERR_CORRUPT;
            seen |= 8u;
        } else if (fid == 7 && ftype == TC_STRUCT) {
            if (!parse_v1_or_dict(&cur, &sub_dict)) return PQ_ERR_CORRUPT;
            seen |= 16u;
        } else if (fid == 8 && ftype == TC_STRUCT) {
            if (!parse_data_page_v2(&cur, &sub_v2)) return PQ_ERR_CORRUPT;
            seen |= 32u;
        } else if (!skip_value(&cur, ftype, false, 0)) {
            return PQ_ERR_CORRUPT;
        }
    }

    if ((seen & 7u) != 7u || out->uncompressed_bytes < 0 ||
        out->compressed_bytes < 0 || cur.pos > (size_t)INT32_MAX) {
        return PQ_ERR_CORRUPT;
    }

    switch (raw_type) {
    case 0:
        if ((seen & 8u) == 0u) return PQ_ERR_CORRUPT;
        out->page_kind = PQ_PAGE_DATA;
        apply_sub_header(out, &sub_v1);
        break;
    case 1:
        out->page_kind = PQ_PAGE_INDEX;
        break;
    case 2:
        if ((seen & 16u) == 0u) return PQ_ERR_CORRUPT;
        out->page_kind = PQ_PAGE_DICTIONARY;
        apply_sub_header(out, &sub_dict);
        break;
    case 3:
        if ((seen & 32u) == 0u) return PQ_ERR_CORRUPT;
        out->page_kind = PQ_PAGE_DATA_V2;
        apply_sub_header(out, &sub_v2);
        break;
    default:
        /* Parquet spec: skip unknown future page types rather than failing. */
        if (raw_type < 0) return PQ_ERR_CORRUPT;
        out->page_kind = PQ_PAGE_INDEX;
        break;
    }

    out->header_bytes = (int32_t)cur.pos;
    return PQ_OK;
}