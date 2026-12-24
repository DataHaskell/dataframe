#include "pq_types.h"

#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

/* Thrift Compact Protocol wire types. */
#define TC_STOP       0
#define TC_BOOL_TRUE  1
#define TC_BOOL_FALSE 2
#define TC_BYTE       3
#define TC_I16        4
#define TC_I32        5
#define TC_I64        6
#define TC_DOUBLE     7
#define TC_BINARY     8
#define TC_LIST       9
#define TC_SET        10
#define TC_MAP        11
#define TC_STRUCT     12
#define TC_UUID       13

#define TC_MAX_SKIP_DEPTH 32

typedef struct {
    const uint8_t *buf;
    size_t         len;
    size_t         pos;
} tc_cursor_t;

static bool read_u8(tc_cursor_t *c, uint8_t *out) {
    if (c->pos >= c->len) {
        return false;
    }
    *out = c->buf[c->pos++];
    return true;
}

static bool read_uvarint64(tc_cursor_t *c, uint64_t *out) {
    uint64_t result = 0;
    unsigned shift = 0;
    while (shift < 64u) {
        uint8_t byte = 0;
        if (!read_u8(c, &byte)) {
            return false;
        }
        if (shift == 63u && byte > 1u) {
            return false;
        }
        result |= (uint64_t)(byte & 0x7Fu) << shift;
        if ((byte & 0x80u) == 0) {
            *out = result;
            return true;
        }
        shift += 7u;
    }
    return false;
}

static bool read_uvarint32(tc_cursor_t *c, uint32_t *out) {
    uint64_t v = 0;
    if (!read_uvarint64(c, &v) || v > UINT32_MAX) {
        return false;
    }
    *out = (uint32_t)v;
    return true;
}

static bool read_zigzag32(tc_cursor_t *c, int32_t *out) {
    uint32_t u = 0;
    if (!read_uvarint32(c, &u)) {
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

static bool skip_bytes(tc_cursor_t *c, size_t n) {
    if (n > c->len - c->pos) {
        return false;
    }
    c->pos += n;
    return true;
}

static bool read_field_header(
    tc_cursor_t *c,
    int16_t     *last_id,
    int16_t     *field_id,
    uint8_t     *field_type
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
    uint8_t ftype = (uint8_t)(b & 0x0Fu);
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
    *field_type = ftype;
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
        return read_uvarint64(c, &tmp);
    }
    case TC_DOUBLE:
        return skip_bytes(c, 8);
    case TC_UUID:
        return skip_bytes(c, 16);
    case TC_BINARY: {
        uint32_t n = 0;
        if (!read_uvarint32(c, &n)) {
            return false;
        }
        return skip_bytes(c, (size_t)n);
    }
    case TC_LIST:
    case TC_SET: {
        uint8_t hdr = 0;
        if (!read_u8(c, &hdr)) {
            return false;
        }
        uint32_t count = (uint32_t)(hdr >> 4);
        uint8_t elem_type = (uint8_t)(hdr & 0x0Fu);
        if (count == 15u && !read_uvarint32(c, &count)) {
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
        if (!read_uvarint32(c, &count)) {
            return false;
        }
        if (count == 0) {
            return true;
        }
        uint8_t kv = 0;
        if (!read_u8(c, &kv)) {
            return false;
        }
        uint8_t ktype = (uint8_t)(kv >> 4);
        uint8_t vtype = (uint8_t)(kv & 0x0Fu);
        for (uint32_t i = 0; i < count; i++) {
            if (!skip_value(c, ktype, true, depth + 1) ||
                !skip_value(c, vtype, true, depth + 1)) {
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
    case 0: /* PLAIN */
        return PQ_ENC_PLAIN;
    case 2: /* PLAIN_DICTIONARY */
    case 8: /* RLE_DICTIONARY */
        return PQ_ENC_DICT;
    case 3: /* RLE */
        return PQ_ENC_RLE;
    default:
        return PQ_ENC_OTHER;
    }
}

static bool parse_data_page_v1(tc_cursor_t *c, pq_page_header_t *out) {
    int16_t last_id = 0;
    bool has_num = false;
    bool has_enc = false;
    out->def_encoding = PQ_ENC_OTHER;
    out->rep_encoding = PQ_ENC_OTHER;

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
            if (!read_zigzag32(c, &out->num_values)) {
                return false;
            }
            has_num = true;
        } else if (fid == 2 && ftype == TC_I32) {
            int32_t enc = 0;
            if (!read_zigzag32(c, &enc)) {
                return false;
            }
            out->encoding = map_encoding(enc);
            has_enc = true;
        } else if (fid == 3 && ftype == TC_I32) {
            int32_t enc = 0;
            if (!read_zigzag32(c, &enc)) {
                return false;
            }
            out->def_encoding = map_encoding(enc);
        } else if (fid == 4 && ftype == TC_I32) {
            int32_t enc = 0;
            if (!read_zigzag32(c, &enc)) {
                return false;
            }
            out->rep_encoding = map_encoding(enc);
        } else if (!skip_value(c, ftype, false, 1)) {
            return false;
        }
    }
    return has_num && has_enc && out->num_values >= 0;
}

static bool parse_dictionary_page(tc_cursor_t *c, pq_page_header_t *out) {
    int16_t last_id = 0;
    bool has_num = false;
    bool has_enc = false;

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
            if (!read_zigzag32(c, &out->num_values)) {
                return false;
            }
            has_num = true;
        } else if (fid == 2 && ftype == TC_I32) {
            int32_t enc = 0;
            if (!read_zigzag32(c, &enc)) {
                return false;
            }
            out->encoding = map_encoding(enc);
            has_enc = true;
        } else if (!skip_value(c, ftype, false, 1)) {
            return false;
        }
    }
    return has_num && has_enc && out->num_values >= 0;
}

static bool parse_data_page_v2(tc_cursor_t *c, pq_page_header_t *out) {
    int16_t last_id = 0;
    bool has_num = false;
    bool has_enc = false;
    bool has_def_len = false;
    bool has_rep_len = false;
    /* Parquet spec: DataPageHeaderV2.is_compressed defaults to true. */
    out->is_compressed = 1;
    out->def_encoding = PQ_ENC_RLE;
    out->rep_encoding = PQ_ENC_RLE;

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
            if (!read_zigzag32(c, &out->num_values)) {
                return false;
            }
            has_num = true;
        } else if (fid == 4 && ftype == TC_I32) {
            int32_t enc = 0;
            if (!read_zigzag32(c, &enc)) {
                return false;
            }
            out->encoding = map_encoding(enc);
            has_enc = true;
        } else if (fid == 5 && ftype == TC_I32) {
            if (!read_zigzag32(c, &out->def_byte_len)) {
                return false;
            }
            has_def_len = true;
        } else if (fid == 6 && ftype == TC_I32) {
            if (!read_zigzag32(c, &out->rep_byte_len)) {
                return false;
            }
            has_rep_len = true;
        } else if (fid == 7 && (ftype == TC_BOOL_TRUE || ftype == TC_BOOL_FALSE)) {
            out->is_compressed = (ftype == TC_BOOL_TRUE) ? 1 : 0;
        } else if (!skip_value(c, ftype, false, 1)) {
            return false;
        }
    }
    return has_num && has_enc && has_def_len && has_rep_len &&
           out->num_values >= 0 && out->def_byte_len >= 0 &&
           out->rep_byte_len >= 0;
}

int32_t pq_parse_page_header(
    const uint8_t    *buf,
    size_t            len,
    pq_page_header_t *out
) {
    if (buf == NULL || out == NULL || len == 0) {
        return PQ_ERR_CORRUPT;
    }
    memset(out, 0, sizeof(*out));
    out->is_compressed = 1;
    out->encoding = PQ_ENC_OTHER;
    out->def_encoding = PQ_ENC_OTHER;
    out->rep_encoding = PQ_ENC_OTHER;

    tc_cursor_t cur = { .buf = buf, .len = len, .pos = 0 };
    int16_t last_id = 0;
    int32_t raw_type = -1;
    bool has_type = false;
    bool has_uncomp = false;
    bool has_comp = false;
    bool has_sub_v1 = false;
    bool has_sub_dict = false;
    bool has_sub_v2 = false;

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
            if (!read_zigzag32(&cur, &raw_type)) {
                return PQ_ERR_CORRUPT;
            }
            has_type = true;
        } else if (fid == 2 && ftype == TC_I32) {
            if (!read_zigzag32(&cur, &out->uncompressed_bytes)) {
                return PQ_ERR_CORRUPT;
            }
            has_uncomp = true;
        } else if (fid == 3 && ftype == TC_I32) {
            if (!read_zigzag32(&cur, &out->compressed_bytes)) {
                return PQ_ERR_CORRUPT;
            }
            has_comp = true;
        } else if (fid == 5 && ftype == TC_STRUCT) {
            if (!parse_data_page_v1(&cur, out)) {
                return PQ_ERR_CORRUPT;
            }
            has_sub_v1 = true;
        } else if (fid == 7 && ftype == TC_STRUCT) {
            if (!parse_dictionary_page(&cur, out)) {
                return PQ_ERR_CORRUPT;
            }
            has_sub_dict = true;
        } else if (fid == 8 && ftype == TC_STRUCT) {
            if (!parse_data_page_v2(&cur, out)) {
                return PQ_ERR_CORRUPT;
            }
            has_sub_v2 = true;
        } else if (!skip_value(&cur, ftype, false, 0)) {
            return PQ_ERR_CORRUPT;
        }
    }

    if (!has_type || !has_uncomp || !has_comp ||
        out->uncompressed_bytes < 0 || out->compressed_bytes < 0 ||
        cur.pos == 0 || cur.pos > (size_t)INT32_MAX) {
        return PQ_ERR_CORRUPT;
    }

    switch (raw_type) {
    case 0: /* DATA_PAGE */
        if (!has_sub_v1) {
            return PQ_ERR_CORRUPT;
        }
        out->page_kind = PQ_PAGE_DATA;
        break;
    case 1: /* INDEX_PAGE */
        out->page_kind = PQ_PAGE_INDEX;
        break;
    case 2: /* DICTIONARY_PAGE */
        if (!has_sub_dict) {
            return PQ_ERR_CORRUPT;
        }
        out->page_kind = PQ_PAGE_DICTIONARY;
        break;
    case 3: /* DATA_PAGE_V2 */
        if (!has_sub_v2) {
            return PQ_ERR_CORRUPT;
        }
        out->page_kind = PQ_PAGE_DATA_V2;
        break;
    default:
        return PQ_ERR_CORRUPT;
    }

    out->payload_offset = 0;
    out->header_bytes = (int32_t)cur.pos;
    return PQ_OK;
}