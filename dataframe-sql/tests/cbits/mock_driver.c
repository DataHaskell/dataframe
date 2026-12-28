/*
 * Self-contained mock ADBC 1.1.0 & 1.0.0 driver used by adbc-hs tests.
 *
 * Exports:
 *   - AdbcDriverMockDriverInit (ADBC 1.1.0 full mock; filename-derived lookup)
 *   - AdbcDriverInit           (alias to AdbcDriverMockDriverInit)
 *   - AdbcDriverV100Init       (ADBC 1.0.0-only mock for ABI compat tests)
 *   - AdbcDriverV110NoNumInit  (ADBC 1.1.0 without numeric setters)
 *   - AdbcDriverFailInit       (returns ADBC_STATUS_INTERNAL with custom message)
 */

#include "arrow-adbc/adbc.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* --- Error helpers with ADBC 1.1.0 ErrorDetail support --- */

typedef struct {
  char* key;
  uint8_t* value;
  size_t length;
} mock_err_detail_t;

typedef struct {
  mock_err_detail_t details[2];
  int count;
} mock_err_private_t;

static void release_err(struct AdbcError* err) {
  if (!err) return;
  if (err->message) {
    free(err->message);
    err->message = NULL;
  }
  if (err->vendor_code == ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA && err->private_data) {
    mock_err_private_t* priv = (mock_err_private_t*)err->private_data;
    for (int i = 0; i < priv->count; ++i) {
      free(priv->details[i].key);
      free(priv->details[i].value);
    }
    free(priv);
    err->private_data = NULL;
  }
  err->release = NULL;
}

static void set_err(struct AdbcError* err, const char* msg, const char* sqlstate,
                    int32_t vendor) {
  if (!err) return;
  if (err->release) err->release(err);
  memset(err, 0, sizeof(*err));
  if (msg) {
    size_t n = strlen(msg);
    err->message = (char*)malloc(n + 1);
    if (err->message) {
      memcpy(err->message, msg, n + 1);
      err->release = release_err;
    }
  }
  if (sqlstate) {
    memcpy(err->sqlstate, sqlstate, 5);
  }
  err->vendor_code = vendor;
}

static void set_err_with_details(struct AdbcError* err, const char* msg,
                                 const char* sqlstate, const char* k0, const char* v0,
                                 const char* k1, const uint8_t* v1, size_t v1_len) {
  if (!err) return;
  int supports_v11 = (err->vendor_code == ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA);
  if (err->release) err->release(err);
  memset(err, 0, sizeof(*err));
  if (msg) {
    size_t n = strlen(msg);
    err->message = (char*)malloc(n + 1);
    if (err->message) {
      memcpy(err->message, msg, n + 1);
    }
  }
  if (sqlstate) {
    memcpy(err->sqlstate, sqlstate, 5);
  }
  err->release = release_err;
  if (supports_v11) {
    mock_err_private_t* priv = (mock_err_private_t*)calloc(1, sizeof(mock_err_private_t));
    if (priv) {
      size_t k0_len = strlen(k0);
      size_t v0_len = strlen(v0);
      priv->details[0].key = (char*)malloc(k0_len + 1);
      memcpy(priv->details[0].key, k0, k0_len + 1);
      priv->details[0].value = (uint8_t*)malloc(v0_len);
      memcpy(priv->details[0].value, v0, v0_len);
      priv->details[0].length = v0_len;

      size_t k1_len = strlen(k1);
      priv->details[1].key = (char*)malloc(k1_len + 1);
      memcpy(priv->details[1].key, k1, k1_len + 1);
      priv->details[1].value = (uint8_t*)malloc(v1_len);
      memcpy(priv->details[1].value, v1, v1_len);
      priv->details[1].length = v1_len;
      priv->count = 2;

      err->vendor_code = ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA;
      err->private_data = priv;
    }
  }
}

static int mock_error_detail_count(const struct AdbcError* err) {
  if (!err || err->vendor_code != ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA ||
      !err->private_data) {
    return 0;
  }
  const mock_err_private_t* priv = (const mock_err_private_t*)err->private_data;
  return priv->count;
}

static struct AdbcErrorDetail mock_error_detail(const struct AdbcError* err, int index) {
  struct AdbcErrorDetail empty = {NULL, NULL, 0};
  if (!err || err->vendor_code != ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA ||
      !err->private_data) {
    return empty;
  }
  const mock_err_private_t* priv = (const mock_err_private_t*)err->private_data;
  if (index < 0 || index >= priv->count) return empty;
  struct AdbcErrorDetail d;
  d.key = priv->details[index].key;
  d.value = priv->details[index].value;
  d.value_length = priv->details[index].length;
  return d;
}

/* --- Typed in-memory option bag (shared by Database, Connection, Statement) --- */

#define MAX_OPT_ENTRIES 32

typedef enum {
  OPT_STR = 1,
  OPT_BYTES = 2,
  OPT_INT = 3,
  OPT_DOUBLE = 4
} opt_kind_t;

typedef struct {
  char* key;
  opt_kind_t kind;
  char* str_val;
  uint8_t* bytes_val;
  size_t bytes_len;
  int64_t int_val;
  double double_val;
} opt_entry_t;

typedef struct {
  opt_entry_t entries[MAX_OPT_ENTRIES];
  int count;
} opt_store_t;

static void opt_entry_clear(opt_entry_t* e) {
  free(e->str_val);
  e->str_val = NULL;
  free(e->bytes_val);
  e->bytes_val = NULL;
  e->bytes_len = 0;
  e->int_val = 0;
  e->double_val = 0.0;
}

static void opt_store_free(opt_store_t* s) {
  for (int i = 0; i < s->count; ++i) {
    free(s->entries[i].key);
    opt_entry_clear(&s->entries[i]);
  }
  s->count = 0;
}

static opt_entry_t* opt_find(opt_store_t* s, const char* key) {
  for (int i = 0; i < s->count; ++i) {
    if (strcmp(s->entries[i].key, key) == 0) {
      return &s->entries[i];
    }
  }
  return NULL;
}

static opt_entry_t* opt_upsert(opt_store_t* s, const char* key) {
  opt_entry_t* e = opt_find(s, key);
  if (e) {
    opt_entry_clear(e);
    return e;
  }
  if (s->count >= MAX_OPT_ENTRIES) return NULL;
  e = &s->entries[s->count++];
  memset(e, 0, sizeof(*e));
  size_t n = strlen(key);
  e->key = (char*)malloc(n + 1);
  memcpy(e->key, key, n + 1);
  return e;
}

static AdbcStatusCode opt_set_str(opt_store_t* s, const char* k, const char* v,
                                  struct AdbcError* err) {
  opt_entry_t* e = opt_upsert(s, k);
  if (!e) {
    set_err(err, "option store full", "HY000", 0);
    return ADBC_STATUS_INTERNAL;
  }
  e->kind = OPT_STR;
  size_t n = strlen(v);
  e->str_val = (char*)malloc(n + 1);
  memcpy(e->str_val, v, n + 1);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_set_bytes(opt_store_t* s, const char* k, const uint8_t* v,
                                    size_t len, struct AdbcError* err) {
  opt_entry_t* e = opt_upsert(s, k);
  if (!e) {
    set_err(err, "option store full", "HY000", 0);
    return ADBC_STATUS_INTERNAL;
  }
  e->kind = OPT_BYTES;
  e->bytes_len = len;
  if (len > 0 && v) {
    e->bytes_val = (uint8_t*)malloc(len);
    memcpy(e->bytes_val, v, len);
  }
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_set_int(opt_store_t* s, const char* k, int64_t v,
                                  struct AdbcError* err) {
  opt_entry_t* e = opt_upsert(s, k);
  if (!e) {
    set_err(err, "option store full", "HY000", 0);
    return ADBC_STATUS_INTERNAL;
  }
  e->kind = OPT_INT;
  e->int_val = v;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_set_double(opt_store_t* s, const char* k, double v,
                                     struct AdbcError* err) {
  opt_entry_t* e = opt_upsert(s, k);
  if (!e) {
    set_err(err, "option store full", "HY000", 0);
    return ADBC_STATUS_INTERNAL;
  }
  e->kind = OPT_DOUBLE;
  e->double_val = v;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_get_str(opt_store_t* s, const char* k, char* val, size_t* len,
                                  struct AdbcError* err) {
  opt_entry_t* e = opt_find(s, k);
  if (!e || e->kind != OPT_STR || !e->str_val) {
    set_err(err, "option not found", NULL, 0);
    return ADBC_STATUS_NOT_FOUND;
  }
  size_t needed = strlen(e->str_val) + 1;
  if (needed <= *len && val) {
    memcpy(val, e->str_val, needed);
  }
  *len = needed;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_get_bytes(opt_store_t* s, const char* k, uint8_t* val,
                                    size_t* len, struct AdbcError* err) {
  opt_entry_t* e = opt_find(s, k);
  if (!e || e->kind != OPT_BYTES) {
    set_err(err, "option not found", NULL, 0);
    return ADBC_STATUS_NOT_FOUND;
  }
  size_t needed = e->bytes_len;
  if (needed <= *len && val && needed > 0) {
    memcpy(val, e->bytes_val, needed);
  }
  *len = needed;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_get_int(opt_store_t* s, const char* k, int64_t* val,
                                  struct AdbcError* err) {
  opt_entry_t* e = opt_find(s, k);
  if (!e || e->kind != OPT_INT) {
    set_err(err, "option not found", NULL, 0);
    return ADBC_STATUS_NOT_FOUND;
  }
  *val = e->int_val;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode opt_get_double(opt_store_t* s, const char* k, double* val,
                                     struct AdbcError* err) {
  opt_entry_t* e = opt_find(s, k);
  if (!e || e->kind != OPT_DOUBLE) {
    set_err(err, "option not found", NULL, 0);
    return ADBC_STATUS_NOT_FOUND;
  }
  *val = e->double_val;
  return ADBC_STATUS_OK;
}

/* --- Minimal valid Arrow C Data/Stream producer (id: int64, name: utf8) --- */

static void release_schema(struct ArrowSchema* s) {
  if (!s || !s->release) return;
  if (s->children) {
    for (int64_t i = 0; i < s->n_children; ++i) {
      if (s->children[i]) {
        if (s->children[i]->release) s->children[i]->release(s->children[i]);
        free(s->children[i]);
      }
    }
    free(s->children);
  }
  s->release = NULL;
}

typedef enum {
  SCHEMA_NORMAL = 0,
  SCHEMA_DUP_COLS = 1,
  SCHEMA_DECIMAL = 2,
  SCHEMA_BAD_FORMAT = 3
} mock_schema_kind_t;

static int build_schema_kind(struct ArrowSchema* out, mock_schema_kind_t kind) {
  memset(out, 0, sizeof(*out));
  out->format = "+s";
  out->name = "";
  out->n_children = 2;
  out->children = (struct ArrowSchema**)calloc(2, sizeof(struct ArrowSchema*));
  out->release = release_schema;

  struct ArrowSchema* c0 = (struct ArrowSchema*)calloc(1, sizeof(struct ArrowSchema));
  c0->format = "l";
  c0->name = "id";
  c0->release = release_schema;

  struct ArrowSchema* c1 = (struct ArrowSchema*)calloc(1, sizeof(struct ArrowSchema));
  switch (kind) {
    case SCHEMA_DUP_COLS:
      c1->format = "l";
      c1->name = "id";
      break;
    case SCHEMA_DECIMAL:
      c1->format = "d:38,10";
      c1->name = "amount";
      break;
    case SCHEMA_BAD_FORMAT:
      c1->format = "xyz_unsupported";
      c1->name = "mystery";
      break;
    default:
      c1->format = "u";
      c1->name = "name";
      break;
  }
  c1->release = release_schema;

  out->children[0] = c0;
  out->children[1] = c1;
  return 0;
}

static void release_array(struct ArrowArray* a) {
  if (!a || !a->release) return;
  if (a->children) {
    for (int64_t i = 0; i < a->n_children; ++i) {
      if (a->children[i]) {
        if (a->children[i]->release) a->children[i]->release(a->children[i]);
        free(a->children[i]);
      }
    }
    free(a->children);
  }
  if (a->buffers) {
    for (int64_t i = 0; i < a->n_buffers; ++i) {
      free((void*)a->buffers[i]);
    }
    free((void*)a->buffers);
  }
  a->release = NULL;
}

static int build_batch(struct ArrowArray* out, int64_t id_offset) {
  memset(out, 0, sizeof(*out));
  out->length = 2;
  out->null_count = 0;
  out->n_buffers = 1;
  out->buffers = (const void**)calloc(1, sizeof(void*));
  out->n_children = 2;
  out->children = (struct ArrowArray**)calloc(2, sizeof(struct ArrowArray*));
  out->release = release_array;

  /* Column 0: int64 [1 + id_offset, 2 + id_offset] */
  struct ArrowArray* c0 = (struct ArrowArray*)calloc(1, sizeof(struct ArrowArray));
  c0->length = 2;
  c0->null_count = 0;
  c0->n_buffers = 2;
  c0->buffers = (const void**)calloc(2, sizeof(void*));
  int64_t* ids = (int64_t*)malloc(2 * sizeof(int64_t));
  ids[0] = 1 + id_offset;
  ids[1] = 2 + id_offset;
  c0->buffers[0] = NULL;
  c0->buffers[1] = ids;
  c0->release = release_array;

  /* Column 1: utf8 ["alpha", "beta"] */
  struct ArrowArray* c1 = (struct ArrowArray*)calloc(1, sizeof(struct ArrowArray));
  c1->length = 2;
  c1->null_count = 0;
  c1->n_buffers = 3;
  c1->buffers = (const void**)calloc(3, sizeof(void*));
  int32_t* offsets = (int32_t*)malloc(3 * sizeof(int32_t));
  offsets[0] = 0;
  offsets[1] = 5;
  offsets[2] = 9;
  char* chars = (char*)malloc(9);
  memcpy(chars, "alphabeta", 9);
  c1->buffers[0] = NULL;
  c1->buffers[1] = offsets;
  c1->buffers[2] = chars;
  c1->release = release_array;

  out->children[0] = c0;
  out->children[1] = c1;
  return 0;
}

typedef struct {
  int batches_left;
  int batch_index;
  int fail_after_first;
  int64_t id_offset;
  mock_schema_kind_t schema_kind;
  const char* last_error;
  struct AdbcError stream_err;
} mock_stream_state_t;

static int stream_get_schema(struct ArrowArrayStream* s, struct ArrowSchema* out) {
  mock_stream_state_t* st = (mock_stream_state_t*)s->private_data;
  return build_schema_kind(out, st ? st->schema_kind : SCHEMA_NORMAL);
}

static int stream_get_next(struct ArrowArrayStream* s, struct ArrowArray* out) {
  mock_stream_state_t* st = (mock_stream_state_t*)s->private_data;
  if (!st) {
    memset(out, 0, sizeof(*out));
    return 0;
  }
  if (st->fail_after_first && st->batch_index == 1) {
    st->last_error = "simulated mid-stream network failure";
    return 5; /* EIO */
  }
  if (st->batches_left <= 0) {
    memset(out, 0, sizeof(*out));
    return 0;
  }
  int64_t off = st->id_offset + (int64_t)st->batch_index * 2;
  st->batch_index++;
  st->batches_left--;
  return build_batch(out, off);
}

static const char* stream_get_last_error(struct ArrowArrayStream* s) {
  mock_stream_state_t* st = (mock_stream_state_t*)s->private_data;
  return st ? st->last_error : NULL;
}

static void stream_release(struct ArrowArrayStream* s) {
  if (!s || !s->release) return;
  mock_stream_state_t* st = (mock_stream_state_t*)s->private_data;
  if (st && st->stream_err.release) {
    st->stream_err.release(&st->stream_err);
  }
  free(s->private_data);
  s->private_data = NULL;
  s->release = NULL;
}

static void init_empty_stream(struct ArrowArrayStream* out) {
  mock_stream_state_t* sst = (mock_stream_state_t*)calloc(1, sizeof(mock_stream_state_t));
  sst->batches_left = 0;
  out->get_schema = stream_get_schema;
  out->get_next = stream_get_next;
  out->get_last_error = stream_get_last_error;
  out->release = stream_release;
  out->private_data = sst;
}

/* --- Mock ADBC state --- */

typedef struct {
  int fail_init;
  int64_t id_offset;
  opt_store_t opts;
} mock_db_t;

typedef struct {
  mock_db_t* db;
  int commits;
  int rollbacks;
  int cancels;
  opt_store_t opts;
} mock_conn_t;

typedef struct {
  mock_conn_t* conn;
  char* sql;
  int prepared;
  int cancels;
  int64_t bound_rows;
  int64_t param_offset;
  opt_store_t opts;
} mock_stmt_t;

/* --- Database methods --- */

static AdbcStatusCode mock_db_new(struct AdbcDatabase* db, struct AdbcError* err) {
  (void)err;
  db->private_data = calloc(1, sizeof(mock_db_t));
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_db_set_opt(struct AdbcDatabase* db, const char* k,
                                      const char* v, struct AdbcError* err) {
  mock_db_t* st = (mock_db_t*)db->private_data;
  if (strcmp(k, "fail_init") == 0 && strcmp(v, "true") == 0) {
    st->fail_init = 1;
  } else if (strcmp(k, "id_offset") == 0) {
    st->id_offset = strtoll(v, NULL, 10);
  }
  return opt_set_str(&st->opts, k, v, err);
}

static AdbcStatusCode mock_db_set_opt_bytes(struct AdbcDatabase* db, const char* k,
                                            const uint8_t* v, size_t len,
                                            struct AdbcError* err) {
  return opt_set_bytes(&((mock_db_t*)db->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_db_set_opt_int(struct AdbcDatabase* db, const char* k,
                                          int64_t v, struct AdbcError* err) {
  return opt_set_int(&((mock_db_t*)db->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_db_set_opt_double(struct AdbcDatabase* db, const char* k,
                                             double v, struct AdbcError* err) {
  return opt_set_double(&((mock_db_t*)db->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_db_get_opt(struct AdbcDatabase* db, const char* k, char* v,
                                      size_t* len, struct AdbcError* err) {
  return opt_get_str(&((mock_db_t*)db->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_db_get_opt_bytes(struct AdbcDatabase* db, const char* k,
                                            uint8_t* v, size_t* len,
                                            struct AdbcError* err) {
  return opt_get_bytes(&((mock_db_t*)db->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_db_get_opt_int(struct AdbcDatabase* db, const char* k,
                                          int64_t* v, struct AdbcError* err) {
  return opt_get_int(&((mock_db_t*)db->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_db_get_opt_double(struct AdbcDatabase* db, const char* k,
                                             double* v, struct AdbcError* err) {
  return opt_get_double(&((mock_db_t*)db->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_db_init(struct AdbcDatabase* db, struct AdbcError* err) {
  mock_db_t* st = (mock_db_t*)db->private_data;
  if (st->fail_init) {
    set_err(err, "mock database init failed", "HY000", 42);
    return ADBC_STATUS_INVALID_ARGUMENT;
  }
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_db_release(struct AdbcDatabase* db, struct AdbcError* err) {
  (void)err;
  mock_db_t* st = (mock_db_t*)db->private_data;
  if (st) {
    opt_store_free(&st->opts);
    free(st);
    db->private_data = NULL;
  }
  return ADBC_STATUS_OK;
}

/* --- Connection methods --- */

static AdbcStatusCode mock_conn_new(struct AdbcConnection* c, struct AdbcError* err) {
  (void)err;
  c->private_data = calloc(1, sizeof(mock_conn_t));
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_set_opt(struct AdbcConnection* c, const char* k,
                                        const char* v, struct AdbcError* err) {
  return opt_set_str(&((mock_conn_t*)c->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_conn_set_opt_bytes(struct AdbcConnection* c, const char* k,
                                              const uint8_t* v, size_t len,
                                              struct AdbcError* err) {
  return opt_set_bytes(&((mock_conn_t*)c->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_conn_set_opt_int(struct AdbcConnection* c, const char* k,
                                            int64_t v, struct AdbcError* err) {
  return opt_set_int(&((mock_conn_t*)c->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_conn_set_opt_double(struct AdbcConnection* c, const char* k,
                                               double v, struct AdbcError* err) {
  return opt_set_double(&((mock_conn_t*)c->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_conn_get_opt(struct AdbcConnection* c, const char* k, char* v,
                                        size_t* len, struct AdbcError* err) {
  return opt_get_str(&((mock_conn_t*)c->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_conn_get_opt_bytes(struct AdbcConnection* c, const char* k,
                                              uint8_t* v, size_t* len,
                                              struct AdbcError* err) {
  return opt_get_bytes(&((mock_conn_t*)c->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_conn_get_opt_int(struct AdbcConnection* c, const char* k,
                                            int64_t* v, struct AdbcError* err) {
  return opt_get_int(&((mock_conn_t*)c->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_conn_get_opt_double(struct AdbcConnection* c, const char* k,
                                               double* v, struct AdbcError* err) {
  return opt_get_double(&((mock_conn_t*)c->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_conn_init(struct AdbcConnection* c, struct AdbcDatabase* db,
                                     struct AdbcError* err) {
  (void)err;
  mock_conn_t* st = (mock_conn_t*)c->private_data;
  st->db = (mock_db_t*)db->private_data;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_release(struct AdbcConnection* c, struct AdbcError* err) {
  (void)err;
  mock_conn_t* st = (mock_conn_t*)c->private_data;
  if (st) {
    opt_store_free(&st->opts);
    free(st);
    c->private_data = NULL;
  }
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_commit(struct AdbcConnection* c, struct AdbcError* err) {
  (void)err;
  ((mock_conn_t*)c->private_data)->commits++;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_rollback(struct AdbcConnection* c,
                                         struct AdbcError* err) {
  (void)err;
  ((mock_conn_t*)c->private_data)->rollbacks++;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_get_info(struct AdbcConnection* c,
                                         const uint32_t* info_codes,
                                         size_t info_codes_length,
                                         struct ArrowArrayStream* out,
                                         struct AdbcError* err) {
  (void)c;
  (void)info_codes;
  (void)info_codes_length;
  (void)err;
  init_empty_stream(out);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_get_objects(struct AdbcConnection* c, int depth,
                                            const char* catalog, const char* db_schema,
                                            const char* table_name,
                                            const char** table_type,
                                            const char* column_name,
                                            struct ArrowArrayStream* out,
                                            struct AdbcError* err) {
  (void)c;
  (void)depth;
  (void)catalog;
  (void)db_schema;
  (void)table_name;
  (void)table_type;
  (void)column_name;
  (void)err;
  init_empty_stream(out);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_get_table_schema(struct AdbcConnection* c,
                                                 const char* catalog,
                                                 const char* db_schema,
                                                 const char* table_name,
                                                 struct ArrowSchema* schema,
                                                 struct AdbcError* err) {
  (void)c;
  (void)catalog;
  (void)db_schema;
  if (!table_name || strcmp(table_name, "nonexistent_table") == 0) {
    set_err(err, "table not found", "42P01", 0);
    return ADBC_STATUS_NOT_FOUND;
  }
  build_schema_kind(schema, SCHEMA_NORMAL);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_get_table_types(struct AdbcConnection* c,
                                                struct ArrowArrayStream* out,
                                                struct AdbcError* err) {
  (void)c;
  (void)err;
  init_empty_stream(out);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_cancel(struct AdbcConnection* c, struct AdbcError* err) {
  (void)err;
  ((mock_conn_t*)c->private_data)->cancels++;
  return ADBC_STATUS_OK;
}

/* --- Statement methods --- */

static AdbcStatusCode mock_stmt_new(struct AdbcConnection* c, struct AdbcStatement* s,
                                    struct AdbcError* err) {
  (void)err;
  mock_stmt_t* st = (mock_stmt_t*)calloc(1, sizeof(mock_stmt_t));
  st->conn = (mock_conn_t*)c->private_data;
  st->bound_rows = -1;
  s->private_data = st;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_release(struct AdbcStatement* s, struct AdbcError* err) {
  (void)err;
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (st) {
    opt_store_free(&st->opts);
    free(st->sql);
    free(st);
    s->private_data = NULL;
  }
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_set_opt(struct AdbcStatement* s, const char* k,
                                        const char* v, struct AdbcError* err) {
  return opt_set_str(&((mock_stmt_t*)s->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_stmt_set_opt_bytes(struct AdbcStatement* s, const char* k,
                                              const uint8_t* v, size_t len,
                                              struct AdbcError* err) {
  return opt_set_bytes(&((mock_stmt_t*)s->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_stmt_set_opt_int(struct AdbcStatement* s, const char* k,
                                            int64_t v, struct AdbcError* err) {
  return opt_set_int(&((mock_stmt_t*)s->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_stmt_set_opt_double(struct AdbcStatement* s, const char* k,
                                               double v, struct AdbcError* err) {
  return opt_set_double(&((mock_stmt_t*)s->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_stmt_get_opt(struct AdbcStatement* s, const char* k, char* v,
                                        size_t* len, struct AdbcError* err) {
  return opt_get_str(&((mock_stmt_t*)s->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_stmt_get_opt_bytes(struct AdbcStatement* s, const char* k,
                                              uint8_t* v, size_t* len,
                                              struct AdbcError* err) {
  return opt_get_bytes(&((mock_stmt_t*)s->private_data)->opts, k, v, len, err);
}

static AdbcStatusCode mock_stmt_get_opt_int(struct AdbcStatement* s, const char* k,
                                            int64_t* v, struct AdbcError* err) {
  return opt_get_int(&((mock_stmt_t*)s->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_stmt_get_opt_double(struct AdbcStatement* s, const char* k,
                                               double* v, struct AdbcError* err) {
  return opt_get_double(&((mock_stmt_t*)s->private_data)->opts, k, v, err);
}

static AdbcStatusCode mock_stmt_set_sql(struct AdbcStatement* s, const char* q,
                                        struct AdbcError* err) {
  (void)err;
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  free(st->sql);
  size_t n = strlen(q);
  st->sql = (char*)malloc(n + 1);
  memcpy(st->sql, q, n + 1);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_prepare(struct AdbcStatement* s, struct AdbcError* err) {
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (!st->sql) {
    set_err(err, "cannot prepare without SQL query", "HY000", 0);
    return ADBC_STATUS_INVALID_STATE;
  }
  st->prepared = 1;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_get_param_schema(struct AdbcStatement* s,
                                                 struct ArrowSchema* schema,
                                                 struct AdbcError* err) {
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (!st->prepared) {
    set_err(err, "statement not prepared", "HY000", 0);
    return ADBC_STATUS_INVALID_STATE;
  }
  build_schema_kind(schema, SCHEMA_NORMAL);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_bind(struct AdbcStatement* s, struct ArrowArray* values,
                                     struct ArrowSchema* schema, struct AdbcError* err) {
  (void)err;
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (schema && schema->n_children >= 1 && schema->children[0] &&
      strcmp(schema->children[0]->format, "l") == 0 && values &&
      values->n_children >= 1 && values->children[0] &&
      values->children[0]->length >= 1 && values->children[0]->n_buffers >= 2 &&
      values->children[0]->buffers[1]) {
    const int64_t* p = (const int64_t*)values->children[0]->buffers[1];
    st->param_offset = p[0];
  }
  if (values && values->release) values->release(values);
  if (schema && schema->release) schema->release(schema);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_bind_stream(struct AdbcStatement* s,
                                            struct ArrowArrayStream* stream,
                                            struct AdbcError* err) {
  (void)err;
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  int64_t total = 0;
  if (stream && stream->get_next) {
    struct ArrowArray batch;
    memset(&batch, 0, sizeof(batch));
    while (stream->get_next(stream, &batch) == 0 && batch.release != NULL) {
      total += batch.length;
      batch.release(&batch);
      memset(&batch, 0, sizeof(batch));
    }
  }
  if (stream && stream->release) {
    stream->release(stream);
  }
  st->bound_rows = total;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_exec(struct AdbcStatement* s,
                                     struct ArrowArrayStream* out, int64_t* rows_affected,
                                     struct AdbcError* err) {
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (st->sql && strcmp(st->sql, "ERROR") == 0) {
    set_err(err, "mock syntax error", "42000", 1064);
    return ADBC_STATUS_INVALID_ARGUMENT;
  }
  if (st->sql && strcmp(st->sql, "ERROR_WITH_DETAILS") == 0) {
    const uint8_t bin_val[] = {0x00, 0x01, 0xFF};
    set_err_with_details(err, "mock detailed error", "22000", "adbc.mock.detail",
                         "extra-context", "adbc.mock.binary", bin_val, sizeof(bin_val));
    return ADBC_STATUS_INVALID_DATA;
  }
  if (!out) {
    if (rows_affected) {
      if (st->sql && strcmp(st->sql, "ROWS_UNKNOWN") == 0) {
        *rows_affected = -1;
      } else {
        *rows_affected = (st->bound_rows >= 0) ? st->bound_rows : 3;
      }
    }
    return ADBC_STATUS_OK;
  }
  mock_stream_state_t* sst = (mock_stream_state_t*)calloc(1, sizeof(mock_stream_state_t));
  if (st->sql && strstr(st->sql, "DUP_COLS") != NULL) {
    sst->schema_kind = SCHEMA_DUP_COLS;
  } else if (st->sql && strstr(st->sql, "DECIMAL_COL") != NULL) {
    sst->schema_kind = SCHEMA_DECIMAL;
  } else if (st->sql && strstr(st->sql, "BAD_FORMAT") != NULL) {
    sst->schema_kind = SCHEMA_BAD_FORMAT;
  } else {
    sst->schema_kind = SCHEMA_NORMAL;
  }
  if (st->sql && strstr(st->sql, "EMPTY") != NULL) {
    sst->batches_left = 0;
  } else if (st->sql && strstr(st->sql, "MULTI_BATCH") != NULL) {
    sst->batches_left = 3;
  } else if (st->sql && strstr(st->sql, "MID_STREAM_ERROR") != NULL) {
    sst->batches_left = 2;
    sst->fail_after_first = 1;
  } else {
    sst->batches_left = 1;
  }
  sst->id_offset = st->conn->db->id_offset + st->param_offset;
  out->get_schema = stream_get_schema;
  out->get_next = stream_get_next;
  out->get_last_error = stream_get_last_error;
  out->release = stream_release;
  out->private_data = sst;
  if (rows_affected) {
    if (st->sql && strstr(st->sql, "ROWS_UNKNOWN") != NULL) {
      *rows_affected = -1;
    } else {
      *rows_affected = (int64_t)sst->batches_left * 2;
    }
  }
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_exec_schema(struct AdbcStatement* s,
                                            struct ArrowSchema* schema,
                                            struct AdbcError* err) {
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (!st->sql) {
    set_err(err, "no SQL query set", "HY000", 0);
    return ADBC_STATUS_INVALID_STATE;
  }
  build_schema_kind(schema, SCHEMA_NORMAL);
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_cancel(struct AdbcStatement* s, struct AdbcError* err) {
  (void)err;
  ((mock_stmt_t*)s->private_data)->cancels++;
  return ADBC_STATUS_OK;
}

static void release_mock_partitions(struct AdbcPartitions* p) {
  if (!p || !p->release) return;
  if (p->partitions) {
    for (size_t i = 0; i < p->num_partitions; ++i) {
      free((void*)p->partitions[i]);
    }
    free(p->partitions);
  }
  free((void*)p->partition_lengths);
  p->partitions = NULL;
  p->partition_lengths = NULL;
  p->num_partitions = 0;
  p->release = NULL;
}

static AdbcStatusCode mock_stmt_set_substrait(struct AdbcStatement* s,
                                              const uint8_t* plan, size_t length,
                                              struct AdbcError* err) {
  (void)s;
  if (!plan) {
    set_err(err, "NULL substrait plan pointer", "HY000", 0);
    return ADBC_STATUS_INVALID_ARGUMENT;
  }
  (void)length;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_stmt_exec_partitions(struct AdbcStatement* s,
                                                struct ArrowSchema* schema,
                                                struct AdbcPartitions* partitions,
                                                int64_t* rows_affected,
                                                struct AdbcError* err) {
  mock_stmt_t* st = (mock_stmt_t*)s->private_data;
  if (!st->sql) {
    set_err(err, "no SQL query set", "HY000", 0);
    return ADBC_STATUS_INVALID_STATE;
  }
  if (schema) {
    build_schema_kind(schema, SCHEMA_NORMAL);
  }
  memset(partitions, 0, sizeof(*partitions));
  if (strstr(st->sql, "ZERO_PARTITIONS") != NULL) {
    partitions->num_partitions = 0;
    partitions->release = release_mock_partitions;
    if (rows_affected) *rows_affected = 0;
    return ADBC_STATUS_OK;
  }
  partitions->num_partitions = 2;
  partitions->partitions = (const uint8_t**)calloc(2, sizeof(uint8_t*));
  partitions->partition_lengths = (size_t*)calloc(2, sizeof(size_t));
  char* p0 = (char*)malloc(5);
  memcpy(p0, "part0", 5);
  char* p1 = (char*)malloc(5);
  memcpy(p1, "part1", 5);
  partitions->partitions[0] = (const uint8_t*)p0;
  ((size_t*)partitions->partition_lengths)[0] = 5;
  partitions->partitions[1] = (const uint8_t*)p1;
  ((size_t*)partitions->partition_lengths)[1] = 5;
  partitions->release = release_mock_partitions;
  if (rows_affected) *rows_affected = 4;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_read_partition(struct AdbcConnection* c,
                                               const uint8_t* serialized_partition,
                                               size_t serialized_length,
                                               struct ArrowArrayStream* out,
                                               struct AdbcError* err) {
  (void)c;
  if (!serialized_partition) {
    set_err(err, "NULL partition pointer", "HY000", 0);
    return ADBC_STATUS_INVALID_ARGUMENT;
  }
  (void)serialized_length;
  mock_stream_state_t* sst = (mock_stream_state_t*)calloc(1, sizeof(mock_stream_state_t));
  sst->batches_left = 1;
  sst->schema_kind = SCHEMA_NORMAL;
  out->get_schema = stream_get_schema;
  out->get_next = stream_get_next;
  out->get_last_error = stream_get_last_error;
  out->release = stream_release;
  out->private_data = sst;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_get_statistics(struct AdbcConnection* c,
                                               const char* catalog, const char* db_schema,
                                               const char* table_name, char approximate,
                                               struct ArrowArrayStream* out,
                                               struct AdbcError* err) {
  (void)c;
  (void)catalog;
  (void)db_schema;
  (void)table_name;
  (void)approximate;
  (void)err;
  mock_stream_state_t* sst = (mock_stream_state_t*)calloc(1, sizeof(mock_stream_state_t));
  sst->batches_left = 1;
  sst->schema_kind = SCHEMA_NORMAL;
  out->get_schema = stream_get_schema;
  out->get_next = stream_get_next;
  out->get_last_error = stream_get_last_error;
  out->release = stream_release;
  out->private_data = sst;
  return ADBC_STATUS_OK;
}

static AdbcStatusCode mock_conn_get_statistic_names(struct AdbcConnection* c,
                                                    struct ArrowArrayStream* out,
                                                    struct AdbcError* err) {
  (void)c;
  (void)err;
  init_empty_stream(out);
  return ADBC_STATUS_OK;
}

static struct AdbcError kOkStreamError = {NULL, 0, {0, 0, 0, 0, 0}, NULL, NULL, NULL};

static const struct AdbcError* mock_error_from_array_stream(
    struct ArrowArrayStream* stream, AdbcStatusCode* status) {
  if (!stream || !stream->private_data) {
    if (status) *status = ADBC_STATUS_OK;
    return &kOkStreamError;
  }
  mock_stream_state_t* st = (mock_stream_state_t*)stream->private_data;
  if (!st->last_error) {
    if (status) *status = ADBC_STATUS_OK;
    /* Intentionally return non-NULL with ADBC_STATUS_OK per adbc.h spec. */
    return &kOkStreamError;
  }
  if (status) *status = ADBC_STATUS_IO;
  set_err(&st->stream_err, st->last_error, "08006", 77);
  return &st->stream_err;
}

static AdbcStatusCode mock_driver_release(struct AdbcDriver* d, struct AdbcError* err) {
  (void)d;
  (void)err;
  return ADBC_STATUS_OK;
}

static void populate_v100_table(struct AdbcDriver* drv) {
  drv->release = mock_driver_release;
  drv->DatabaseNew = mock_db_new;
  drv->DatabaseSetOption = mock_db_set_opt;
  drv->DatabaseInit = mock_db_init;
  drv->DatabaseRelease = mock_db_release;
  drv->ConnectionNew = mock_conn_new;
  drv->ConnectionSetOption = mock_conn_set_opt;
  drv->ConnectionInit = mock_conn_init;
  drv->ConnectionRelease = mock_conn_release;
  drv->ConnectionCommit = mock_conn_commit;
  drv->ConnectionRollback = mock_conn_rollback;
  drv->ConnectionGetInfo = mock_conn_get_info;
  drv->ConnectionGetObjects = mock_conn_get_objects;
  drv->ConnectionGetTableSchema = mock_conn_get_table_schema;
  drv->ConnectionGetTableTypes = mock_conn_get_table_types;
  drv->StatementNew = mock_stmt_new;
  drv->StatementRelease = mock_stmt_release;
  drv->StatementSetOption = mock_stmt_set_opt;
  drv->StatementSetSqlQuery = mock_stmt_set_sql;
  drv->StatementPrepare = mock_stmt_prepare;
  drv->StatementGetParameterSchema = mock_stmt_get_param_schema;
  drv->StatementBind = mock_stmt_bind;
  drv->StatementBindStream = mock_stmt_bind_stream;
  drv->StatementExecuteQuery = mock_stmt_exec;
}

ADBC_EXPORT
AdbcStatusCode AdbcDriverMockDriverInit(int version, void* raw_driver,
                                        struct AdbcError* err) {
  if (version != ADBC_VERSION_1_1_0 && version != ADBC_VERSION_1_0_0) {
    set_err(err, "unsupported ADBC version", "0A000", 0);
    return ADBC_STATUS_NOT_IMPLEMENTED;
  }
  struct AdbcDriver* drv = (struct AdbcDriver*)raw_driver;
  populate_v100_table(drv);
  if (version == ADBC_VERSION_1_1_0) {
    drv->ErrorGetDetailCount = mock_error_detail_count;
    drv->ErrorGetDetail = mock_error_detail;

    drv->DatabaseSetOptionBytes = mock_db_set_opt_bytes;
    drv->DatabaseSetOptionInt = mock_db_set_opt_int;
    drv->DatabaseSetOptionDouble = mock_db_set_opt_double;
    drv->DatabaseGetOption = mock_db_get_opt;
    drv->DatabaseGetOptionBytes = mock_db_get_opt_bytes;
    drv->DatabaseGetOptionInt = mock_db_get_opt_int;
    drv->DatabaseGetOptionDouble = mock_db_get_opt_double;

    drv->ConnectionSetOptionBytes = mock_conn_set_opt_bytes;
    drv->ConnectionSetOptionInt = mock_conn_set_opt_int;
    drv->ConnectionSetOptionDouble = mock_conn_set_opt_double;
    drv->ConnectionGetOption = mock_conn_get_opt;
    drv->ConnectionGetOptionBytes = mock_conn_get_opt_bytes;
    drv->ConnectionGetOptionInt = mock_conn_get_opt_int;
    drv->ConnectionGetOptionDouble = mock_conn_get_opt_double;
    drv->ConnectionCancel = mock_conn_cancel;
    drv->ConnectionReadPartition = mock_conn_read_partition;
    drv->ConnectionGetStatistics = mock_conn_get_statistics;
    drv->ConnectionGetStatisticNames = mock_conn_get_statistic_names;
    drv->ErrorFromArrayStream = mock_error_from_array_stream;

    drv->StatementSetOptionBytes = mock_stmt_set_opt_bytes;
    drv->StatementSetOptionInt = mock_stmt_set_opt_int;
    drv->StatementSetOptionDouble = mock_stmt_set_opt_double;
    drv->StatementGetOption = mock_stmt_get_opt;
    drv->StatementGetOptionBytes = mock_stmt_get_opt_bytes;
    drv->StatementGetOptionInt = mock_stmt_get_opt_int;
    drv->StatementGetOptionDouble = mock_stmt_get_opt_double;
    drv->StatementSetSubstraitPlan = mock_stmt_set_substrait;
    drv->StatementExecutePartitions = mock_stmt_exec_partitions;
    drv->StatementExecuteSchema = mock_stmt_exec_schema;
    drv->StatementCancel = mock_stmt_cancel;
  }
  return ADBC_STATUS_OK;
}

ADBC_EXPORT
AdbcStatusCode AdbcDriverInit(int version, void* raw_driver, struct AdbcError* err) {
  return AdbcDriverMockDriverInit(version, raw_driver, err);
}

/* ADBC 1.0.0-only driver: rejects 1.1.0 with NOT_IMPLEMENTED, supports 1.0.0. */
ADBC_EXPORT
AdbcStatusCode AdbcDriverV100Init(int version, void* raw_driver, struct AdbcError* err) {
  if (version != ADBC_VERSION_1_0_0) {
    set_err(err, "only ADBC 1.0.0 is supported", "0A000", 0);
    return ADBC_STATUS_NOT_IMPLEMENTED;
  }
  populate_v100_table((struct AdbcDriver*)raw_driver);
  return ADBC_STATUS_OK;
}

/* ADBC 1.1.0 driver that does NOT implement StatementSetOptionInt/Double. */
ADBC_EXPORT
AdbcStatusCode AdbcDriverV110NoNumInit(int version, void* raw_driver,
                                       struct AdbcError* err) {
  AdbcStatusCode rc = AdbcDriverMockDriverInit(version, raw_driver, err);
  if (rc != ADBC_STATUS_OK) return rc;
  if (version == ADBC_VERSION_1_1_0) {
    struct AdbcDriver* drv = (struct AdbcDriver*)raw_driver;
    drv->StatementSetOptionInt = NULL;
    drv->StatementSetOptionDouble = NULL;
  }
  return ADBC_STATUS_OK;
}

/* Driver whose init fails with ADBC_STATUS_INTERNAL and a custom message. */
ADBC_EXPORT
AdbcStatusCode AdbcDriverFailInit(int version, void* raw_driver, struct AdbcError* err) {
  (void)version;
  (void)raw_driver;
  set_err(err, "custom driver bootstrap failure", "HY000", 99);
  return ADBC_STATUS_INTERNAL;
}
