#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

/*
 * Thread-safe open-addressing pointer sets tracking live C heap allocations
 * and Haskell StablePtrs exported across the Arrow C Data Interface.
 */

#define SLOT_EMPTY     ((uintptr_t)0)
#define SLOT_TOMBSTONE (~(uintptr_t)0)

typedef struct {
    uintptr_t *slots;
    size_t     cap;
    size_t     live;
    size_t     used;
} ptr_set_t;

static volatile char g_ledger_lock = 0;
static ptr_set_t     g_ptr_set     = { NULL, 0, 0, 0 };
static ptr_set_t     g_stable_set  = { NULL, 0, 0, 0 };

static inline void ledger_acquire(void) {
    while (__atomic_test_and_set(&g_ledger_lock, __ATOMIC_ACQUIRE)) {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#endif
    }
}

static inline void ledger_release(void) {
    __atomic_clear(&g_ledger_lock, __ATOMIC_RELEASE);
}

static inline size_t mix_ptr(uintptr_t x) {
    uint64_t h = (uint64_t)x;
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    return (size_t)h;
}

static inline uintptr_t normalize_key(size_t raw) {
    uintptr_t k = (uintptr_t)raw;
    if (k == SLOT_EMPTY) return (uintptr_t)1;
    if (k == SLOT_TOMBSTONE) return ~(uintptr_t)1;
    return k;
}

static void ptr_set_rehash(ptr_set_t *s, size_t new_cap) {
    uintptr_t *fresh = (uintptr_t *)calloc(new_cap, sizeof(uintptr_t));
    if (!fresh) return;
    size_t mask = new_cap - 1;
    for (size_t i = 0; i < s->cap; i++) {
        uintptr_t k = s->slots[i];
        if (k != SLOT_EMPTY && k != SLOT_TOMBSTONE) {
            size_t idx = mix_ptr(k) & mask;
            while (fresh[idx] != SLOT_EMPTY) {
                idx = (idx + 1) & mask;
            }
            fresh[idx] = k;
        }
    }
    free(s->slots);
    s->slots = fresh;
    s->cap   = new_cap;
    s->used  = s->live;
}

static void ptr_set_insert(ptr_set_t *s, uintptr_t k) {
    if (s->cap == 0) {
        ptr_set_rehash(s, 256);
    } else if ((s->used + 1) * 2 >= s->cap) {
        size_t next_cap = (s->live * 4 >= s->cap) ? (s->cap * 2) : s->cap;
        ptr_set_rehash(s, next_cap);
    }
    if (!s->slots) return;
    size_t mask = s->cap - 1;
    size_t idx  = mix_ptr(k) & mask;
    size_t tomb = ~(size_t)0;
    for (;;) {
        uintptr_t cur = s->slots[idx];
        if (cur == k) return;
        if (cur == SLOT_EMPTY) {
            if (tomb != ~(size_t)0) {
                s->slots[tomb] = k;
            } else {
                s->slots[idx] = k;
                s->used++;
            }
            s->live++;
            return;
        }
        if (cur == SLOT_TOMBSTONE && tomb == ~(size_t)0) {
            tomb = idx;
        }
        idx = (idx + 1) & mask;
    }
}

static int ptr_set_remove(ptr_set_t *s, uintptr_t k) {
    if (s->cap == 0 || !s->slots) return 0;
    size_t mask = s->cap - 1;
    size_t idx  = mix_ptr(k) & mask;
    for (;;) {
        uintptr_t cur = s->slots[idx];
        if (cur == SLOT_EMPTY) return 0;
        if (cur == k) {
            s->slots[idx] = SLOT_TOMBSTONE;
            s->live--;
            return 1;
        }
        idx = (idx + 1) & mask;
    }
}

void df_arrow_register_ptr(size_t raw) {
    uintptr_t k = normalize_key(raw);
    ledger_acquire();
    ptr_set_insert(&g_ptr_set, k);
    ledger_release();
}

int df_arrow_unregister_ptr(size_t raw) {
    uintptr_t k = normalize_key(raw);
    ledger_acquire();
    int ok = ptr_set_remove(&g_ptr_set, k);
    ledger_release();
    return ok;
}

void df_arrow_register_stable(size_t raw) {
    uintptr_t k = normalize_key(raw);
    ledger_acquire();
    ptr_set_insert(&g_stable_set, k);
    ledger_release();
}

int df_arrow_unregister_stable(size_t raw) {
    uintptr_t k = normalize_key(raw);
    ledger_acquire();
    int ok = ptr_set_remove(&g_stable_set, k);
    ledger_release();
    return ok;
}

size_t df_arrow_live_ptrs(void) {
    ledger_acquire();
    size_t n = g_ptr_set.live;
    ledger_release();
    return n;
}

size_t df_arrow_live_stables(void) {
    ledger_acquire();
    size_t n = g_stable_set.live;
    ledger_release();
    return n;
}
