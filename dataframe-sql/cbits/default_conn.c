#include <stddef.h>

static void *df_sql_default_conn_ref = NULL;

void *df_sql_get_default_conn_ref(void) {
    return __atomic_load_n(&df_sql_default_conn_ref, __ATOMIC_ACQUIRE);
}

void *df_sql_cas_default_conn_ref(void *candidate) {
    void *expected = NULL;
    if (__atomic_compare_exchange_n(
            &df_sql_default_conn_ref,
            &expected,
            candidate,
            0,
            __ATOMIC_ACQ_REL,
            __ATOMIC_ACQUIRE)) {
        return candidate;
    }
    return expected;
}
