#ifndef PROCESS_CSV
#define PROCESS_CSV

#include <stddef.h>
#include <stdint.h>

// Define feature macros for SIMD support with carryless multiplication
// We need both SIMD instructions AND carryless multiplication for the CSV parser
#if defined(__AVX2__) && defined(__PCLMUL__)
  #define HAS_SIMD_CSV 1
  #define USE_AVX2 1
  #define SIMD_TARGET_ATTR
  #include <immintrin.h>
  #include <wmmintrin.h>
#elif defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  // Compile the AVX2+PCLMUL kernels with per-function target attributes and
  // dispatch at runtime via CPUID + XGETBV so portable x86-64 builds
  // still engage SIMD automatically on capable CPUs without libgcc runtime
  // symbols.
  #define HAS_SIMD_CSV 1
  #define USE_AVX2 1
  #define USE_RUNTIME_AVX2_DISPATCH 1
  #define SIMD_TARGET_ATTR __attribute__((target("avx2,pclmul")))
  #include <immintrin.h>
  #include <wmmintrin.h>
#elif defined(__ARM_NEON) && (defined(__ARM_FEATURE_AES) || defined(__ARM_FEATURE_CRYPTO))
  // Note: __ARM_FEATURE_CRYPTO is deprecated; prefer __ARM_FEATURE_AES
  // We need polynomial multiply (vmull_p64/PMULL) for carryless multiplication
  // Runtime check: 'pmull' flag in /proc/cpuinfo on Linux
  // We support both macros for compatibility with older compilers
  #define HAS_SIMD_CSV 1
  #define USE_NEON 1
  #define SIMD_TARGET_ATTR
  #include <arm_neon.h>
#endif

// CSV parsing constants
#define COMMA_CHAR 0x2C
#define NEWLINE_CHAR 0x0A
#define QUOTE_CHAR 0x22
#define ALL_ONES_MASK ~0ULL
#define ALL_ZEROS_MASK 0ULL

// Status codes reported via the `status` out-parameter of
// `get_delimiter_indices`.
#define GDI_OK 0
#define GDI_UNCLOSED_QUOTE 1

// Sentinel returned by `get_delimiter_indices` when the build lacks
// SIMD support or the running CPU does not advertise the carryless
// multiply extensions needed by the fast path.  The caller falls back
// to the Haskell state machine.
#define GDI_SIMD_UNAVAILABLE ((size_t)-1)
#define GDI_BUFFER_OVERFLOW ((size_t)-2)
#define GDI_NON_UNIFORM ((size_t)-3)

size_t get_delimiter_indices(uint8_t *buf, size_t len, uint8_t separator,
                             size_t *indices, int *status);

size_t count_delimiters_chunk(const uint8_t *buf, size_t base, size_t len,
                              uint8_t separator, int start_in_quote,
                              size_t *newline_count);

size_t emit_delimiter_indices_chunk(const uint8_t *buf, size_t base,
                                    size_t len, uint8_t separator,
                                    int start_in_quote, size_t ordinal_base,
                                    size_t *indices, size_t *rowends,
                                    size_t *rowend_count);

size_t scan_single_chunk_simd(const uint8_t *buf, size_t len,
                              uint8_t separator, size_t *indices,
                              size_t indices_cap, size_t *rowends,
                              size_t rowends_cap, size_t *rowend_count,
                              int *end_in_quote, int *is_uniform,
                              size_t *uniform_stride);

size_t scan_single_chunk_simd_u32(const uint8_t *buf, size_t len,
                                  uint8_t separator, uint32_t *indices,
                                  size_t indices_cap, size_t *row_count,
                                  int *end_in_quote, size_t *uniform_stride);

size_t parse_double_col_u32(const uint8_t *buf, size_t content_len,
                            const uint32_t *delims, size_t stride,
                            size_t row_off, size_t num_rows, size_t col,
                            double *out);

size_t parse_int_col_u32(const uint8_t *buf, size_t content_len,
                         const uint32_t *delims, size_t stride,
                         size_t row_off, size_t num_rows, size_t col,
                         int64_t *out);

size_t extract_text_col_u32(const uint8_t *buf, size_t content_len,
                            const uint32_t *delims, size_t stride,
                            size_t row_off, size_t num_rows, size_t col,
                            uint8_t *out_bytes, size_t byte_cap,
                            int32_t *out_offs, size_t *out_pos);

#endif
