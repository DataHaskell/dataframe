#include "process_csv.h"
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <limits.h>

/*
 * compile with clang -O3
 * in cabal use 
 *   cc-options: -O3
 *
 * Produce an array of field delimiter indices
 * Fields can be delimited by commas and newlines
 * TODO: allow the user to provide a custom delimiter
 * character to replace commas.
 * This should work with UTF-8, so long as the delimiter
 * character is a single byte.
 *
 * Delimiters can be escaped inside of quotes. Quotes
 * can also be placed inside quotes by double quoting.
 * For the purposes of this parser we can ignore double
 * quotes inside quotes, thereby treating the first quote
 * as the closing of the string and the next one the
 * immediate opening of a new one
 * 
 * We can find the quoted regions by first finding
 * the positions of the quotes (cmpeq and then movemask)
 * and then using the carryless multiplication operation
 * to know the regions that are quoted. We can then simply
 * and the inverse of the quotemask to exclude commas and
 * newlines inside quotes
 *
 */

// Checks if the current CPU and OS support both AVX2 and PCLMUL
// (carryless multiplication). Uses inline CPUID + XGETBV directly rather than
// GCC's __builtin_cpu_supports so we do not depend on libgcc's
// __cpu_indicator_init / __cpu_model symbols, which GHCi's static linker on
// Windows cannot resolve during Template Haskell evaluation.
#ifdef USE_RUNTIME_AVX2_DISPATCH
#include <cpuid.h>

static inline int cpu_has_avx2_pclmul(void) {
  static int cached = -1;
  int val = __atomic_load_n(&cached, __ATOMIC_RELAXED);
  if (__builtin_expect(val == -1, 0)) {
    unsigned int eax = 0, ebx = 0, ecx = 0, edx = 0;
    val = 0;
    __cpuid_count(0, 0, eax, ebx, ecx, edx);
    if (eax >= 7) {
      __cpuid_count(1, 0, eax, ebx, ecx, edx);
      // Leaf 1 ECX: bit 1 = PCLMULQDQ, bit 27 = OSXSAVE, bit 28 = AVX
      const unsigned int leaf1_mask = (1u << 1) | (1u << 27) | (1u << 28);
      if ((ecx & leaf1_mask) == leaf1_mask) {
        unsigned int xcr0_lo = 0, xcr0_hi = 0;
        __asm__ volatile("xgetbv" : "=a"(xcr0_lo), "=d"(xcr0_hi) : "c"(0));
        // XCR0 bits 1 (XMM) and 2 (YMM) must be enabled by the OS.
        if ((xcr0_lo & 0x6u) == 0x6u) {
          __cpuid_count(7, 0, eax, ebx, ecx, edx);
          // Leaf 7 subleaf 0 EBX: bit 5 = AVX2
          if (ebx & (1u << 5)) {
            val = 1;
          }
        }
      }
    }
    __atomic_store_n(&cached, val, __ATOMIC_RELAXED);
  }
  return val;
}
#endif

#ifdef HAS_SIMD_CSV
SIMD_TARGET_ATTR
// if the character is found at a particular
// position in the array of bytes, the
// corresponding bit in the returned uint64_t should
// be turned on.
// Example: searching for commas in
// input:  one, two, three
// result: 000100001000000
static uint64_t find_character_in_chunk(uint8_t *haystack, uint8_t needle) {
#ifdef USE_AVX2
  // AVX2 implementation: load two 32-byte chunks
  __m256i haystack_chunk1 = _mm256_loadu_si256((const __m256i *)(haystack));
  __m256i haystack_chunk2 = _mm256_loadu_si256((const __m256i *)(haystack + 32));


  // Create a vector where all elements are set to c.
  __m256i all_needles = _mm256_set1_epi8((char)needle);


  // Parallel, byte-wise comparison giving 0 in all positions not equal
  // to needle.
  __m256i haystack_matches1 = _mm256_cmpeq_epi8(haystack_chunk1, all_needles);
  __m256i haystack_matches2 = _mm256_cmpeq_epi8(haystack_chunk2, all_needles);

  // Because all butes from above are going to be all 1s or all
  // zeros we can put them into a 32-bit int by masking all
  // 1s vs all zeros.
  uint32_t lo = (uint32_t)_mm256_movemask_epi8(haystack_matches1);
  uint32_t hi = (uint32_t)_mm256_movemask_epi8(haystack_matches2);

  // combine both into 1 64-bit int
  return ((uint64_t)hi << 32) | (uint64_t)lo;
#else // USE_NEON
  // ARM NEON implementation: load 64 bytes deinterleaved
  uint8x16x4_t src = vld4q_u8(haystack);
  uint8x16_t mask = vmovq_n_u8(needle);
  uint8x16_t cmp0 = vceqq_u8(src.val[0], mask);
  uint8x16_t cmp1 = vceqq_u8(src.val[1], mask);
  uint8x16_t cmp2 = vceqq_u8(src.val[2], mask);
  uint8x16_t cmp3 = vceqq_u8(src.val[3], mask);

  // For an explanation of how to do movemask in
  // NEON, see: https://branchfree.org/2019/04/01/fitting-my-head-through-the-arm-holes-or-two-sequences-to-substitute-for-the-missing-pmovmskb-instruction-on-arm-neon/
  // The specific implementation below is owed to the 
  // user 'aqrit' in a comment on the blog above
  // There's also https://community.arm.com/arm-community-blogs/b/servers-and-cloud-computing-blog/posts/porting-x86-vector-bitmask-optimizations-to-arm-neon
  // 
  // The input to the move mask must be de-interleaved.
  // That is, for a string after vceqq_u8  we have,
  // cmp0 = aaaaaaaa / eeeeeeee / ...
  // cmp1 = bbbbbbbb / ffffffff / ...
  // cmp2 = cccccccc / gggggggg / ...
  // cmp3 = dddddddd / hhhhhhhh / ...
  // Luckily vld4q_u8 does this for us. Now we want
  // to interleave this into a 64bit integer with bits
  // abcdefgh...
  // cmp0 holds bits for positions
  // 0,4,8,..., cmp1 holds bits for 1,5,9,..., and so on.
  // So to bring together the bits for different positions
  // we right shift and combine with vsriq_n_u8
  //
  // vsriq_n_u8 shifts each byte of the first operand 
  // right by n bits, and combines it with the bits of
  // the second operand.
  // example:
  // uint8_t mask = 0xFF >> n; // if n = 1, 0111 1111
  // uint8_t shifted = operand1 >> n // 0bbb, bbbb
  // operand1 = (operand2 & (!mask)) | shifted
  // (aaaa aaaa & 1000 0000) | 0bbb bbbb = abbb bbbb
  // 
  // So we first bring together the bits the first two
  // rows and the next two rows (so to speak)
  // t0 = abbbbbbb/efffffff/...
  uint8x16_t t0 = vsriq_n_u8(cmp1, cmp0, 1);
  // t1 = cddddddd/ghhhhhhh/...
  uint8x16_t t1 = vsriq_n_u8(cmp3, cmp2, 1);
  // Now we must combine each of our combined rows
  // so that we get back our column interleaved
  // t2 = abcddddd/efghhhhh/...
  uint8x16_t t2 = vsriq_n_u8(t1, t0, 2);
  // Then to get rid of the repeated bits in the upper half
  // t3 = abcdabcd/efghefgh/...
  uint8x16_t t3 = vsriq_n_u8(t2, t2, 4);
  // and now it's the relatively simple matter of getting
  // rid of half the bits. We combine our 8bit words into 16
  // bit words for this step, and then we shift right by 4
  // and turn the result into an 8 bit word
  // afterreinterpert: abcdabcdefghefgh/...
  // afterrightshift: 0000abcdabcdefgh/...
  // take the lower bits: abcdefgh/...
  uint8x8_t t4 = vshrn_n_u16(vreinterpretq_u16_u8(t3), 4);
  // Finally we recombine them into a 64 bit integer
  // (vreinterpret_u64_u8 here does uint8x8 -> uint64x1
  // and vget_lane_u64 does uint64x1 -> uint64) 
  return vget_lane_u64(vreinterpret_u64_u8(t4), 0);
#endif
}
#endif

// I owe a debt to https://github.com/geofflangdale/simdcsv
// Assumes `chunk` points to 64 readable bytes.
// `in_quote_mask` is either ALL_ONES_MASK (~0ULL) if we enter this chunk
// inside a quoted string, or ALL_ZEROS_MASK (0ULL) otherwise; it is updated
// with the quote state at the end of the chunk.
// Also reports the unquoted-newline bits through `newline_bits_out` so the
// chunked scan can classify row ends without re-touching file bytes.
#ifdef HAS_SIMD_CSV
SIMD_TARGET_ATTR
static uint64_t parse_chunk_nl(uint8_t *chunk, uint8_t separator,
                               uint64_t *in_quote_mask,
                               uint64_t *newline_bits_out) {
  uint64_t quote_bits = find_character_in_chunk(chunk, QUOTE_CHAR);
  // Carryless multiplication by ALL_ONES_MASK computes the prefix-XOR of
  // `quote_bits`: each quote bit toggles the mask from 0 to 1 (entering a
  // quoted region) or 1 to 0 (leaving it).
  // See https://wunkolo.github.io/post/2020/05/pclmulqdq-tricks/
  // and section 3.1.1 of "Parsing Gigabytes of JSON per Second"
  // (Geoff Langdale, Daniel Lemire, https://arxiv.org/pdf/1902.08318).
#ifdef USE_AVX2
  // Use x86 PCLMUL (carryless multiply) on the lower 64-bit lanes.
  __m128i all_ones_vec = _mm_set_epi64x(0, (int64_t)ALL_ONES_MASK);
  __m128i quote_bits_vec = _mm_set_epi64x(0, (int64_t)quote_bits);
  __m128i prefix_xor_vec = _mm_clmulepi64_si128(all_ones_vec, quote_bits_vec, 0);
  uint64_t quote_mask = (uint64_t)_mm_cvtsi128_si64(prefix_xor_vec);
#else // USE_NEON
  // Use ARM PMULL (polynomial/carryless multiply).
  // Requires ARM crypto extensions (compile: __ARM_FEATURE_AES, runtime: pmull flag).
  uint64_t quote_mask = vmull_p64(ALL_ONES_MASK, quote_bits);
#endif
  // Flip the entire mask if we entered this chunk already inside quotes.
  quote_mask ^= (*in_quote_mask);
  // Propagate the final bit (bit 63) across all 64 bits via arithmetic right
  // shift to carry the quote state into the next 64-byte chunk.
  (*in_quote_mask) = (uint64_t)((int64_t)quote_mask >> 63);

  uint64_t separator_bits = find_character_in_chunk(chunk, separator);
  uint64_t newline_bits = find_character_in_chunk(chunk, NEWLINE_CHAR);

  uint64_t unquoted_mask = ~quote_mask;
  *newline_bits_out = newline_bits & unquoted_mask;
  uint64_t delimiter_bits = (separator_bits | newline_bits) & unquoted_mask;
  return delimiter_bits;
}

SIMD_TARGET_ATTR
static uint64_t parse_chunk(uint8_t *chunk, uint8_t separator,
                            uint64_t *in_quote_mask) {
  uint64_t unused_newline_bits;
  return parse_chunk_nl(chunk, separator, in_quote_mask, &unused_newline_bits);
}
#endif

#ifdef HAS_SIMD_CSV
SIMD_TARGET_ATTR
// Appends the byte offsets of every set `1` bit in `bitmask` into `indices`,
// starting at `*write_pos`, and advances `*write_pos` by the number written.
static size_t find_one_indices(size_t chunk_offset, uint64_t bitmask,
                               size_t *indices, size_t *write_pos) {
  size_t count = 0;
  uint64_t remaining_bits = bitmask;
  while (remaining_bits != 0) {
    // `__builtin_ctzll` returns the index of the lowest set `1` bit.
    size_t bit_index = (size_t)__builtin_ctzll(remaining_bits);
    indices[(*write_pos) + count] = chunk_offset + bit_index;
    count++;
    // Clear the lowest set `1` bit (x & (x - 1)).
    remaining_bits &= remaining_bits - 1;
  }
  *write_pos += count;
  return count;
}
#endif

#ifdef HAS_SIMD_CSV
SIMD_TARGET_ATTR
static size_t get_delimiter_indices_simd(uint8_t *buf, size_t len, uint8_t separator,
                                         size_t *indices, int *status) {
  // The input buffer is padded with 64 trailing zero bytes; scan only the
  // unpadded region in 64-byte chunks.
  size_t unpadded_len = len < 64 ? 0 : len - 64;
  uint64_t in_quote_mask = ALL_ZEROS_MASK;
  size_t write_pos = 0;
  for (size_t offset = 0; offset < unpadded_len; offset += 64) {
    uint8_t *chunk = buf + offset;
    uint64_t delimiter_bits = parse_chunk(chunk, separator, &in_quote_mask);
    find_one_indices(offset, delimiter_bits, indices, &write_pos);
  }
  // If the final chunk ends inside a quoted region, the file is
  // malformed: an opening `"` was never closed.  The PCLMUL XOR chain
  // leaves in_quote_mask set whenever the running parity is odd at EOF.
  if (in_quote_mask != ALL_ZEROS_MASK && status != NULL) {
    *status = GDI_UNCLOSED_QUOTE;
  }
  return write_pos;
}

SIMD_TARGET_ATTR
static size_t count_delimiters_chunk_simd(const uint8_t *buf, size_t base, size_t len,
                                          uint8_t separator, int start_in_quote,
                                          size_t *newline_count) {
  uint64_t in_quote_mask = start_in_quote ? ALL_ONES_MASK : ALL_ZEROS_MASK;
  size_t delimiter_count = 0;
  size_t newlines_seen = 0;
  for (size_t offset = 0; offset + 64 <= len; offset += 64) {
    uint64_t newline_bits;
    uint64_t delimiter_bits = parse_chunk_nl((uint8_t *)buf + base + offset, separator,
                                             &in_quote_mask, &newline_bits);
    // `__builtin_popcountll` counts how many `1` bits are set in the 64-bit mask.
    delimiter_count += (size_t)__builtin_popcountll(delimiter_bits);
    newlines_seen += (size_t)__builtin_popcountll(newline_bits);
  }
  *newline_count = newlines_seen;
  return delimiter_count;
}

SIMD_TARGET_ATTR
static size_t emit_delimiter_indices_chunk_simd(const uint8_t *buf, size_t base,
                                                size_t len, uint8_t separator,
                                                int start_in_quote, size_t ordinal_base,
                                                size_t *indices, size_t *rowends,
                                                size_t *rowend_count) {
  uint64_t in_quote_mask = start_in_quote ? ALL_ONES_MASK : ALL_ZEROS_MASK;
  size_t delim_pos = 0;
  size_t rowend_pos = 0;
  for (size_t offset = 0; offset + 64 <= len; offset += 64) {
    uint64_t newline_bits;
    uint64_t delimiter_bits = parse_chunk_nl((uint8_t *)buf + base + offset, separator,
                                             &in_quote_mask, &newline_bits);
    while (delimiter_bits != 0) {
      size_t bit_index = (size_t)__builtin_ctzll(delimiter_bits);
      indices[delim_pos] = base + offset + bit_index;
      // Record this delimiter's global ordinal if it is an unquoted newline.
      if ((newline_bits >> bit_index) & 1ULL) {
        rowends[rowend_pos++] = ordinal_base + delim_pos;
      }
      delim_pos++;
      // Clear the lowest set `1` bit.
      delimiter_bits &= delimiter_bits - 1;
    }
  }
  *rowend_count = rowend_pos;
  return delim_pos;
}

SIMD_TARGET_ATTR
static size_t scan_single_chunk_simd_impl(const uint8_t *buf, size_t len,
                                          uint8_t separator, size_t *indices,
                                          size_t indices_cap, size_t *rowends,
                                          size_t rowends_cap, size_t *rowend_count,
                                          int *end_in_quote, int *is_uniform,
                                          size_t *uniform_stride) {
  uint64_t in_quote_mask = ALL_ZEROS_MASK;
  size_t delim_pos = 0;
  size_t rowend_pos = 0;
  size_t row_start_delim = 0;
  size_t expected_fields = 0;
  int all_rows_uniform = 1;
  for (size_t offset = 0; offset + 64 <= len; offset += 64) {
    uint64_t newline_bits;
    uint64_t delimiter_bits = parse_chunk_nl((uint8_t *)buf + offset, separator,
                                             &in_quote_mask, &newline_bits);
    // Fast-path bounds check: a 64-byte chunk can emit at most 64 delimiters.
    // Only pay for exact popcounts when close to either output buffer's capacity.
    if (__builtin_expect(delim_pos + 64 > indices_cap || rowend_pos + 64 > rowends_cap, 0)) {
      size_t chunk_delims = (size_t)__builtin_popcountll(delimiter_bits);
      size_t chunk_newlines = (size_t)__builtin_popcountll(newline_bits);
      if (delim_pos + chunk_delims > indices_cap || rowend_pos + chunk_newlines > rowends_cap) {
        return GDI_BUFFER_OVERFLOW;
      }
    }
    while (delimiter_bits != 0) {
      size_t bit_index = (size_t)__builtin_ctzll(delimiter_bits);
      indices[delim_pos] = offset + bit_index;
      if ((newline_bits >> bit_index) & 1ULL) {
        rowends[rowend_pos++] = delim_pos;
        size_t row_fields = delim_pos - row_start_delim + 1;
        if (expected_fields == 0) {
          expected_fields = row_fields;
        } else if (row_fields != expected_fields) {
          all_rows_uniform = 0;
        }
        row_start_delim = delim_pos + 1;
      }
      delim_pos++;
      delimiter_bits &= delimiter_bits - 1;
    }
  }
  *rowend_count = rowend_pos;
  *end_in_quote = (in_quote_mask != ALL_ZEROS_MASK) ? 1 : 0;
  *is_uniform = all_rows_uniform;
  *uniform_stride = expected_fields;
  return delim_pos;
}

SIMD_TARGET_ATTR
static size_t scan_single_chunk_simd_u32_impl(const uint8_t *buf, size_t len,
                                              uint8_t separator, uint32_t *indices,
                                              size_t indices_cap, size_t *row_count,
                                              int *end_in_quote,
                                              size_t *uniform_stride) {
  uint64_t in_quote_mask = ALL_ZEROS_MASK;
  size_t delim_pos = 0;
  size_t rows_seen = 0;
  size_t row_start_delim = 0;
  size_t expected_fields = 0;
  for (size_t offset = 0; offset + 64 <= len; offset += 64) {
    uint64_t newline_bits;
    uint64_t delimiter_bits = parse_chunk_nl((uint8_t *)buf + offset, separator,
                                             &in_quote_mask, &newline_bits);
    // Fast-path bounds check before computing exact popcount.
    if (__builtin_expect(delim_pos + 64 > indices_cap, 0)) {
      size_t chunk_delims = (size_t)__builtin_popcountll(delimiter_bits);
      if (delim_pos + chunk_delims > indices_cap) {
        return GDI_BUFFER_OVERFLOW;
      }
    }
    while (delimiter_bits != 0) {
      size_t bit_index = (size_t)__builtin_ctzll(delimiter_bits);
      indices[delim_pos] = (uint32_t)(offset + bit_index);
      if ((newline_bits >> bit_index) & 1ULL) {
        rows_seen++;
        size_t row_fields = delim_pos - row_start_delim + 1;
        if (expected_fields == 0) {
          expected_fields = row_fields;
        } else if (__builtin_expect(row_fields != expected_fields, 0)) {
          return GDI_NON_UNIFORM;
        }
        row_start_delim = delim_pos + 1;
      }
      delim_pos++;
      delimiter_bits &= delimiter_bits - 1;
    }
  }
  *row_count = rows_seen;
  *end_in_quote = (in_quote_mask != ALL_ZEROS_MASK) ? 1 : 0;
  *uniform_stride = expected_fields;
  return delim_pos;
}
#endif

size_t get_delimiter_indices(uint8_t *buf, size_t len, uint8_t separator,
                             size_t *indices, int *status) {
  if (status != NULL) { *status = GDI_OK; }
#ifdef HAS_SIMD_CSV
#ifdef USE_RUNTIME_AVX2_DISPATCH
  if (!cpu_has_avx2_pclmul()) {
    return GDI_SIMD_UNAVAILABLE;
  }
#endif
  return get_delimiter_indices_simd(buf, len, separator, indices, status);
#else
  // SIMD not available or carryless multiplication not supported.
  // Signal fallback to Haskell implementation.
  (void)buf; (void)len; (void)separator; (void)indices;
  return GDI_SIMD_UNAVAILABLE;
#endif
}

// Chunked entry points for the parallel scan (Round-2 WS-E2).  A worker
// owns a 64-byte-aligned byte range [base, base+len) of the file; the
// caller supplies the quote parity at `base` (from a prefix-xor of
// per-range quote counts, which is exact because every quote byte
// toggles the PCLMUL parity chain).

// Pass 1: exact delimiter / row-end counts for one range, so the flat
// output arrays can be right-sized and each worker gets an exact write
// offset.  `len` must be a multiple of 64.
size_t count_delimiters_chunk(const uint8_t *buf, size_t base, size_t len,
                              uint8_t separator, int start_in_quote,
                              size_t *newline_count) {
#ifdef HAS_SIMD_CSV
#ifdef USE_RUNTIME_AVX2_DISPATCH
  if (!cpu_has_avx2_pclmul()) {
    return GDI_SIMD_UNAVAILABLE;
  }
#endif
  return count_delimiters_chunk_simd(buf, base, len, separator, start_in_quote, newline_count);
#else
  (void)buf; (void)base; (void)len; (void)separator; (void)start_in_quote;
  (void)newline_count;
  return GDI_SIMD_UNAVAILABLE;
#endif
}

// Pass 2: emit absolute delimiter byte positions into `indices` and, for
// every unquoted newline, its delimiter ordinal (`ordinal_base` + local
// position) into `rowends` -- the exact shape Haskell's classifyRowEnds
// used to recompute by re-reading one file byte per delimiter.
size_t emit_delimiter_indices_chunk(const uint8_t *buf, size_t base,
                                    size_t len, uint8_t separator,
                                    int start_in_quote, size_t ordinal_base,
                                    size_t *indices, size_t *rowends,
                                    size_t *rowend_count) {
#ifdef HAS_SIMD_CSV
#ifdef USE_RUNTIME_AVX2_DISPATCH
  if (!cpu_has_avx2_pclmul()) {
    return GDI_SIMD_UNAVAILABLE;
  }
#endif
  return emit_delimiter_indices_chunk_simd(buf, base, len, separator, start_in_quote,
                                           ordinal_base, indices, rowends, rowend_count);
#else
  (void)buf; (void)base; (void)len; (void)separator; (void)start_in_quote;
  (void)ordinal_base; (void)indices; (void)rowends; (void)rowend_count;
  return GDI_SIMD_UNAVAILABLE;
#endif
}

size_t scan_single_chunk_simd(const uint8_t *buf, size_t len,
                              uint8_t separator, size_t *indices,
                              size_t indices_cap, size_t *rowends,
                              size_t rowends_cap, size_t *rowend_count,
                              int *end_in_quote, int *is_uniform,
                              size_t *uniform_stride) {
#ifdef HAS_SIMD_CSV
#ifdef USE_RUNTIME_AVX2_DISPATCH
  if (!cpu_has_avx2_pclmul()) {
    return GDI_SIMD_UNAVAILABLE;
  }
#endif
  return scan_single_chunk_simd_impl(buf, len, separator, indices, indices_cap,
                                     rowends, rowends_cap, rowend_count,
                                     end_in_quote, is_uniform, uniform_stride);
#else
  (void)buf; (void)len; (void)separator; (void)indices; (void)indices_cap;
  (void)rowends; (void)rowends_cap; (void)rowend_count; (void)end_in_quote;
  (void)is_uniform; (void)uniform_stride;
  return GDI_SIMD_UNAVAILABLE;
#endif
}

size_t scan_single_chunk_simd_u32(const uint8_t *buf, size_t len,
                                  uint8_t separator, uint32_t *indices,
                                  size_t indices_cap, size_t *row_count,
                                  int *end_in_quote, size_t *uniform_stride) {
#ifdef HAS_SIMD_CSV
#ifdef USE_RUNTIME_AVX2_DISPATCH
  if (!cpu_has_avx2_pclmul()) {
    return GDI_SIMD_UNAVAILABLE;
  }
#endif
  return scan_single_chunk_simd_u32_impl(buf, len, separator, indices, indices_cap,
                                         row_count, end_in_quote, uniform_stride);
#else
  (void)buf; (void)len; (void)separator; (void)indices; (void)indices_cap;
  (void)row_count; (void)end_in_quote; (void)uniform_stride;
  return GDI_SIMD_UNAVAILABLE;
#endif
}

// Exact powers of 10 representable in IEEE-754 double (10^0 .. 10^15).
static const double POW10_EXACT[16] = {
  1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
  1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15
};

// Computes the half-open byte range [*out_start, *out_end) for cell (row, col)
// using a uniform-stride delimiter table, stripping a trailing '\r' if present.
// Returns 1 if the cell is non-empty, 0 otherwise.
static inline int cell_span_u32(const uint8_t *buf, size_t content_len,
                                const uint32_t *delims, size_t stride,
                                size_t row, size_t col,
                                size_t *out_start, size_t *out_end) {
  size_t delim_idx = row * stride + col;
  size_t end = (size_t)delims[delim_idx];
  if (__builtin_expect(end > content_len, 0)) end = content_len;
  size_t start = (delim_idx == 0) ? 0 : ((size_t)delims[delim_idx - 1] + 1);
  if (end > start && buf[end - 1] == '\r') end--;
  *out_start = start;
  *out_end = end;
  return start < end;
}

// Consumes an optional leading '-' or '+' at *cursor and sets *is_negative.
// Returns 1 if at least one byte remains after the sign, 0 if the cell ended.
static inline int consume_sign(const uint8_t *buf, size_t *cursor, size_t end,
                               int *is_negative) {
  uint8_t first_byte = buf[*cursor];
  *is_negative = (first_byte == '-');
  if (first_byte == '-' || __builtin_expect(first_byte == '+', 0)) {
    (*cursor)++;
    return *cursor < end;
  }
  return 1;
}

// Strips a matching pair of outer quotes if the cell is quoted and contains no
// escaped/embedded quotes. Returns 0 if the span needs full unescaping (so the
// caller falls back to Haskell), 1 otherwise.
static inline int unquote_plain_span(const uint8_t *buf,
                                     size_t *start, size_t *end) {
  size_t span_start = *start;
  size_t span_end = *end;
  if (__builtin_expect(buf[span_start] == QUOTE_CHAR &&
                       span_end - span_start >= 2 &&
                       buf[span_end - 1] == QUOTE_CHAR, 0)) {
    span_start++;
    span_end--;
    if (__builtin_expect(span_start >= span_end ||
                         memchr(buf + span_start, QUOTE_CHAR,
                                span_end - span_start) != NULL, 0)) {
      return 0;
    }
    *start = span_start;
    *end = span_end;
  }
  return 1;
}

// Fast-path decimal double parser for a single column. Returns the number of
// consecutive rows successfully parsed from `row_off`; if a cell has scientific
// notation, >15 digits, or non-numeric text, it stops early so Haskell handles
// the remainder.
size_t parse_double_col_u32(const uint8_t *buf, size_t content_len,
                            const uint32_t *delims, size_t stride,
                            size_t row_off, size_t num_rows, size_t col,
                            double *out) {
  for (size_t row = 0; row < num_rows; row++) {
    size_t cursor, end;
    int is_negative;
    if (__builtin_expect(!cell_span_u32(buf, content_len, delims, stride,
                                        row_off + row, col, &cursor, &end), 0)) {
      return row;
    }
    if (__builtin_expect(!consume_sign(buf, &cursor, end, &is_negative), 0)) {
      return row;
    }

    uint64_t mantissa = 0;
    size_t total_digits = 0;
    while (cursor < end) {
      // Unsigned subtraction wraps bytes < '0' to > 9, testing '0'..'9' in one check.
      uint8_t digit = (uint8_t)(buf[cursor] - '0');
      if (digit > 9) break;
      mantissa = mantissa * 10 + digit;
      total_digits++;
      cursor++;
    }

    size_t frac_digits = 0;
    if (cursor < end && buf[cursor] == '.') {
      cursor++;
      while (cursor < end) {
        uint8_t digit = (uint8_t)(buf[cursor] - '0');
        if (digit > 9) break;
        mantissa = mantissa * 10 + digit;
        total_digits++;
        frac_digits++;
        cursor++;
      }
    }

    // Limit to 15 total/fractional digits so both mantissa and POW10_EXACT
    // stay exact in IEEE-754 double precision.
    if (__builtin_expect(cursor != end || total_digits == 0 ||
                         total_digits > 15 || frac_digits > 15, 0)) {
      return row;
    }
    double value = (frac_digits == 0)
                     ? (double)mantissa
                     : ((double)mantissa / POW10_EXACT[frac_digits]);
    out[row] = is_negative ? -value : value;
  }
  return num_rows;
}

// Fast-path 64-bit integer parser for a single column. Stops and returns the
// row index on the first cell that fails validation (empty, >18 digits, or
// non-digit bytes).
size_t parse_int_col_u32(const uint8_t *buf, size_t content_len,
                         const uint32_t *delims, size_t stride,
                         size_t row_off, size_t num_rows, size_t col,
                         int64_t *out) {
  for (size_t row = 0; row < num_rows; row++) {
    size_t cursor, end;
    int is_negative;
    if (__builtin_expect(!cell_span_u32(buf, content_len, delims, stride,
                                        row_off + row, col, &cursor, &end), 0)) {
      return row;
    }
    if (__builtin_expect(!consume_sign(buf, &cursor, end, &is_negative), 0)) {
      return row;
    }
    // 18 digits always fit in signed int64_t without per-digit overflow checks.
    if (__builtin_expect(end - cursor == 0 || end - cursor > 18, 0)) {
      return row;
    }

    int64_t value = 0;
    for (; cursor < end; cursor++) {
      uint8_t digit = (uint8_t)(buf[cursor] - '0');
      if (__builtin_expect(digit > 9, 0)) return row;
      value = value * 10 + (int64_t)digit;
    }
    out[row] = is_negative ? -value : value;
  }
  return num_rows;
}

// Copies plain (unquoted or simple-quoted) UTF-8 cell bytes for a single column
// into a packed byte buffer `out_bytes` and records cumulative end offsets in
// `out_offs`. Stops early on empty cells, escaped quotes, or buffer overflow.
static inline int is_canonical_missing(const uint8_t *p, size_t len) {
  if (len == 0) return 1;
  uint8_t c0 = p[0];
  if (__builtin_expect(c0 != 'N' && c0 != 'n' && c0 != ' ', 1)) return 0;
  switch (len) {
    case 1: return c0 == ' ';
    case 2: return c0 == 'N' && p[1] == 'A';
    case 3:
      return (memcmp(p, "NaN", 3) == 0 || memcmp(p, "NAN", 3) == 0 ||
              memcmp(p, "nan", 3) == 0 || memcmp(p, "N/A", 3) == 0);
    case 4:
      return (memcmp(p, "NULL", 4) == 0 || memcmp(p, "null", 4) == 0);
    case 7:
      return memcmp(p, "Nothing", 7) == 0;
    default: return 0;
  }
}

size_t extract_text_col_u32(const uint8_t *buf, size_t content_len,
                            const uint32_t *delims, size_t stride,
                            size_t row_off, size_t num_rows, size_t col,
                            uint8_t *out_bytes, size_t byte_cap,
                            int32_t *out_offs, size_t *out_pos) {
  size_t write_pos = *out_pos;
  for (size_t row = 0; row < num_rows; row++) {
    size_t start, end;
    if (__builtin_expect(!cell_span_u32(buf, content_len, delims, stride,
                                        row_off + row, col, &start, &end), 0) ||
        __builtin_expect(!unquote_plain_span(buf, &start, &end), 0)) {
      *out_pos = write_pos;
      return row;
    }
    size_t cell_len = end - start;
    if (__builtin_expect(is_canonical_missing(buf + start, cell_len), 0) ||
        __builtin_expect(write_pos + cell_len > byte_cap, 0)) {
      *out_pos = write_pos;
      return row;
    }
    memcpy(out_bytes + write_pos, buf + start, cell_len);
    write_pos += cell_len;
    out_offs[row + 1] = (int32_t)write_pos;
  }
  *out_pos = write_pos;
  return num_rows;
}
