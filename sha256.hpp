// sha256.hpp — FIPS 180-4 SHA-256, dependency-free.
//
// events.json must carry trace_sha256, computed over the written trace.parquet. simulate.py
// hashes the file in 1 MiB chunks after writing it, so the hash covers the bytes on disk rather
// than any in-memory representation.

#ifndef SHA256_HPP
#define SHA256_HPP

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

// x86-64 SHA extensions (SHA-NI). Compiler intrinsics only: no library, no runtime dependency.
// Only the one function below is compiled for SHA/SSE4.1; it runs only when CPUID says the CPU
// has them. Everything else (and every other CPU) uses the portable code, which gives the
// identical digest.
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
#define SHA2_HAVE_SHANI_PATH 1
#include <cpuid.h>
#include <immintrin.h>
#endif

namespace sha2 {

inline constexpr std::uint32_t kK[64] = {
    0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
    0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
    0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
    0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
    0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
    0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
    0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
    0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2};

// Testing switch: set true to force the portable path (used by the equivalence test).
inline bool g_force_portable = false;

#ifdef SHA2_HAVE_SHANI_PATH
inline bool cpu_has_shani() {
    static const bool ok = [] {
        unsigned a = 0, b = 0, c = 0, d = 0;
        if (!__get_cpuid(1, &a, &b, &c, &d)) return false;
        const bool ssse3 = (c >> 9) & 1u, sse41 = (c >> 19) & 1u;
        if (!__get_cpuid_count(7, 0, &a, &b, &c, &d)) return false;
        const bool sha = (b >> 29) & 1u;
        return ssse3 && sse41 && sha;
    }();
    return ok;
}

// Process n 64-byte blocks with SHA-NI. Standard ABEF/CDGH formulation; the message schedule is
// kept in a 4-register ring: ring[i%4] holds W[4i..4i+3] and is replaced by W[4i+16..4i+19].
__attribute__((target("sha,sse4.1,ssse3")))
inline void shani_blocks(std::uint32_t state[8], const std::uint8_t* data, std::size_t n) {
    const __m128i MASK = _mm_set_epi64x(0x0c0d0e0f08090a0bULL, 0x0405060700010203ULL);
    __m128i tmp = _mm_loadu_si128(reinterpret_cast<const __m128i*>(&state[0]));
    __m128i st1 = _mm_loadu_si128(reinterpret_cast<const __m128i*>(&state[4]));
    tmp = _mm_shuffle_epi32(tmp, 0xB1);            // CDAB
    st1 = _mm_shuffle_epi32(st1, 0x1B);            // EFGH
    __m128i st0 = _mm_alignr_epi8(tmp, st1, 8);    // ABEF
    st1 = _mm_blend_epi16(st1, tmp, 0xF0);         // CDGH

    for (; n > 0; --n, data += 64) {
        const __m128i abef_save = st0, cdgh_save = st1;
        __m128i ring[4];
        for (int j = 0; j < 4; ++j)
            ring[j] = _mm_shuffle_epi8(
                _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + 16 * j)), MASK);
        for (int i = 0; i < 16; ++i) {
            __m128i m = _mm_add_epi32(ring[i & 3],
                                      _mm_loadu_si128(reinterpret_cast<const __m128i*>(&kK[4 * i])));
            st1 = _mm_sha256rnds2_epu32(st1, st0, m);
            m = _mm_shuffle_epi32(m, 0x0E);
            st0 = _mm_sha256rnds2_epu32(st0, st1, m);
            if (i < 12) {
                const __m128i a = ring[i & 3], b = ring[(i + 1) & 3];
                const __m128i c = ring[(i + 2) & 3], d = ring[(i + 3) & 3];
                __m128i x = _mm_sha256msg1_epu32(a, b);       // W[t-16] + s0(W[t-15])
                x = _mm_add_epi32(x, _mm_alignr_epi8(d, c, 4)); // + W[t-7]
                ring[i & 3] = _mm_sha256msg2_epu32(x, d);       // + s1(W[t-2])
            }
        }
        st0 = _mm_add_epi32(st0, abef_save);
        st1 = _mm_add_epi32(st1, cdgh_save);
    }

    tmp = _mm_shuffle_epi32(st0, 0x1B);            // FEBA
    st1 = _mm_shuffle_epi32(st1, 0xB1);            // DCHG
    st0 = _mm_blend_epi16(tmp, st1, 0xF0);         // DCBA
    st1 = _mm_alignr_epi8(st1, tmp, 8);            // HGFE
    _mm_storeu_si128(reinterpret_cast<__m128i*>(&state[0]), st0);
    _mm_storeu_si128(reinterpret_cast<__m128i*>(&state[4]), st1);
}
#endif

class Sha256 {
public:
    Sha256() { reset(); }

    void reset() {
        len_ = 0;
        buf_len_ = 0;
        h_[0] = 0x6a09e667; h_[1] = 0xbb67ae85; h_[2] = 0x3c6ef372; h_[3] = 0xa54ff53a;
        h_[4] = 0x510e527f; h_[5] = 0x9b05688c; h_[6] = 0x1f83d9ab; h_[7] = 0x5be0cd19;
    }

    void update(const void* data, std::size_t n) {
        const auto* p = static_cast<const std::uint8_t*>(data);
        len_ += n;
        // Top up a partial block first.
        if (buf_len_ > 0) {
            const std::size_t take = (64 - buf_len_) < n ? (64 - buf_len_) : n;
            std::memcpy(buf_ + buf_len_, p, take);
            buf_len_ += take;
            p += take;
            n -= take;
            if (buf_len_ < 64) return;
            blocks(buf_, 1);
            buf_len_ = 0;
        }
        // Whole blocks straight from the caller's buffer (no copy).
        if (n >= 64) {
            const std::size_t nb = n / 64;
            blocks(p, nb);
            p += nb * 64;
            n -= nb * 64;
        }
        if (n > 0) {
            std::memcpy(buf_, p, n);
            buf_len_ = n;
        }
    }

    std::string hex() {
        // Pad: 0x80, zeros, then the 64-bit big-endian bit length.
        const std::uint64_t bits = len_ * 8;
        std::uint8_t pad = 0x80;
        update(&pad, 1);
        pad = 0x00;
        while (buf_len_ != 56) update(&pad, 1);
        std::uint8_t be[8];
        for (int i = 0; i < 8; ++i) be[i] = static_cast<std::uint8_t>(bits >> (56 - 8 * i));
        update(be, 8);

        static const char* kHex = "0123456789abcdef";
        std::string out;
        out.reserve(64);
        for (int i = 0; i < 8; ++i) {
            for (int b = 3; b >= 0; --b) {
                const std::uint8_t byte = static_cast<std::uint8_t>(h_[i] >> (8 * b));
                out.push_back(kHex[byte >> 4]);
                out.push_back(kHex[byte & 0x0F]);
            }
        }
        return out;
    }

private:
    static std::uint32_t rotr(std::uint32_t x, int n) { return (x >> n) | (x << (32 - n)); }

    void blocks(const std::uint8_t* p, std::size_t n) {
#ifdef SHA2_HAVE_SHANI_PATH
        if (!g_force_portable && cpu_has_shani()) {
            shani_blocks(h_, p, n);
            return;
        }
#endif
        for (; n > 0; --n, p += 64) block(p);
    }

    // Portable FIPS 180-4 compression function (the original code).
    void block(const std::uint8_t* p) {
        const std::uint32_t* k = kK;
        std::uint32_t w[64];
        for (int i = 0; i < 16; ++i) {
            w[i] = (static_cast<std::uint32_t>(p[4 * i]) << 24) |
                   (static_cast<std::uint32_t>(p[4 * i + 1]) << 16) |
                   (static_cast<std::uint32_t>(p[4 * i + 2]) << 8) |
                   static_cast<std::uint32_t>(p[4 * i + 3]);
        }
        for (int i = 16; i < 64; ++i) {
            const std::uint32_t s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
            const std::uint32_t s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16] + s0 + w[i - 7] + s1;
        }
        std::uint32_t a = h_[0], b = h_[1], c = h_[2], d = h_[3];
        std::uint32_t e = h_[4], f = h_[5], g = h_[6], hh = h_[7];
        for (int i = 0; i < 64; ++i) {
            const std::uint32_t S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
            const std::uint32_t ch = (e & f) ^ (~e & g);
            const std::uint32_t t1 = hh + S1 + ch + k[i] + w[i];
            const std::uint32_t S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
            const std::uint32_t mj = (a & b) ^ (a & c) ^ (b & c);
            const std::uint32_t t2 = S0 + mj;
            hh = g; g = f; f = e; e = d + t1;
            d = c; c = b; b = a; a = t1 + t2;
        }
        h_[0] += a; h_[1] += b; h_[2] += c; h_[3] += d;
        h_[4] += e; h_[5] += f; h_[6] += g; h_[7] += hh;
    }

    std::uint32_t h_[8];
    std::uint8_t buf_[64];
    std::size_t buf_len_ = 0;
    std::uint64_t len_ = 0;
};

// Hash a file in 1 MiB chunks, matching simulate.py::_sha256.
inline std::string file_hex(const std::string& path) {
    std::FILE* f = std::fopen(path.c_str(), "rb");
    if (!f) return "";
    Sha256 h;
    std::vector<std::uint8_t> chunk(1 << 20);
    while (true) {
        const std::size_t n = std::fread(chunk.data(), 1, chunk.size(), f);
        if (n == 0) break;
        h.update(chunk.data(), n);
    }
    std::fclose(f);
    return h.hex();
}

}  // namespace sha2

#endif  // SHA256_HPP
