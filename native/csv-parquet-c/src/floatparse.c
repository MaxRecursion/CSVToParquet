/*
 * Exact decimal-to-binary conversion: the nearest double (or float), ties to even, for any decimal input.
 *
 * Fast path (Clinger): an integer mantissa that a double holds exactly, scaled by an exact power of ten in one IEEE
 * operation, is correctly rounded. Everything else starts from a close candidate computed in double arithmetic and is
 * corrected by comparing the decimal value exactly, with big integers, against the midpoints between neighbouring
 * binary values. Keeping 768 significant digits is enough for an exact decision: no midpoint between two doubles has
 * more significant digits than that, so any dropped digits can only break an exact tie (the `truncated` flag).
 */
#include <float.h>
#include <math.h>

#include "cp.h"

#define BN_WORDS 200 /* 6400 bits; the largest operand here is under 5000 bits */

typedef struct bn {
    uint32_t w[BN_WORDS];
    int n; /* used words, no leading zero words */
} bn;

static void bn_set_u64(bn *a, uint64_t v) {
    a->n = 0;
    while (v) {
        a->w[a->n++] = (uint32_t)v;
        v >>= 32;
    }
}

static int bn_mul_small(bn *a, uint32_t m) {
    uint64_t carry = 0;
    for (int i = 0; i < a->n; i++) {
        uint64_t t = (uint64_t)a->w[i] * m + carry;
        a->w[i] = (uint32_t)t;
        carry = t >> 32;
    }
    if (carry) {
        if (a->n == BN_WORDS) return -1;
        a->w[a->n++] = (uint32_t)carry;
    }
    return 0;
}

static int bn_add_small(bn *a, uint32_t v) {
    uint64_t carry = v;
    for (int i = 0; i < a->n && carry; i++) {
        uint64_t t = (uint64_t)a->w[i] + carry;
        a->w[i] = (uint32_t)t;
        carry = t >> 32;
    }
    if (carry) {
        if (a->n == BN_WORDS) return -1;
        a->w[a->n++] = (uint32_t)carry;
    }
    return 0;
}

static int bn_mul_pow5(bn *a, uint32_t e) {
    static const uint32_t small[13] = {1, 5, 25, 125, 625, 3125, 15625, 78125, 390625, 1953125, 9765625, 48828125,
                                       244140625};
    while (e >= 13) {
        if (bn_mul_small(a, 1220703125u)) return -1; /* 5^13 */
        e -= 13;
    }
    return e ? bn_mul_small(a, small[e]) : 0;
}

/* out = a * m for a 64-bit m */
static int bn_mul_u64(bn *out, const bn *a, uint64_t m) {
    uint32_t lo = (uint32_t)m, hi = (uint32_t)(m >> 32);
    int n = a->n;
    if (n + 2 > BN_WORDS) return -1;
    memset(out->w, 0, (size_t)(n + 2) * sizeof(uint32_t));
    for (int part = 0; part < 2; part++) {
        uint32_t f = part ? hi : lo;
        if (!f) continue;
        uint64_t carry = 0;
        for (int i = 0; i < n; i++) {
            uint64_t t = (uint64_t)a->w[i] * f + out->w[i + part] + carry;
            out->w[i + part] = (uint32_t)t;
            carry = t >> 32;
        }
        int k = n + part;
        while (carry) {
            uint64_t t = (uint64_t)out->w[k] + carry;
            out->w[k] = (uint32_t)t;
            carry = t >> 32;
            k++;
        }
    }
    out->n = n + 2;
    while (out->n > 0 && out->w[out->n - 1] == 0) out->n--;
    return 0;
}

static int bn_shl(bn *a, int64_t bits) {
    if (a->n == 0 || bits == 0) return 0;
    if (bits < 0 || bits > (int64_t)BN_WORDS * 32) return -1;
    int words = (int)(bits / 32), rem = (int)(bits % 32);
    int n = a->n + words + (rem ? 1 : 0);
    if (n > BN_WORDS) return -1;
    if (rem) {
        a->w[n - 1] = 0;
        for (int i = a->n - 1; i >= 0; i--) {
            a->w[i + words + 1] |= a->w[i] >> (32 - rem);
            a->w[i + words] = a->w[i] << rem;
        }
    } else {
        for (int i = a->n - 1; i >= 0; i--) a->w[i + words] = a->w[i];
    }
    for (int i = 0; i < words; i++) a->w[i] = 0;
    a->n = n;
    while (a->n > 0 && a->w[a->n - 1] == 0) a->n--;
    return 0;
}

static int bn_cmp(const bn *a, const bn *b) {
    if (a->n != b->n) return a->n < b->n ? -1 : 1;
    for (int i = a->n - 1; i >= 0; i--) {
        if (a->w[i] != b->w[i]) return a->w[i] < b->w[i] ? -1 : 1;
    }
    return 0;
}

static int bn_from_digits(bn *a, const char *d, int n) {
    a->n = 0;
    int i = 0;
    while (i < n) {
        int take = n - i < 9 ? n - i : 9;
        uint32_t chunk = 0, scale = 1;
        for (int k = 0; k < take; k++) {
            chunk = chunk * 10 + (uint32_t)(d[i + k] - '0');
            scale *= 10;
        }
        if (bn_mul_small(a, scale) || bn_add_small(a, chunk)) return -1;
        i += take;
    }
    return 0;
}

typedef struct value {
    bn d;        /* the decimal digits as an integer */
    bn scaled;   /* d * 5^e10 when e10 >= 0 */
    bn pow5;     /* 5^-e10 when e10 < 0 */
    int64_t e10;
    int truncated;
} value;

static int init_value(value *v, const char *digits, int n, int64_t exp, int truncated) {
    v->e10 = exp;
    v->truncated = truncated;
    if (bn_from_digits(&v->d, digits, n)) return -1;
    if (exp >= 0) {
        v->scaled = v->d;
        return bn_mul_pow5(&v->scaled, (uint32_t)exp);
    }
    bn_set_u64(&v->pow5, 1);
    return bn_mul_pow5(&v->pow5, (uint32_t)-exp);
}

/* Compares the decimal value with h_mant * 2^h_exp. Returns -1, 0, 1, or -2 on bignum overflow. */
static int compare(const value *v, uint64_t h_mant, int64_t h_exp) {
    bn left, right;
    if (v->e10 >= 0) {
        left = v->scaled;
        bn_set_u64(&right, h_mant);
    } else {
        left = v->d;
        if (bn_mul_u64(&right, &v->pow5, h_mant)) return -2;
    }
    /* left * 2^e10 versus right * 2^h_exp */
    int64_t shift = v->e10 - h_exp;
    if (shift >= 0) {
        if (bn_shl(&left, shift)) return -2;
    } else {
        if (bn_shl(&right, -shift)) return -2;
    }
    int c = bn_cmp(&left, &right);
    if (c == 0 && v->truncated) c = 1;
    return c;
}

static const double P10[23] = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
                               1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
static const float P10F[11] = {1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f, 1e8f, 1e9f, 1e10f};

int cp_decimal_to_binary(const char *digits, int ndigits, int64_t exp10, int truncated, int mantissa_bits,
                         double *out) {
    const int p = mantissa_bits == 24 ? 24 : 53;
    const int64_t emin = p == 53 ? -1074 : -149;
    const int64_t kmax = p == 53 ? 971 : 104;
    const int64_t max_dec = p == 53 ? 309 : 39;
    const int64_t min_dec = p == 53 ? -324 : -46;
    if (ndigits <= 0) {
        *out = 0.0;
        return 0;
    }
    /* 10^(ndigits-1+exp10) <= value < 10^(ndigits+exp10) */
    if (ndigits - 1 + exp10 >= max_dec) return -1;
    if (ndigits + exp10 <= min_dec) {
        *out = 0.0; /* below half the smallest subnormal */
        return 0;
    }

    int kept = ndigits < 19 ? ndigits : 19;
    uint64_t m = 0;
    for (int i = 0; i < kept; i++) m = m * 10 + (uint64_t)(digits[i] - '0');
    int64_t e = exp10 + (ndigits - kept);

    /* Clinger's fast path: exact mantissa, exact power of ten, one rounding. */
    if (!truncated && kept == ndigits) {
        if (p == 53 && m <= (1ull << 53)) {
            if (e >= 0 && e <= 22) {
                *out = (double)m * P10[e];
                return 0;
            }
            if (e < 0 && e >= -22) {
                *out = (double)m / P10[-e];
                return 0;
            }
            if (e > 22 && e <= 22 + 15) {
                uint64_t mm = m;
                int64_t k = e - 22, ok = 1;
                for (int64_t i = 0; i < k && ok; i++) {
                    if (mm > (1ull << 53) / 10) ok = 0;
                    else mm *= 10;
                }
                if (ok) {
                    *out = (double)mm * 1e22;
                    return 0;
                }
            }
        }
        if (p == 24 && m <= (1ull << 24) && e >= -10 && e <= 10) {
            float f = (float)m;
            f = e >= 0 ? f * P10F[e] : f / P10F[-e];
            *out = (double)f;
            return 0;
        }
    }

    /* Candidate within a few ulps. */
    double x = (double)m;
    while (e > 22) {
        x *= 1e22;
        e -= 22;
    }
    if (e > 0) x *= P10[e];
    while (e < -22) {
        x /= 1e22;
        e += 22;
    }
    if (e < 0) x /= P10[-e];

    const uint64_t half = 1ull << (p - 1), full = 1ull << p;
    uint64_t mant;
    int64_t k;
    if (x == 0.0) {
        mant = 0;
        k = emin;
    } else if (isinf(x)) {
        mant = full - 1;
        k = kmax;
    } else {
        int e2;
        double f = frexp(x, &e2);
        k = (int64_t)e2 - p;
        if (k < emin) {
            mant = (uint64_t)llround(ldexp(x, (int)-emin));
            k = emin;
        } else {
            mant = (uint64_t)llround(ldexp(f, p));
            if (mant >= full) {
                mant >>= 1;
                k++;
            }
        }
        if (k > kmax) {
            mant = full - 1;
            k = kmax;
        }
    }

    value *v = (value *)malloc(sizeof(value));
    if (v == NULL) return -2;
    if (init_value(v, digits, ndigits, exp10, truncated)) {
        free(v);
        return -2;
    }

    int result = -2;
    for (int iter = 0; iter < 512; iter++) {
        /* round up when the value is above the midpoint to the next binary value (ties to even) */
        int c = compare(v, 2 * mant + 1, k - 1);
        if (c == -2) break;
        if (c > 0 || (c == 0 && (mant & 1))) {
            mant++;
            if (mant == full) {
                mant = half;
                k++;
                if (k > kmax) {
                    result = -1; /* overflow */
                    break;
                }
            }
            continue;
        }
        if (mant == 0) {
            result = 0;
            break;
        }
        int boundary = mant == half && k > emin; /* the gap below is half the gap above */
        c = boundary ? compare(v, 4 * mant - 1, k - 2) : compare(v, 2 * mant - 1, k - 1);
        if (c == -2) break;
        if (c < 0 || (c == 0 && (mant & 1))) {
            if (boundary) {
                mant = full - 1;
                k--;
            } else {
                mant--;
            }
            continue;
        }
        result = 0;
        break;
    }
    free(v);
    if (result == 0) *out = ldexp((double)mant, (int)k);
    return result;
}

/* Compare an unsigned decimal literal and a positive finite IEEE value without rounding either. */
static int compare_binary(const char *digits, int n, int64_t exp, double d) {
    int e2;
    uint64_t mantissa = (uint64_t)ldexp(frexp(d, &e2), 53);
    value v;
    if (init_value(&v, digits, n, exp, 0)) return -2;
    return compare(&v, mantissa, e2 - 53);
}

/* Decimal candidates use at most 18 digits, including a midpoint's extra digit. */
static int digits_of(uint64_t coefficient, char buf[20]) {
    int n = 0;
    do {
        buf[n++] = (char)('0' + coefficient % 10);
        coefficient /= 10;
    } while (coefficient);
    for (int i = 0; i < n / 2; i++) {
        char tmp = buf[i];
        buf[i] = buf[n - 1 - i];
        buf[n - 1 - i] = tmp;
    }
    return n;
}

static int rounds_to(uint64_t coefficient, int64_t exp, int bits, double d) {
    char buf[20];
    int n = digits_of(coefficient, buf);
    double parsed;
    return cp_decimal_to_binary(buf, n, exp, 0, bits, &parsed) == 0 && parsed == d;
}

/* Accept an exact binary value or its shortest decimal spelling (closest, ties to even).
   Integer comparisons here are independent of the host's locale and printf implementation. */
int cp_binary_preserves_decimal(const char *digits, int n, int64_t exp, int truncated, int bits, double d) {
    if (truncated) return 0;
    if (n == 0 || d == 0) return n == 0 && d == 0;
    if (n <= (bits == 53 ? 15 : 6) && d >= (bits == 53 ? DBL_MIN : FLT_MIN)) return 1;
    int cmp = compare_binary(digits, n, exp, d);
    if (cmp == 0) return 1;
    if (cmp == -2 || n > (bits == 53 ? 17 : 9)) return 0;
    uint64_t m = 0;
    for (int i = 0; i < n; i++) m = 10 * m + (unsigned)(digits[i] - '0');
    /* Any shorter spelling is also representable on the next coarser decimal grid. */
    if (n > 1 && (rounds_to(m / 10, exp + 1, bits, d) || rounds_to(m / 10 + 1, exp + 1, bits, d))) return 0;
    /* Only the neighbor toward the binary value can be closer. Immediately below a power of
       ten the one-digit grid is finer (the preceding candidate below 1eN is 9e(N-1)). */
    if (cmp > 0 && m == 1) {
        m = 10;
        exp--;
    }
    uint64_t neighbor = cmp > 0 ? m - 1 : m + 1;
    if (!rounds_to(neighbor, exp, bits, d)) return 1;
    char midpoint[20];
    int len = digits_of(5 * (m + neighbor), midpoint);
    int side = compare_binary(midpoint, len, exp - 1, d);
    return side != -2 && (side == 0 ? (m & 1) == 0 : side == -cmp);
}
