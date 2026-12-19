// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// Regression test: parse_size/parse_time must reject negative, overflowing
// and suffix-only values instead of wrapping to small sizes with ok=true.

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <stdint.h>

#include "str_util.h"

static void check_size(const char *str, bool expect_ok, uint64_t expect_val)
{
    bool ok = !expect_ok;
    uint64_t val = parse_size(str, &ok);
    if (ok != expect_ok || (expect_ok && val != expect_val))
    {
        fprintf(stderr, "parse_size(%s): ok=%d (expected %d), val=%ju (expected %ju)\n",
            str, ok, expect_ok, val, expect_val);
        abort();
    }
}

static void check_time(const char *str, bool expect_ok, uint64_t expect_val)
{
    bool ok = !expect_ok;
    uint64_t val = parse_time(str, &ok);
    if (ok != expect_ok || (expect_ok && val != expect_val))
    {
        fprintf(stderr, "parse_time(%s): ok=%d (expected %d), val=%ju (expected %ju)\n",
            str, ok, expect_ok, val, expect_val);
        abort();
    }
}

void test_str_util()
{
    // Valid sizes
    check_size("0", true, 0);
    check_size("0k", true, 0);
    check_size("4096", true, 4096);
    check_size("4k", true, 4096);
    check_size("1M", true, 1024*1024);
    check_size("1g", true, 1024ULL*1024*1024);
    check_size("18446744073709551615", true, UINT64_MAX);
    check_size("18014398509481983K", true, UINT64_MAX-1023);

    // Multiplication overflow must not wrap into a small valid value
    check_size("18014398509481988K", false, 0); // used to wrap to 4096 with ok=true
    check_size("18446744073709551615K", false, 0);
    check_size("18446744073709551616", false, 0);
    check_size("18014398509481984K", false, 0); // exactly 2^64

    // Negative values and suffix-only strings are invalid
    check_size("-4k", false, 0);
    check_size("-4096", false, 0);
    check_size("k", false, 0);
    check_size("", false, 0);
    check_size("garbage", false, 0);

    // stoull_full rejects negative and overflowing numbers instead of saturating
    assert(stoull_full("42") == 42);
    assert(stoull_full("0x10") == 16);
    assert(stoull_full("18446744073709551615") == UINT64_MAX);
    assert(stoull_full("18446744073709551616") == 0);
    assert(stoull_full("-1") == 0);
    assert(stoull_full("") == 0);

    // Valid times
    check_time("0", true, 0);
    check_time("0s", true, 0);
    check_time("30s", true, 30);
    check_time("1m", true, 60);
    check_time("1M", true, 30*86400);
    check_time("1h", true, 3600);
    check_time("1d", true, 86400);
    check_time("1y", true, 86400*365);

    // Overflow, negative and suffix-only times are invalid
    check_time("s", false, 0); // used to return 0 with ok=true
    check_time("-1s", false, 0);
    check_time("18446744073709551616s", false, 0);
    check_time("18446744073709551615y", false, 0);
    check_time("", false, 0);

    printf("test_str_util passed\n");
}

int main()
{
    test_str_util();
    return 0;
}
