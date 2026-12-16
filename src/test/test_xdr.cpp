// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)
//
// Regression tests for xdr_bytes decoding: huge lengths must not wrap the
// availability check and maxlen must be enforced.

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "nfs/proto/xdr_impl.h"
#include "nfs/proto/xdr_impl_inline.h"

struct bytes_args
{
    xdr_string_t str;
    uint32_t maxlen;
    bool rdma_chunk;
};

static int decode_bytes(XDR *xdrs, void *p)
{
    auto *a = (bytes_args*)p;
    return xdr_bytes(xdrs, &a->str, a->maxlen, a->rdma_chunk);
}

static void put_be32(uint8_t *p, uint32_t v)
{
    p[0] = v >> 24;
    p[1] = v >> 16;
    p[2] = v >> 8;
    p[3] = v;
}

static bool decode_len(XDR *x, const uint8_t *buf, unsigned avail, uint32_t maxlen, bytes_args *a)
{
    a->str = (xdr_string_t){ 0, NULL };
    a->maxlen = maxlen;
    a->rdma_chunk = false;
    xdr_reset(x);
    return xdr_decode(x, (void*)buf, avail, decode_bytes, a) != 0;
}

static void test_huge_lengths()
{
    printf("-- huge_lengths\n");
    XDR *x = xdr_create();
    uint8_t buf[16];
    memset(buf, 0, sizeof(buf));
    const uint32_t huge[] = {
        0x80000000u, 0xFFFFFFF8u, 0xFFFFFFF9u, 0xFFFFFFFAu,
        0xFFFFFFFCu, 0xFFFFFFFDu, 0xFFFFFFFEu, 0xFFFFFFFFu,
    };
    for (uint32_t len: huge)
    {
        put_be32(buf, len);
        bytes_args a;
        // Only the 4-byte length field is available: all of these must fail
        assert(!decode_len(x, buf, 4, ~0u, &a));
        // Also with a small payload buffer already present
        assert(!decode_len(x, buf, sizeof(buf), ~0u, &a));
    }
    xdr_destroy(x);
}

static void test_maxlen()
{
    printf("-- maxlen\n");
    XDR *x = xdr_create();
    uint8_t buf[16];
    memset(buf, 0, sizeof(buf));
    put_be32(buf, 5);
    memcpy(buf+4, "hello", 5);
    bytes_args a;

    // 5 bytes + 3 padding are available, but maxlen is 4
    assert(!decode_len(x, buf, 12, 4, &a));
    assert(!decode_len(x, buf, 12, 0, &a));
    // Exact maxlen is accepted
    assert(decode_len(x, buf, 12, 5, &a));
    assert(a.str.size == 5 && memcmp(a.str.data, "hello", 5) == 0);
    assert(x->buf == buf+12 && x->avail == 0);
    xdr_destroy(x);
}

static void test_short_and_padding()
{
    printf("-- short_and_padding\n");
    XDR *x = xdr_create();
    uint8_t buf[16];
    memset(buf, 0, sizeof(buf));
    put_be32(buf, 5);
    memcpy(buf+4, "hello", 5);
    bytes_args a;

    // Missing 3 padding bytes
    assert(!decode_len(x, buf, 9, ~0u, &a));
    // Missing length field
    assert(!decode_len(x, buf, 3, ~0u, &a));
    // Truncated payload
    assert(!decode_len(x, buf, 6, ~0u, &a));
    // Full padded payload
    assert(decode_len(x, buf, 12, ~0u, &a));
    assert(a.str.size == 5 && memcmp(a.str.data, "hello", 5) == 0);
    assert(x->buf == buf+12 && x->avail == 0);
    // Padding bytes are ignored and trailing data remains
    buf[9] = buf[10] = buf[11] = 0xAA;
    put_be32(buf+12, 0x12345678);
    assert(decode_len(x, buf, 16, ~0u, &a));
    assert(a.str.size == 5 && memcmp(a.str.data, "hello", 5) == 0);
    assert(x->buf == buf+12 && x->avail == 4);
    assert(be32toh(*(uint32_t*)x->buf) == 0x12345678u);
    xdr_destroy(x);
}

static void test_valid_lengths()
{
    printf("-- valid_lengths\n");
    XDR *x = xdr_create();
    uint8_t buf[16];
    bytes_args a;

    // Zero length
    memset(buf, 0, sizeof(buf));
    put_be32(buf, 0);
    assert(decode_len(x, buf, 4, 0, &a));
    assert(a.str.size == 0 && a.str.data == (char*)buf+4);
    assert(x->buf == buf+4 && x->avail == 0);

    // Length divisible by 4: no padding
    memset(buf, 0, sizeof(buf));
    put_be32(buf, 4);
    memcpy(buf+4, "abcd", 4);
    assert(decode_len(x, buf, 8, 4, &a));
    assert(a.str.size == 4 && memcmp(a.str.data, "abcd", 4) == 0);
    assert(x->buf == buf+8 && x->avail == 0);

    // Length 1: 4-byte length + 1 byte + 3 padding
    memset(buf, 0, sizeof(buf));
    put_be32(buf, 1);
    buf[4] = 'x';
    assert(decode_len(x, buf, 8, 1, &a));
    assert(a.str.size == 1 && a.str.data[0] == 'x');
    assert(x->buf == buf+8 && x->avail == 0);
    xdr_destroy(x);
}

static void test_rdma_chunk_maxlen()
{
    printf("-- rdma_chunk_maxlen\n");
    XDR *x = xdr_create();
    uint8_t buf[4];
    uint8_t chunk[8];
    memset(buf, 0, sizeof(buf));
    memset(chunk, 0x55, sizeof(chunk));
    put_be32(buf, 8);
    bytes_args a = { { 0, NULL }, 4, true };

    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk);
    assert(!xdr_decode(x, buf, 4, decode_bytes, &a));
    assert(a.str.size == 0);

    a.str = (xdr_string_t){ 0, NULL };
    a.maxlen = 8;
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk);
    assert(xdr_decode(x, buf, 4, decode_bytes, &a));
    assert(a.str.size == 8 && a.str.data == (char*)chunk);
    xdr_destroy(x);
}

int main()
{
    test_huge_lengths();
    test_maxlen();
    test_short_and_padding();
    test_valid_lengths();
    test_rdma_chunk_maxlen();
    printf("all xdr_bytes tests passed\n");
    return 0;
}
