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
#include "nfs/nfs_rdma_chunks.h"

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
    xdr_set_rdma_chunk(x, chunk, sizeof(chunk));
    assert(!xdr_decode(x, buf, 4, decode_bytes, &a));
    assert(a.str.size == 0);

    a.str = (xdr_string_t){ 0, NULL };
    a.maxlen = 8;
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk, sizeof(chunk));
    assert(xdr_decode(x, buf, 4, decode_bytes, &a));
    assert(a.str.size == 8 && a.str.data == (char*)chunk);
    xdr_destroy(x);
}

static void test_rdma_chunk_size()
{
    printf("-- rdma_chunk_size\n");
    XDR *x = xdr_create();
    uint8_t buf[4];
    memset(buf, 0, sizeof(buf));
    bytes_args a = { { 0, NULL }, ~0u, true };

    // Wire length larger than chunk size (1MB opaque with a 1-byte chunk)
    char small[1] = { 'x' };
    put_be32(buf, 1048576);
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, small, sizeof(small));
    assert(!xdr_decode(x, buf, 4, decode_bytes, &a));

    // Chunk larger than payload
    char chunk[32] = {};
    put_be32(buf, 16);
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk, sizeof(chunk));
    a.str = { 0, NULL };
    assert(!xdr_decode(x, buf, 4, decode_bytes, &a));

    // Exact size match
    char chunk16[16];
    memset(chunk16, 'a', sizeof(chunk16));
    put_be32(buf, 16);
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk16, sizeof(chunk16));
    a.str = { 0, NULL };
    assert(xdr_decode(x, buf, 4, decode_bytes, &a));
    assert(a.str.size == 16 && a.str.data == chunk16);
    assert(xdr_get_rdma_chunk(x) == chunk16);

    // A 4-byte padded chunk is also valid for an unaligned payload
    char chunk8[8];
    memset(chunk8, 'b', sizeof(chunk8));
    put_be32(buf, 5);
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk8, sizeof(chunk8));
    a.str = { 0, NULL };
    assert(xdr_decode(x, buf, 4, decode_bytes, &a));
    assert(a.str.size == 5 && a.str.data == chunk8);

    // Huge wire length must fail without overflow
    put_be32(buf, 0xFFFFFFF9u);
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk16, sizeof(chunk16));
    a.str = { 0, NULL };
    assert(!xdr_decode(x, buf, 4, decode_bytes, &a));

    // Chunk can only be used once per message
    uint8_t wire[8];
    put_be32(wire, 4);
    put_be32(wire+4, 4);
    char chunk4[4] = {};
    xdr_reset(x);
    xdr_set_rdma(x);
    xdr_set_rdma_chunk(x, chunk4, sizeof(chunk4));
    a.str = { 0, NULL };
    assert(xdr_decode(x, wire, sizeof(wire), decode_bytes, &a));
    assert(a.str.size == 4 && a.str.data == chunk4);
    a.str = { 0, NULL };
    assert(!xdr_decode(x, wire+4, 4, decode_bytes, &a));
    xdr_destroy(x);
}

static void test_rdma_read_chunks()
{
    printf("-- rdma_read_chunks\n");
    xdr_read_list c2 = {};
    xdr_read_list c1 = {};
    rdma_read_chunks_info_t info;
    c1.entry.position = 0x40;
    c1.entry.target.handle = 0x123;
    c1.entry.target.length = 16;
    c1.entry.target.offset = 0x1000;
    c2.entry.position = 0x50;
    c2.entry.target.handle = 0x124;
    c2.entry.target.length = 32;
    c2.entry.target.offset = 0x2000;
    c1.next = &c2;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 100, &info) == RDMA_READ_CHUNKS_OK);
    assert(info.count == 2 && info.total_size == 48);
    c1.next = NULL;
    assert(parse_rdma_read_chunks(&c1, 16, 16, 16, &info) == RDMA_READ_CHUNKS_OK);
    assert(info.count == 1 && info.total_size == 16);
    assert(parse_rdma_read_chunks(NULL, 16, 16, 16, &info) == RDMA_READ_CHUNKS_OK);
    assert(info.count == 0 && info.total_size == 0);

    c1.next = &c2;
    assert(parse_rdma_read_chunks(&c1, 1, 64, 100, &info) == RDMA_READ_CHUNKS_TOO_MANY);
    c1.next = NULL;
    c1.entry.target.length = 0;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 100, &info) == RDMA_READ_CHUNKS_BAD_LENGTH);
    c1.entry.target.length = 16;
    assert(parse_rdma_read_chunks(&c1, 16, 8, 100, &info) == RDMA_READ_CHUNKS_BAD_LENGTH);

    // Non-contiguous / overlapping positions
    c1.next = &c2;
    c2.entry.position = 0x4C;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 100, &info) == RDMA_READ_CHUNKS_BAD_POSITION);
    c2.entry.position = 0x60;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 100, &info) == RDMA_READ_CHUNKS_BAD_POSITION);

    // Position arithmetic overflow
    c1.next = NULL;
    c1.entry.position = 0xFFFFFFF0U;
    c1.entry.target.length = 0x20;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 100, &info) == RDMA_READ_CHUNKS_BAD_POSITION);

    // Remote offset + length overflow
    c1.entry.position = 0;
    c1.entry.target.length = 8;
    c1.entry.target.offset = UINT64_MAX - 3;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 100, &info) == RDMA_READ_CHUNKS_BAD_POSITION);
    c1.entry.target.offset = 0;

    // Total size limit / overflow
    c1.entry.target.length = 16;
    assert(parse_rdma_read_chunks(&c1, 16, 64, 15, &info) == RDMA_READ_CHUNKS_TOO_LARGE);
    c1.entry.target.length = 0xFFFFFFFFU;
    assert(parse_rdma_read_chunks(&c1, 16, 0xFFFFFFFFU, 0xFFFFFFFFU, &info) == RDMA_READ_CHUNKS_OK);
    c2.entry.position = 0xFFFFFFFFU;
    c2.entry.target.length = 0xFFFFFFFFU;
    c1.next = &c2;
    assert(parse_rdma_read_chunks(&c1, 16, 0xFFFFFFFFU, SIZE_MAX, &info) == RDMA_READ_CHUNKS_BAD_POSITION);
}

int main()
{
    test_huge_lengths();
    test_maxlen();
    test_short_and_padding();
    test_valid_lengths();
    test_rdma_chunk_maxlen();
    test_rdma_chunk_size();
    test_rdma_read_chunks();
    printf("all xdr_bytes tests passed\n");
    return 0;
}
