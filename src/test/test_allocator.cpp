// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include "allocator.h"

void alloc_all(int size)
{
    allocator_t *a = new allocator_t(size);
    for (int i = 0; i < size; i++)
    {
        uint64_t x = a->find_free();
        if (x == UINT64_MAX)
        {
            printf("ran out of space %d allocated=%d\n", size, i);
            exit(1);
        }
        if (x != i)
        {
            printf("incorrect block allocated: expected %d, got %ju\n", i, x);
        }
        if (a->get(x))
        {
            printf("not free before set at %d\n", i);
        }
        a->set(x, true);
        if (!a->get(x))
        {
            printf("free after set at %d\n", i);
        }
    }
    uint64_t x = a->find_free();
    if (x != UINT64_MAX)
    {
        printf("extra free space found: %jx (%d)\n", x, size);
        exit(1);
    }
    delete a;
}

static void test_bitmap_high_index()
{
    const uint64_t gran = 4096;
    const uint64_t start = ((uint64_t)1 << 32) * gran;
    const size_t size = (((uint64_t)1 << 32) / 8) + 8;
    void *bitmap = mmap(NULL, size, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
    if (bitmap == MAP_FAILED)
    {
        perror("mmap");
        exit(1);
    }
    bitmap_set(bitmap, start, gran, gran);
    if (!bitmap_check(bitmap, start, gran, gran) || bitmap_check(bitmap, 0, gran, gran))
    {
        fprintf(stderr, "bitmap_check failed for bit index 2^32\n");
        exit(1);
    }
    bitmap_clear(bitmap, start, gran, gran);
    if (bitmap_check(bitmap, start, gran, gran) || bitmap_check(bitmap, 0, gran, gran))
    {
        fprintf(stderr, "bitmap_clear failed for bit index 2^32\n");
        exit(1);
    }
    munmap(bitmap, size);
}

int main(int narg, char *args[])
{
    test_bitmap_high_index();
    alloc_all(8192);
    alloc_all(8062);
    alloc_all(4096);
    alloc_all(64);
    alloc_all(63);
    alloc_all(2);
    return 0;
}
