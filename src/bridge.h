#pragma once
#include <stddef.h>
#include <stdint.h>

typedef struct {
    uint64_t series, time, value, start;
} Point;
typedef struct {
    void *data;
    size_t len;
} Buffer;
