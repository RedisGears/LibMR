/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

#ifndef SRC_UTILS_DEFER_H_
#define SRC_UTILS_DEFER_H_

/* Keep defer/errdefer aligned with the macros used by RedisTimeSeries and RedisBloom. */
#if defined(__GNUC__) && !defined(__clang__)
#define MR_DEFER_(F, V)                                                                          \
    auto inline __attribute__((__always_inline__)) void F(int *);                                 \
    int V __attribute__((__cleanup__(F)));                                                        \
    void F(__attribute__((__unused__)) int *_)
#define MR_DEFERER_(L, C) MR_DEFER_(MR_DEFER_FUNC_##L##C, MR_DEFER_VAR_##L##C)
#elif defined(__clang__)
#include <Block.h>
static inline __attribute__((__always_inline__)) void MR_DeferCleanup_(void (^*block)(void)) {
    (*block)();
}
#define MR_DEFER_(B) __attribute__((__cleanup__(MR_DeferCleanup_))) void (^B)(void) = ^
#define MR_DEFERER_(L, C) MR_DEFER_(MR_DEFER_BLOCK_##L##C)
#else
#error "defer is not supported by this compiler"
#endif

#define MR_DEFERER(L, C) MR_DEFERER_(L, C)
#define defer MR_DEFERER(__LINE__, __COUNTER__)

#define MR_ERRDEFERER_(err, L, C, ...)                                                           \
    typeof(err) *MR_DEFER_ERR_PTR_##L##C = &(err);                                                \
    defer {                                                                                        \
        if (*MR_DEFER_ERR_PTR_##L##C)                                                             \
            __VA_ARGS__;                                                                          \
    }
#define MR_ERRDEFERER(err, L, C, ...) MR_ERRDEFERER_(err, L, C, __VA_ARGS__)
#define errdefer(err, ...) MR_ERRDEFERER(err, __LINE__, __COUNTER__, __VA_ARGS__)

#endif /* SRC_UTILS_DEFER_H_ */
