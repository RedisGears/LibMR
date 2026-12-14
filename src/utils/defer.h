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

#include <stdbool.h>

typedef struct MR_ErrDefer {
    bool *failed;
    void (*cleanup)(void *);
    void *context;
} MR_ErrDefer;

static inline void MR_ErrDeferRun(MR_ErrDefer *defer) {
    if (*defer->failed) {
        defer->cleanup(defer->context);
    }
}

#define MR_DEFER_CONCAT_INNER(a, b) a##b
#define MR_DEFER_CONCAT(a, b) MR_DEFER_CONCAT_INNER(a, b)
#define errdefer(failed, cleanup_fn, context)                                                 \
    MR_ErrDefer MR_DEFER_CONCAT(mr_errdefer_, __COUNTER__)                                   \
        __attribute__((cleanup(MR_ErrDeferRun))) = {&(failed), (cleanup_fn), (context)}

#endif /* SRC_UTILS_DEFER_H_ */
