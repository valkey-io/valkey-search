/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_SVS_LIMITS_H_
#define VALKEYSEARCH_SRC_INDEXES_SVS_LIMITS_H_

#include <cstdint>

namespace valkey_search::indexes {

// Upper bounds of the SVS_VAMANA build and search parameters. SVS doesn't
// bound them itself. A node's edge list takes 4 bytes per possible edge
// whether or not it is used, and a degree that doesn't fit one block of the
// smallest SVS block size (64 KiB, about 16K edges) makes every add fail.
// Recall stops improving long before these bounds.
inline constexpr uint32_t kMaxSVSGraphMaxDegree = 1024;
inline constexpr uint32_t kMaxSVSConstructionWindowSize = 4096;
// Also bounds a query's EF_RUNTIME override on an SVS_VAMANA field.
inline constexpr uint32_t kMaxSVSSearchWindowSize = 4096;
// For DISTANCE_METRIC L2 (IP and COSINE are bounded by 1.0). Larger values
// keep every edge, the same as 2.0.
inline constexpr float kMaxSVSAlphaL2 = 2.0f;

}  // namespace valkey_search::indexes

#endif  // VALKEYSEARCH_SRC_INDEXES_SVS_LIMITS_H_
