/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <algorithm>
#include <string>
#include <thread>
#include <vector>

#include "absl/container/inlined_vector.h"
#include "absl/strings/string_view.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "gtest/gtest.h"
#include "src/index_schema.pb.h"
#include "src/indexes/text.h"
#include "src/indexes/text/text_index.h"
#include "src/utils/string_interning.h"
#include "testing/common.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/testing_infra/utils.h"

namespace valkey_search {
namespace indexes {
namespace text {

class TextIndexSchemaTest : public vmsdk::ValkeyTest {
 protected:
  void SetUp() override { vmsdk::ValkeyTest::SetUp(); }

  std::shared_ptr<TextIndexSchema> CreateSchema() {
    std::vector<std::string> empty_stop_words;
    return std::make_shared<TextIndexSchema>(
        data_model::LANGUAGE_ENGLISH,
        " \t\n\r!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~", false, empty_stop_words,
        4);
  }

  // Stages a stemmed field 0 and commits, as an indexed document would.
  void CommitStemmed(TextIndexSchema &schema, const InternedStringPtr &key,
                     absl::string_view content) {
    schema.DeleteKeyData(key);
    auto staged = schema.StageAttributeData(key, content, 0, /*stem=*/true,
                                            /*suffix=*/false);
    ASSERT_TRUE(staged.ok());
    schema.CommitKeyData(key);
  }

  // True when the stem tree lists `word` under its own stem root, which is
  // what lets a search for another form of the word reach it.
  bool StemTreeHasWord(TextIndexSchema &schema, absl::string_view word) {
    absl::InlinedVector<absl::string_view, kStemVariantsInlineCapacity>
        variants;
    schema.GetAllStemVariants(word, variants, schema.GetStemTextFieldMask(),
                              /*lock_needed=*/true);
    return std::find(variants.begin(), variants.end(), word) != variants.end();
  }
};

// doc2 adds "runs" while doc1's delete has emptied it but not yet updated the
// stem tree. The delete must not drop the word doc2 just added from its root.
TEST_F(TextIndexSchemaTest, StemParentSurvivesConcurrentDeleteAndAdd) {
  auto schema = CreateSchema();
  data_model::TextIndex proto;
  auto text = std::make_shared<Text>(proto, schema);
  schema->SetStemTextFieldMask(1);

  auto key1 = StringInternStore::Intern("doc1");
  auto key2 = StringInternStore::Intern("doc2");
  CommitStemmed(*schema, key1, "runs");
  ASSERT_TRUE(StemTreeHasWord(*schema, "runs"));

  constexpr absl::string_view kPausePoint = "delete_key_data_stem_update";
  vmsdk::debug::PausePointControl(kPausePoint, true);
  std::thread deleter([&] { schema->DeleteKeyData(key1); });
  while (vmsdk::debug::PausePointWaiters(kPausePoint).value_or(0) == 0) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  CommitStemmed(*schema, key2, "runs");
  vmsdk::debug::PausePointControl(kPausePoint, false);
  deleter.join();

  EXPECT_TRUE(StemTreeHasWord(*schema, "runs"));
}

// Concurrent CommitKeyData calls with overlapping words must
//  not crash or corrupt the index.
TEST_F(TextIndexSchemaTest, ConcurrentCommitKeyData) {
  auto schema = CreateSchema();
  data_model::TextIndex proto;
  auto text = std::make_shared<Text>(proto, schema);

  // 4 documents with overlapping words ("the" appears in all).
  const std::vector<std::pair<std::string, std::string>> docs = {
      {"key:1", "the cat sat"},
      {"key:2", "the cat ran"},
      {"key:3", "the dog barked"},
      {"key:4", "the dog howled"},
  };

  std::vector<std::thread> threads;
  for (const auto &[key_str, content] : docs) {
    threads.emplace_back([&schema, key_str, content]() {
      auto key = StringInternStore::Intern(key_str);
      auto result = schema->StageAttributeData(key, content, 0, false, false);
      EXPECT_TRUE(result.ok());
      schema->CommitKeyData(key);
    });
  }
  for (auto &t : threads) t.join();

  // Unique words across all documents: the, cat, sat, ran, dog, barked, howled
  EXPECT_EQ(schema->GetNumUniqueTerms(), 7);
}

TEST_F(TextIndexSchemaTest, FieldAllocationAcrossMultipleTexts) {
  // Test that TextIndexSchema properly manages field number allocation
  // across multiple Text instances - this is the key schema responsibility
  auto schema = CreateSchema();

  // Initial state - no fields allocated
  EXPECT_EQ(0, schema->GetNumTextFields());

  // Create multiple Text instances sharing the same schema
  data_model::TextIndex proto;

  auto text1 = std::make_shared<Text>(proto, schema);
  EXPECT_EQ(1, schema->GetNumTextFields());

  auto text2 = std::make_shared<Text>(proto, schema);
  EXPECT_EQ(2, schema->GetNumTextFields());

  auto text3 = std::make_shared<Text>(proto, schema);
  EXPECT_EQ(3, schema->GetNumTextFields());

  // Schema correctly tracks field allocation for posting list identification
}

}  // namespace text
}  // namespace indexes
}  // namespace valkey_search
