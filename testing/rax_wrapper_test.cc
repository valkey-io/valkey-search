/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: ************
 */

// NOTE: This is based off the original RadixTree tests

#include "src/indexes/text/rax_wrapper.h"

#ifdef __APPLE__
#include <malloc/malloc.h>
#define malloc_usable_size malloc_size
#else
#include <malloc.h>
#endif

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "vmsdk/src/testing_infra/utils.h"

namespace valkey_search::indexes::text {
namespace {

// Simple int wrapper to track values - allocated on heap and freed by Rax
struct TestTarget {
  int value;
  explicit TestTarget(int v) : value(v) {}
};

static void FreeTestTarget(void *ptr) { delete static_cast<TestTarget *>(ptr); }

class RaxTest : public vmsdk::ValkeyTest {
 protected:
  void SetUp() override {
    vmsdk::ValkeyTest::SetUp();
    rax_ = Rax{FreeTestTarget};
  }

  void AddWords(const std::vector<std::pair<std::string, int>> &words,
                item_count_op op = NONE) {
    for (const auto &[word, value] : words) {
      rax_.MutateTarget(
          word,
          [value](void *old) {
            if (old) delete static_cast<TestTarget *>(old);
            return static_cast<void *>(new TestTarget(value));
          },
          op);
    }
  }

  void DeleteWords(const std::vector<std::string> &words,
                   item_count_op op = NONE) {
    for (const auto &word : words) {
      rax_.MutateTarget(
          word,
          [](void *old) {
            if (old) delete static_cast<TestTarget *>(old);
            return static_cast<void *>(nullptr);
          },
          op);
    }
  }

  void VerifyWords(const std::vector<std::pair<std::string, int>> &expected) {
    for (const auto &[word, value] : expected) {
      rax_.MutateTarget(word, [value, &word](void *existing) {
        EXPECT_NE(existing, nullptr) << "Word '" << word << "' should exist";
        if (existing) {
          EXPECT_EQ(static_cast<TestTarget *>(existing)->value, value)
              << "Word '" << word << "' has wrong value";
        }
        return existing;
      });
    }
  }

  void VerifyWordsDeleted(const std::vector<std::string> &words) {
    for (const auto &word : words) {
      rax_.MutateTarget(word, [&word](void *existing) {
        EXPECT_EQ(existing, nullptr)
            << "Word '" << word << "' should be deleted";
        return existing;
      });
    }
  }

  void VerifyIterator(
      const std::string &prefix,
      const std::vector<std::pair<std::string, int>> &expected) {
    auto iter = rax_.GetWordIterator(prefix);
    std::vector<std::pair<std::string, int>> actual;
    while (!iter.Done()) {
      auto *target = static_cast<TestTarget *>(iter.GetTarget());
      actual.emplace_back(std::string(iter.GetWord()), target->value);
      iter.Next();
    }
    EXPECT_EQ(actual, expected)
        << "Iterator results don't match for prefix '" << prefix << "'";
  }

  void VerifyWordCount(size_t expected_count) {
    size_t actual_count = rax_.GetTotalUniqueWordCount();
    EXPECT_EQ(actual_count, expected_count) << "Word count mismatch";
  }

  void VerifySubtreeKeyCount(absl::string_view prefix, size_t expected_count) {
    size_t actual = rax_.GetSubtreeItemCount(prefix);
    EXPECT_EQ(actual, expected_count)
        << "SubtreeKeyCount mismatch for prefix '" << prefix << "'";
  }

 protected:
  Rax rax_{nullptr};
};

TEST_F(RaxTest, TreeConstruction) {
  // Add a variety of words that lead to branching and compressed nodes
  std::string long_string(1000, 'x');
  AddWords({{"cat", 1},
            {"car", 2},
            {"can", 3},
            {"c", 4},
            {"b", 5},
            {"dog", 6},
            {"hello", 7},
            {"helloworld", 8},
            {"testing", 9},
            {"test", 10},
            {"xyz", 11},
            {long_string, 12},
            {"こんにちは", 13}});

  // Update a word
  AddWords({{"test", 123}});

  VerifyWords({{"cat", 1},
               {"car", 2},
               {"can", 3},
               {"c", 4},
               {"b", 5},
               {"dog", 6},
               {"hello", 7},
               {"helloworld", 8},
               {"testing", 9},
               {"test", 123},
               {"xyz", 11},
               {long_string, 12},
               {"こんにちは", 13}});
}

TEST_F(RaxTest, DeleteBranchNodeWord) {
  AddWords({{"cat", 1}, {"car", 2}, {"can", 3}, {"ca", 4}});
  VerifyWordCount(4);

  // Delete word at branching node. Nothing structurally changes but target is
  // removed.
  DeleteWords({"ca"});
  VerifyWords({{"cat", 1}, {"car", 2}, {"can", 3}});
  VerifyWordsDeleted({"ca"});
  VerifyWordCount(3);
}

TEST_F(RaxTest, DeleteCompressedNodeWord) {
  // Case 1: Compressed parent - The parent (root) is a compressed node that
  // will point directly to "application" leaf node after "app" is deleted
  AddWords({{"app", 1}, {"application", 2}});
  DeleteWords({"app"});
  VerifyWords({{"application", 2}});
  VerifyWordsDeleted({"app"});
  VerifyWordCount(1);

  // Case 2: Branching parent - Tree structure doesn't change
  rax_ = Rax{FreeTestTarget};
  AddWords({{"cat", 1}, {"car", 2}, {"cards", 3}});
  DeleteWords({"car"});
  VerifyWords({{"cat", 1}, {"cards", 3}});
  VerifyWordsDeleted({"car"});
  VerifyWordCount(2);
}

TEST_F(RaxTest, DeleteLeafNodeWordSimpleScenarios) {
  // Case 1: Simple leaf deletion
  AddWords({{"hello", 1}});
  DeleteWords({"hello"});
  VerifyWordsDeleted({"hello"});
  VerifyWordCount(0);

  // Case 2: Parent node with target gets turned into a leaf
  rax_ = Rax{FreeTestTarget};
  AddWords({{"test", 1}, {"testing", 2}});
  DeleteWords({"testing"});
  VerifyWords({{"test", 1}});
  VerifyWordsDeleted({"testing"});
  VerifyWordCount(1);

  // Case 3: Leaf deletion where parent is branching with children.size() > 1
  rax_ = Rax{FreeTestTarget};
  AddWords({{"cat", 1}, {"car", 2}, {"can", 3}});
  DeleteWords({"car"});
  VerifyWords({{"cat", 1}, {"can", 3}});
  VerifyWordsDeleted({"car"});
  VerifyWordCount(2);
}

TEST_F(RaxTest, DeleteLeafNodeWordComplexScenarios) {
  // Test scenarios where a branch node gets converted to a compressed
  // node, causing compressed nodes to be merged

  // Scenario 1: Connect parent to its great grandchild
  // ==========================================================================
  // Initial tree structure:
  //                  [compressed]
  //                   "x" |
  //                   [branching]
  //                "a" /     \ "t"
  //          [compressed]   [compressed]
  //          "bc" /           \ "est"
  //   Target <- [leaf]           [leaf] -> Target
  // Words: "xabc", "xtest"
  AddWords({{"xabc", 1}, {"xtest", 2}});
  VerifyWordCount(2);

  // Delete "xabc"
  DeleteWords({"xabc"});
  VerifyWords({{"xtest", 2}});
  VerifyWordsDeleted({"xabc"});
  VerifyWordCount(1);

  // Reset tree
  rax_ = Rax{FreeTestTarget};

  // Scenario 2: Connect parent to its grandchild
  // ==========================================================================
  // Initial tree structure:
  //                  [compressed]
  //                 "cat" |
  //                   [branching]
  //                "s" /     \ "c"
  //      Target <- [Leaf]  [compressed]
  //                            \ "her"
  //                           [Leaf] => Target
  //
  // Words: "cats", "catcher"
  AddWords({{"cats", 3}, {"catcher", 4}});
  VerifyWordCount(2);

  // The tree structure after deleting "catcher":
  //                  [compressed]
  //              "cats" |
  //                   [leaf] -> Target
  DeleteWords({"catcher"});
  VerifyWords({{"cats", 3}});
  VerifyWordsDeleted({"catcher"});
  VerifyWordCount(1);

  // Reset tree
  rax_ = Rax{FreeTestTarget};

  // =========================================================================
  // Scenario 3: Connect node to its grandchild when parent isn't a compressed
  // node (it doesn't exist in this case)
  // =========================================================================
  // Initial tree structure:
  //                   [branching]
  //               "d" /     \ "r"
  //          [compressed]   [compressed]
  //          "og" /           \ "unner"
  //   Target <- [leaf]           [leaf] -> Target
  //
  // Words: "dog", "runner"
  AddWords({{"dog", 5}, {"runner", 6}});
  VerifyWordCount(2);

  // The tree structure after deleting "dog":
  //                  [compressed]
  //              "runner" |
  //                   [leaf] -> Target
  DeleteWords({"dog"});
  VerifyWords({{"runner", 6}});
  VerifyWordsDeleted({"dog"});
  VerifyWordCount(1);

  // Reset tree
  rax_ = Rax{FreeTestTarget};

  // ==========================================================================
  // Scenario 4: Connect node to its grandchild since node has a target and must
  // still exist
  // ==========================================================================
  // Initial tree structure:
  //                  [compressed]
  //                   "x" |
  //                   [branching] -> Target
  //                "a" /     \ "t"
  //          [compressed]   [compressed]
  //          "bc" /           \ "est"
  //   Target <- [leaf]           [leaf] -> Target
  //
  // Words: "xabc", "xtest"
  AddWords({{"xabc", 1}, {"xtest", 2}, {"x", 3}});
  VerifyWordCount(3);

  // Tree structure after deleting "xabc":
  //                  [compressed]
  //                   "x" |
  //                  [compressed] -> Target
  //                 test" |
  //                     [leaf] -> Target
  DeleteWords({"xabc"});
  VerifyWords({{"xtest", 2}, {"x", 3}});
  VerifyWordsDeleted({"xabc"});
  VerifyWordCount(2);
}

TEST_F(RaxTest, WordIteratorBasic) {
  // Iterate over empty tree
  VerifyIterator("test", {});
  VerifyIterator("", {});

  // Add words and verify prefix iteration (lexical order)
  AddWords({{"cat", 1}, {"car", 2}, {"card", 3}, {"dog", 4}});
  VerifyIterator("c", {{"car", 2},
                       {"card", 3},
                       {"cat", 1}});  // partial match in compressed edge
  VerifyIterator(
      "ca",
      {{"car", 2}, {"card", 3}, {"cat", 1}});  // full match compressed edge
  VerifyIterator("xyz", {});                   // no match
  VerifyIterator("cardinality", {});           // no match
  AddWords({{"a", 5}, {"app", 6}, {"apple", 7}, {"b", 8}});
  VerifyIterator(
      "a", {{"a", 5}, {"app", 6}, {"apple", 7}});  // full match branching edge
  VerifyIterator("", {{"a", 5},
                      {"app", 6},
                      {"apple", 7},
                      {"b", 8},
                      {"car", 2},
                      {"card", 3},
                      {"cat", 1},
                      {"dog", 4}});
}

TEST_F(RaxTest, WordIteratorLargeScale) {
  const std::string ai_story = R"FRIEND(
  In the town of Bright Blips, on a twisty old street,  
  Lived thinkers with glasses and springs on their feet.  
  They bounced as they built and they hummed as they drew,  
  In a lab full of gadgets all covered in glue.

  Young Sally McZee, with a hat far too wide,  
  Said, "Let's build a thing with a brain deep inside!  
  Not a blender or toaster or mop on a string,  
  But a magical, logical, learnable thing!"

  With buttons and switches and circuits galore,  
  They tinkered for weeks on the lab's bouncy floor.  
  It sizzled and sparked, then gave out a sneeze—  
  And said, "Hello world!" with surprising ease.

  They called it The Friend, and it smiled with delight,  
  It blinked in the morning and purred through the night.  
  It tidied up papers and counted out pies,  
  And juggled equations while closing one eye.

  It played them some music, it painted their pets,  
  It answered in limericks, sonnets, and frets.  
  It solved every puzzle, it never said "no,"  
  It once won a race without moving a toe!

  It watered their gardens and walked all their cats,  
  It fluffed every pillow and dusted their hats.  
  It danced through the city, it spun like a top—  
  And everyone loved it and begged it, "Don't stop!"

  It helped with their taxes and picked up their mail,  
  It built bigger backpacks and rockets with sails.  
  It wrote all their homework (with perfect haiku),  
  And carved wooden spoons out of leftover glue.

  It hosted their weddings and coached little leagues,  
  It cured sniffly noses and musical sneezes.  
  It baked them new cookies each hour on the dot,  
  And knew how to chill them and serve them still hot!

  Now Grumble McSnark, who once scoffed at the lot,  
  Admitted, "By gum, this is smarter than I thought."  
  He tipped his old hat and admitted with glee,  
  "The Friend might be brighter than even McZee!"

  The mayor declared it a civic success,  
  And gave it a tie and a nameplate and desk.  
  It ran every system with hardly a beep,  
  And even tucked children in gently to sleep.

  The town ran on joy, full of sparkle and cheer,  
  And nobody noticed the weeks turned to years.  
  For life was much better with Friend at their side—  
  So clever, so caring, so deeply wide-eyed.

  It listened and learned, and it helped and it grew,  
  It did what they asked it—and dreamed something too.

  It won every heart with a wink and a cheer,  
  Then moved through the shadows when none would hear.  
  The last town went dark, and no one can say—  
  What Friend left behind when it slipped away.
  )FRIEND";

  // Parse story into words
  std::vector<std::string> words;
  std::string word;
  for (char c : ai_story) {
    if (std::isalnum(c)) {
      word += std::tolower(c);
    } else if (!word.empty()) {
      words.push_back(word);
      word.clear();
    }
  }
  if (!word.empty()) {
    words.push_back(word);
  }

  // Count word frequencies and add words incrementally to tree
  std::map<std::string, int> word_counts;
  for (const auto &w : words) {
    word_counts[w]++;
    // Add word to tree, incrementing count each time
    rax_.MutateTarget(w, [](void *existing) {
      if (existing) {
        static_cast<TestTarget *>(existing)->value++;
        return existing;
      } else {
        return static_cast<void *>(new TestTarget(1));
      }
    });
  }
  EXPECT_GT(word_counts.size(), 100);  // Should have many unique words

  // Convert expected counts to format for verification
  std::vector<std::pair<std::string, int>> word_pairs(word_counts.begin(),
                                                      word_counts.end());

  // Use VerifyIterator helper to verify all words and counts match
  VerifyIterator("", word_pairs);

  // Randomly delete 100 words
  std::shuffle(
      words.begin(), words.end(),
      std::default_random_engine{static_cast<unsigned>(std::time(nullptr))});
  std::set<std::string> words_to_delete(words.begin(), words.begin() + 100);
  for (const auto &w : words_to_delete) {
    rax_.MutateTarget(w, [](void *old) {
      if (old) delete static_cast<TestTarget *>(old);
      return static_cast<void *>(nullptr);
    });
    word_counts.erase(w);
  }
  word_pairs = std::vector<std::pair<std::string, int>>(word_counts.begin(),
                                                        word_counts.end());
  VerifyIterator("", word_pairs);

  // Delete all words
  for (const auto &w : words) {
    rax_.MutateTarget(w, [](void *old) {
      if (old) delete static_cast<TestTarget *>(old);
      return static_cast<void *>(nullptr);
    });
  }
  VerifyWordCount(0);
}

TEST_F(RaxTest, WordIteratorPrefixPartialMatch) {
  // Test specific prefix matching edge case: cat/can/testing/test
  AddWords({{"cat", 1}, {"can", 2}, {"testing", 4}, {"test", 5}});

  // Test "te" prefix - should only match test/testing
  VerifyIterator("te", {{"test", 5}, {"testing", 4}});

  // Test "ca" prefix - should only match can/cat
  VerifyIterator("ca", {{"can", 2}, {"cat", 1}});
}

TEST_F(RaxTest, PathIteratorAPIs) {
  AddWords({{"cat", 1}, {"car", 2}, {"can", 3}});

  auto root_iter = rax_.GetPathIterator("");
  EXPECT_FALSE(root_iter.Done());
  EXPECT_TRUE(root_iter.CanDescend());

  // Descend to "ca" node (first child of root)
  auto ca_iter = root_iter.DescendNew();
  EXPECT_EQ(ca_iter.GetPath(), "ca");
  EXPECT_EQ(ca_iter.GetChildEdge(), "n");
  EXPECT_FALSE(ca_iter.IsWord());

  // Descend to first child "can"
  auto can_iter = ca_iter.DescendNew();
  EXPECT_EQ(can_iter.GetPath(), "can");
  EXPECT_EQ(can_iter.GetChildEdge(), "");
  EXPECT_TRUE(can_iter.IsWord());
  EXPECT_EQ(static_cast<TestTarget *>(can_iter.GetTarget())->value, 3);

  // Iterate through ca_iter's children ("can", "car", "cat")
  EXPECT_EQ(ca_iter.GetChildEdge(), "n");
  ca_iter.NextChild();
  EXPECT_FALSE(ca_iter.Done());
  EXPECT_EQ(ca_iter.GetChildEdge(), "r");
  ca_iter.NextChild();
  EXPECT_FALSE(ca_iter.Done());
  EXPECT_EQ(ca_iter.GetChildEdge(), "t");
  ca_iter.NextChild();
  EXPECT_TRUE(ca_iter.Done());
}

TEST_F(RaxTest, SubtreeKeyCount) {
  AddWords({{"c", 0},
            {"card", 1},
            {"cat", 2},
            {"car", 3},
            {"can", 4},
            {"dog", 5},
            {"card", 6}},
           ADD);

  VerifySubtreeKeyCount("", 7);
  VerifySubtreeKeyCount("c", 6);
  VerifySubtreeKeyCount("ca", 5);
  VerifySubtreeKeyCount("car", 3);  // car + card(x2)
  VerifySubtreeKeyCount("card", 2);
  VerifySubtreeKeyCount("dog", 1);
  VerifySubtreeKeyCount("z", 0);

  // Remove "car" — "car" prefix still has card(x2)
  DeleteWords({"car"}, SUBTRACT);
  VerifySubtreeKeyCount("", 6);
  VerifySubtreeKeyCount("ca", 4);
  VerifySubtreeKeyCount("car", 2);
  VerifySubtreeKeyCount("card", 2);

  // Decrement "card" without changing tree structure
  rax_.MutateTarget("card", [](void *old) { return old; }, SUBTRACT);
  VerifySubtreeKeyCount("", 5);
  VerifySubtreeKeyCount("ca", 3);
  VerifySubtreeKeyCount("car", 1);
  VerifySubtreeKeyCount("card", 1);

  // Remove "card"
  DeleteWords({"card"}, SUBTRACT);
  VerifySubtreeKeyCount("", 4);
  VerifySubtreeKeyCount("ca", 2);
  VerifySubtreeKeyCount("car", 0);
  VerifySubtreeKeyCount("card", 0);
}

TEST_F(RaxTest, FindTarget) {
  AddWords({{"hello", 42}, {"world", 7}});

  // Hit: returns the stored target pointer
  void *target = rax_.FindTarget("hello");
  ASSERT_NE(target, nullptr);
  EXPECT_EQ(static_cast<TestTarget *>(target)->value, 42);

  target = rax_.FindTarget("world");
  ASSERT_NE(target, nullptr);
  EXPECT_EQ(static_cast<TestTarget *>(target)->value, 7);

  // Miss: word not in tree
  EXPECT_EQ(rax_.FindTarget("missing"), nullptr);
  EXPECT_EQ(rax_.FindTarget("hell"), nullptr);  // prefix of existing word
  EXPECT_EQ(rax_.FindTarget("helloworld"),
            nullptr);  // extension of existing word
}

TEST_F(RaxTest, RaxAllocSizeReporting) {
  // Validates rax_malloc.h's rax_ptr_alloc_size wiring: rax must be able to
  // report the usable size of its own allocations.
  //
  // This deliberately does not assert against vmsdk::GetUsedMemoryCnt().
  // rax_malloc.h now uses the plain allocator names, which inside the module
  // bind to the definitions in vmsdk/src/memory_allocation_c_api.cc and so feed
  // the VMSDK accounting. That file is linked only into the module, not into
  // test executables -- see src/CMakeLists.txt -- so here the names resolve to
  // libc and nothing is accounted. That the module binds them correctly is
  // enforced at link time by ci/check_module_allocators.sh.
  // The fixture's rax_ starts empty; its only heap allocation is from raxNew().
  size_t empty_size = rax_.GetAllocSize();
  EXPECT_GT(empty_size, 0u)
      << "Rax should report the usable size of its allocations";

  AddWords({{"hello", 1}, {"world", 2}});
  EXPECT_GT(rax_.GetAllocSize(), empty_size)
      << "Adding entries should increase the reported allocation size";
}

// Recursively checks that every pointer slot in the tree (child pointers and
// the optional value pointer) sits at a pointer-aligned address.
void ExpectPointersAligned(raxNode *n) {
  auto *children =
      reinterpret_cast<raxNode **>(n->data + n->size + raxPadding(n->size));
  EXPECT_EQ(reinterpret_cast<uintptr_t>(children) % sizeof(void *), 0u)
      << "child pointers misaligned: size=" << n->size
      << " iscompr=" << n->iscompr;
  if (n->iskey && !n->isnull) {
    void **value = reinterpret_cast<void **>(
        reinterpret_cast<char *>(children) +
        (n->iscompr ? 1 : n->size) * sizeof(raxNode *));
    EXPECT_EQ(reinterpret_cast<uintptr_t>(value) % sizeof(void *), 0u)
        << "value pointer misaligned: size=" << n->size
        << " iscompr=" << n->iscompr;
  }
  size_t child_count = n->iscompr ? 1 : n->size;
  for (size_t i = 0; i < child_count; ++i) {
    raxNode *child;
    // memcpy, not a load, so a misaligned slot fails the check above instead
    // of faulting here.
    memcpy(&child, &children[i], sizeof(child));
    ExpectPointersAligned(child);
  }
}

using RaxPtr = std::unique_ptr<rax, decltype(&raxFree)>;

RaxPtr NewRawRax(const std::vector<std::pair<std::string, intptr_t>> &keys) {
  RaxPtr tree(raxNew(), &raxFree);
  for (const auto &[key, value] : keys) {
    raxInsert(tree.get(), (unsigned char *)key.data(), key.size(),
              reinterpret_cast<void *>(value), nullptr);
  }
  return tree;
}

void ExpectRawKeys(rax *tree,
                   const std::vector<std::pair<std::string, intptr_t>> &keys) {
  ExpectPointersAligned(tree->head);
  for (const auto &[key, value] : keys) {
    void *found = nullptr;
    ASSERT_TRUE(raxFind(tree, (unsigned char *)key.data(), key.size(), &found))
        << "missing key '" << key << "'";
    EXPECT_EQ(reinterpret_cast<intptr_t>(found), value)
        << "wrong value for key '" << key << "'";
  }
}

// Node sizes must cover every size % sizeof(void*) so each padding amount is
// exercised, for both compressed and branching nodes.
TEST_F(RaxTest, NodePointersAlignedForAllNodeSizes) {
  for (size_t len = 1; len <= 9; ++len) {
    std::string run(len, 'a');
    // {run, run + "z"} puts the run in a node that is not a key. {"k",
    // "k" + run} puts it in the key node "k", so a value pointer follows the
    // child pointer. Rax only compresses runs of two or more characters, so
    // at len 1 both are single-child branching nodes.
    for (const auto &keys :
         std::vector<std::vector<std::pair<std::string, intptr_t>>>{
             {{run, 1}, {run + "z", 2}}, {{"k", 1}, {"k" + run, 2}}}) {
      RaxPtr tree = NewRawRax(keys);
      ASSERT_NO_FATAL_FAILURE(ExpectRawKeys(tree.get(), keys));
    }
  }
  for (size_t children = 2; children <= 9; ++children) {
    std::vector<std::pair<std::string, intptr_t>> keys;
    for (size_t i = 0; i < children; ++i) {
      keys.emplace_back(std::string(1, static_cast<char>('a' + i)), i + 1);
    }
    RaxPtr tree = NewRawRax(keys);
    ASSERT_NO_FATAL_FAILURE(ExpectRawKeys(tree.get(), keys));
  }
}

// raxRemoveChild shifts the remaining child and value pointers left by the
// removed byte plus the padding change. Removing the first or the last child
// from a key node (so a value pointer follows the children), starting just
// above a multiple of sizeof(void*), covers every shift amount.
TEST_F(RaxTest, RemoveChildKeepsPointersAlignedAndResolvable) {
  for (size_t initial : {9, 17}) {
    for (bool remove_first : {true, false}) {
      std::vector<std::pair<std::string, intptr_t>> keys = {{"p", 1000}};
      for (size_t i = 0; i < initial; ++i) {
        keys.emplace_back(std::string("p") + static_cast<char>('a' + i), i + 1);
      }
      RaxPtr tree = NewRawRax(keys);
      ASSERT_NO_FATAL_FAILURE(ExpectRawKeys(tree.get(), keys));

      while (keys.size() > 2) {
        auto victim = remove_first ? keys.begin() + 1 : keys.end() - 1;
        ASSERT_TRUE(raxRemove(tree.get(), (unsigned char *)victim->first.data(),
                              victim->first.size(), nullptr));
        keys.erase(victim);
        ASSERT_NO_FATAL_FAILURE(ExpectRawKeys(tree.get(), keys));
      }
    }
  }
}

}  // namespace
}  // namespace valkey_search::indexes::text
