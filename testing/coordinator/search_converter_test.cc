/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/coordinator/search_converter.h"

#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/commands/filter_parser.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/indexes/numeric.h"
#include "src/indexes/tag.h"
#include "src/indexes/text.h"
#include "src/indexes/vector_hnsw.h"
#include "src/query/predicate.h"
#include "src/query/search.h"
#include "src/valkey_search_options.h"
#include "testing/common.h"

namespace valkey_search::coordinator {

namespace {

using ::testing::UnorderedElementsAre;
using ::testing::UnorderedElementsAreArray;

// Field masks follow the order in which the indexes::Text objects are
// constructed, since each one allocates the next text field number.
constexpr FieldMaskPredicate kMaskA = 1ULL << 0;  // "text_a"
constexpr FieldMaskPredicate kMaskB = 1ULL << 1;  // "text_b"
constexpr FieldMaskPredicate kMaskC = 1ULL << 2;  // "text_c"

class SearchConverterTest : public ValkeySearchTest {
 protected:
  void SetUp() override {
    ValkeySearchTest::SetUp();
    index_schema_ = CreateIndexSchema("index_schema_name").value();
    EXPECT_CALL(*index_schema_, GetIdentifier(::testing::_))
        .Times(::testing::AnyNumber());

    index_schema_->CreateTextIndexSchema();
    text_index_schema_ = index_schema_->GetTextIndexSchema();
    ASSERT_NE(text_index_schema_, nullptr);

    // Allocation order fixes the field numbers, hence kMaskA/B/C above.
    for (absl::string_view name : {"text_a", "text_b", "text_c"}) {
      auto proto = CreateTextIndexProto(/*with_suffix_trie=*/true,
                                        /*no_stem=*/false, /*weight=*/1.0);
      auto text_index =
          std::make_shared<indexes::Text>(proto, text_index_schema_);
      VMSDK_EXPECT_OK(
          index_schema_->AddIndex(name, std::string(name), text_index));
    }

    data_model::NumericIndex numeric_index_proto;
    auto numeric_index = std::make_shared<
        IndexTeser<indexes::Numeric, data_model::NumericIndex>>(
        numeric_index_proto);
    VMSDK_EXPECT_OK(
        index_schema_->AddIndex("num_field", "num_field", numeric_index));
  }

  void TearDown() override {
    // The schema unsubscribes from the KeyspaceEventManager as it is destroyed,
    // so it must go before the base TearDown tears that manager down.
    text_index_schema_.reset();
    index_schema_.reset();
    ValkeySearchTest::TearDown();
  }

  // The seam under test: serialize an in-process predicate onto the wire and
  // deserialize it, exactly as the fanout coordinator and the receiving shard
  // do. Returns the identifier set the shard would use for re-verification.
  absl::flat_hash_set<std::string> RoundTripIdentifiers(
      const query::Predicate& predicate,
      std::unique_ptr<query::Predicate>* out = nullptr) {
    auto proto = PredicateToGRPCPredicate(predicate);
    EXPECT_NE(proto, nullptr);
    absl::flat_hash_set<std::string> identifiers;
    auto result = GRPCPredicateToPredicate(*proto, index_schema_, identifiers);
    EXPECT_TRUE(result.ok()) << result.status();
    if (result.ok() && out != nullptr) {
      *out = std::move(result).value();
    }
    return identifiers;
  }

  // MockIndexSchema returns the alias as its identifier; use the real map.
  void UseRealIdentifiers() {
    ON_CALL(*index_schema_, GetIdentifier(::testing::_))
        .WillByDefault([this](absl::string_view alias) {
          return index_schema_->IndexSchema::GetIdentifier(alias);
        });
  }

  void AddTextField(absl::string_view alias, absl::string_view identifier,
                    bool with_suffix_trie) {
    VMSDK_EXPECT_OK(index_schema_->AddIndex(
        alias, identifier,
        std::make_shared<indexes::Text>(
            CreateTextIndexProto(with_suffix_trie, /*no_stem=*/false,
                                 /*weight=*/1.0),
            text_index_schema_)));
  }

  std::shared_ptr<MockIndexSchema> index_schema_;
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
};

// For each filter, the coordinator's parse and the shard's decode read the same
// identifiers. Each alias added here differs from its identifier, and
// `title_id` is both an identifier and another field's alias.
TEST_F(SearchConverterTest, ShardFilterIdentifiersMatchCoordinatorParse) {
  UseRealIdentifiers();
  AddTextField("title", "title_id", /*with_suffix_trie=*/true);
  AddTextField("title2", "title_id", /*with_suffix_trie=*/true);
  AddTextField("title_id", "swap_id", /*with_suffix_trie=*/true);
  AddTextField("plain", "plain_id", /*with_suffix_trie=*/false);
  VMSDK_EXPECT_OK(index_schema_->AddIndex(
      "tag", "tag_id", std::make_shared<indexes::Tag>(CreateTagIndexProto())));
  VMSDK_EXPECT_OK(index_schema_->AddIndex(
      "n", "n_id",
      std::make_shared<indexes::Numeric>(CreateNumericIndexProto())));

  const std::vector<std::pair<std::string, std::vector<std::string>>> cases = {
      {"@title:hello", {"title_id"}},
      {"-@title:hello", {"title_id"}},
      {"@title2:hel*", {"title_id"}},
      {"@title_id:%helo%", {"swap_id"}},
      {"hello",
       {"text_a", "text_b", "text_c", "title_id", "swap_id", "plain_id"}},
      {"*llo", {"text_a", "text_b", "text_c", "title_id", "swap_id"}},
      {"@n:[1 2]", {"n_id"}},
      {"@tag:{a} | @title:\"hello world\"", {"tag_id", "title_id"}},
  };
  for (const auto& [filter, expected] : cases) {
    SCOPED_TRACE(filter);
    TextParsingOptions options;
    auto parsed = FilterParser(*index_schema_, filter, options).Parse();
    ASSERT_TRUE(parsed.ok()) << parsed.status();
    EXPECT_THAT(parsed->filter_identifiers,
                UnorderedElementsAreArray(expected));

    UnitTestSearchParameters parameters;
    parameters.index_schema_name = "index_schema_name";
    parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
    parameters.filter_parse_results = std::move(parsed).value();
    UnitTestSearchParameters decoded;
    VMSDK_EXPECT_OK(GRPCSearchRequestToParameters(
        *ParametersToGRPCSearchRequest(parameters), /*context=*/nullptr,
        &decoded));
    EXPECT_THAT(decoded.filter_parse_results.filter_identifiers,
                UnorderedElementsAreArray(expected));
  }
}

// A vector range predicate reads its identifier, not its alias.
TEST_F(SearchConverterTest, VectorRangeRoundTripReportsIdentifierNotAlias) {
  UseRealIdentifiers();
  auto index = indexes::VectorHNSW<float>::Create(
                   CreateHNSWVectorIndexProto(2, data_model::DISTANCE_METRIC_L2,
                                              10, 16, 200, 10),
                   "vec_id", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
                   .value();
  VMSDK_EXPECT_OK(index_schema_->AddIndex("vec", "vec_id", index));
  query::VectorRangePredicate predicate("vec", "vec_id", 1.0, "blob",
                                        std::nullopt, std::nullopt);
  predicate.SetQueryVector(std::string(VectorToStr({0.0f, 0.0f})));
  EXPECT_THAT(RoundTripIdentifiers(predicate), UnorderedElementsAre("vec_id"));
}

// The filter a coordinator sends as text, and the two ways a shard can read it.
class FilterInputTest : public SearchConverterTest {
 protected:
  using Params = std::vector<std::pair<std::string, std::string>>;

  void SetUp() override {
    SearchConverterTest::SetUp();
    UseRealIdentifiers();
    AddTextField("title", "title_id", /*with_suffix_trie=*/true);
    VMSDK_EXPECT_OK(index_schema_->AddIndex(
        "tag", "tag_id",
        std::make_shared<indexes::Tag>(CreateTagIndexProto())));
    auto index = indexes::VectorHNSW<float>::Create(
        CreateHNSWVectorIndexProto(2, data_model::DISTANCE_METRIC_L2, 10, 16,
                                   200, 10),
        "vec_id", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0);
    VMSDK_EXPECT_OK(index);
    VMSDK_EXPECT_OK(index_schema_->AddIndex("vec", "vec_id", *index));
  }

  // The request a coordinator sends for `query`.
  std::unique_ptr<SearchIndexPartitionRequest> Request(
      absl::string_view query, const Params& params = {},
      const TextParsingOptions& options = {}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema = index_schema_;
    parameters.index_schema_name = "index_schema_name";
    parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
    parameters.verbatim = options.verbatim;
    parameters.inorder = options.inorder;
    parameters.slop = options.slop;
    parameters.parse_vars.query_string = query;
    for (const auto& [name, value] : params) {
      parameters.parse_vars.params.emplace(
          name, std::make_pair(0, absl::string_view(value)));
    }
    VMSDK_EXPECT_OK(parameters.PreParseQueryString());
    VMSDK_EXPECT_OK(parameters.PostParseQueryString());
    if (parameters.filter_parse_results.root_predicate) {
      parameters.CaptureFilterInput();
    }
    return ParametersToGRPCSearchRequest(parameters);
  }

  static absl::Status Decode(const SearchIndexPartitionRequest& request,
                             UnitTestSearchParameters& shard) {
    SearchIndexPartitionRequest wire;
    EXPECT_TRUE(wire.ParseFromString(request.SerializeAsString()));
    return GRPCSearchRequestToParameters(wire, /*context=*/nullptr, &shard);
  }

  const std::string blob_{VectorToStr({0.0f, 1.0f})};
};

// The filter text and the predicate tree give a shard the same search.
TEST_F(FilterInputTest, TextAndTreeDecodeAlike) {
  const std::vector<std::pair<std::string, TextParsingOptions>> cases = {
      {"@title:hello", {}},
      {"hello world", {.verbatim = true}},
      {"hello world", {.inorder = true, .slop = 2}},
      {"@title:\"hello world\" | @tag:{a|b*c}", {}},
      {"-@tag:{abc*} @num_field:[1 (2]", {}},
      {"(@title:hel* | %wrld%) => {$weight: 2.5}", {}},
      {"(@title:hello)=>[KNN 5 @vec $q EF_RUNTIME 7]", {}},
      {"@vec:[VECTOR_RANGE $r $q EF_RUNTIME $ef] @tag:{a}", {}},
  };
  options::ScopedMinimumRelease minimum(vmsdk::ValkeyVersion(1, 3, 0));
  for (const auto& [query, options] : cases) {
    SCOPED_TRACE(query);
    auto request =
        Request(query, {{"q", blob_}, {"r", "3.5"}, {"ef", "12"}}, options);
    ASSERT_TRUE(request->has_filter_input());

    UnitTestSearchParameters from_tree;
    auto tree_only = *request;
    tree_only.clear_filter_input();
    ASSERT_TRUE(Decode(tree_only, from_tree).ok());

    UnitTestSearchParameters from_text;
    request->clear_root_filter_predicate();
    request->clear_query_operations();
    ASSERT_TRUE(Decode(*request, from_text).ok());

    const auto& text = from_text.filter_parse_results;
    const auto& tree = from_tree.filter_parse_results;
    ASSERT_NE(text.root_predicate, nullptr);
    EXPECT_EQ(
        PredicateToGRPCPredicate(*text.root_predicate)->SerializeAsString(),
        PredicateToGRPCPredicate(*tree.root_predicate)->SerializeAsString());
    EXPECT_EQ(text.query_operations, tree.query_operations);
    EXPECT_EQ(text.filter_identifiers, tree.filter_identifiers);
    EXPECT_EQ(from_text.has_vector_range, from_tree.has_vector_range);
    EXPECT_EQ(from_text.query, from_tree.query);
    EXPECT_EQ(from_text.k, from_tree.k);
    EXPECT_EQ(from_text.ef, from_tree.ef);
  }
}

// The text holds the filter alone, without KNN.
TEST_F(FilterInputTest, CarriesTheFilterAlone) {
  auto knn =
      Request("(@title:hello)=>[KNN $k @vec $q]", {{"q", blob_}, {"k", "5"}});
  EXPECT_EQ(knn->filter_input().expression(), "(@title:hello)");
  EXPECT_EQ(knn->k(), 5);
  EXPECT_EQ(knn->query(), blob_);

  options::ScopedMinimumRelease minimum(vmsdk::ValkeyVersion(1, 3, 0));
  auto range = Request("@vec:[VECTOR_RANGE 2 $q]", {{"q", blob_}});
  ASSERT_EQ(range->filter_input().params_size(), 1);
  EXPECT_EQ(range->filter_input().params(0).name(), "q");
  EXPECT_EQ(range->filter_input().params(0).value(), blob_);

  EXPECT_FALSE(
      Request("*=>[KNN 5 @vec $q]", {{"q", blob_}})->has_filter_input());
}

// The text decides: a parse error is returned, not hidden by the tree.
TEST_F(FilterInputTest, ReportsAParseError) {
  auto request = Request("@title:hello");
  request->mutable_filter_input()->set_expression("(");
  UnitTestSearchParameters shard;
  const auto status = Decode(*request, shard);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(status.message(),
              ::testing::HasSubstr("Invalid filter expression"));
}

// The shard parses under its own configuration, as if it were the coordinator.
TEST_F(FilterInputTest, ParsesWithTheShardsConfiguration) {
  auto request = Request("@title:'hello world'");
  auto is_phrase = [&] {
    UnitTestSearchParameters shard;
    VMSDK_EXPECT_OK(Decode(*request, shard));
    return shard.filter_parse_results.query_operations &
           QueryOperations::kContainsProximity;
  };
  // The coordinator counted the old rule, so the shard does not.
  const auto usage =
      options::RegisterCompatibilityUsage("ft_search_apostrophe_phrase");
  const auto before = usage->second.load();
  EXPECT_FALSE(is_phrase());
  EXPECT_EQ(usage->second.load(), before);
  // An apostrophe opens a phrase from 1.3.0 on.
  options::ScopedMinimumRelease minimum(vmsdk::ValkeyVersion(1, 3, 0));
  EXPECT_TRUE(is_phrase());
}

// Each of the five text predicate kinds must carry its own field mask across
// the wire *and* report the identifiers that mask selects. Reading the mask off
// the wrong oneof arm yields the default instance (mask 0), which selects
// nothing -- that empty set silently disables the shard-side re-filter and
// re-score in response_generator.cc. A distinct mask per case keeps each
// assertion independently meaningful.

TEST_F(SearchConverterTest, TermRoundTripCarriesIdentifiers) {
  query::TermPredicate predicate(text_index_schema_, kMaskA, "hello",
                                 /*exact=*/false);
  std::unique_ptr<query::Predicate> decoded;
  EXPECT_THAT(RoundTripIdentifiers(predicate, &decoded),
              UnorderedElementsAre("text_a"));
  auto* term = dynamic_cast<query::TermPredicate*>(decoded.get());
  ASSERT_NE(term, nullptr);
  EXPECT_EQ(term->GetFieldMask(), kMaskA);
  EXPECT_EQ(term->GetTextString(), "hello");
}

TEST_F(SearchConverterTest, PrefixRoundTripCarriesIdentifiers) {
  query::PrefixPredicate predicate(text_index_schema_, kMaskB, "hel");
  std::unique_ptr<query::Predicate> decoded;
  EXPECT_THAT(RoundTripIdentifiers(predicate, &decoded),
              UnorderedElementsAre("text_b"));
  auto* prefix = dynamic_cast<query::PrefixPredicate*>(decoded.get());
  ASSERT_NE(prefix, nullptr);
  EXPECT_EQ(prefix->GetFieldMask(), kMaskB);
  EXPECT_EQ(prefix->GetTextString(), "hel");
}

TEST_F(SearchConverterTest, SuffixRoundTripCarriesIdentifiers) {
  query::SuffixPredicate predicate(text_index_schema_, kMaskC, "llo");
  std::unique_ptr<query::Predicate> decoded;
  EXPECT_THAT(RoundTripIdentifiers(predicate, &decoded),
              UnorderedElementsAre("text_c"));
  auto* suffix = dynamic_cast<query::SuffixPredicate*>(decoded.get());
  ASSERT_NE(suffix, nullptr);
  EXPECT_EQ(suffix->GetFieldMask(), kMaskC);
  EXPECT_EQ(suffix->GetTextString(), "llo");
}

TEST_F(SearchConverterTest, InfixRoundTripCarriesIdentifiers) {
  query::InfixPredicate predicate(text_index_schema_, kMaskA | kMaskC, "ell");
  std::unique_ptr<query::Predicate> decoded;
  EXPECT_THAT(RoundTripIdentifiers(predicate, &decoded),
              UnorderedElementsAre("text_a", "text_c"));
  auto* infix = dynamic_cast<query::InfixPredicate*>(decoded.get());
  ASSERT_NE(infix, nullptr);
  EXPECT_EQ(infix->GetFieldMask(), kMaskA | kMaskC);
  EXPECT_EQ(infix->GetTextString(), "ell");
}

TEST_F(SearchConverterTest, FuzzyRoundTripCarriesIdentifiers) {
  query::FuzzyPredicate predicate(text_index_schema_, kMaskA | kMaskB, "helo",
                                  /*distance=*/1);
  std::unique_ptr<query::Predicate> decoded;
  EXPECT_THAT(RoundTripIdentifiers(predicate, &decoded),
              UnorderedElementsAre("text_a", "text_b"));
  auto* fuzzy = dynamic_cast<query::FuzzyPredicate*>(decoded.get());
  ASSERT_NE(fuzzy, nullptr);
  EXPECT_EQ(fuzzy->GetFieldMask(), kMaskA | kMaskB);
  EXPECT_EQ(fuzzy->GetTextString(), "helo");
  EXPECT_EQ(fuzzy->GetDistance(), 1u);
}

// A tree with one non-text leaf produced a non-empty identifier set even while
// the text arms contributed nothing, so mixed trees masked the bug. The union
// must contain both contributions.
TEST_F(SearchConverterTest, PrefixAndNumericRoundTripUnionsIdentifiers) {
  auto numeric_index = index_schema_->GetIndex("num_field").value();
  std::vector<std::unique_ptr<query::Predicate>> children;
  children.push_back(std::make_unique<query::PrefixPredicate>(
      text_index_schema_, kMaskC, "hel"));
  children.push_back(std::make_unique<query::NumericPredicate>(
      dynamic_cast<indexes::Numeric*>(numeric_index.get()), "num_field",
      "num_field", 0.0, true, 10.0, true));
  query::ComposedPredicate predicate(query::LogicalOperator::kAnd,
                                     std::move(children));

  EXPECT_THAT(RoundTripIdentifiers(predicate),
              UnorderedElementsAre("text_c", "num_field"));
}

// All text fields selected at once -- the shape a bare (unqualified) text term
// produces.
TEST_F(SearchConverterTest, PrefixWithAllFieldsMaskSelectsEveryTextField) {
  query::PrefixPredicate predicate(text_index_schema_, kMaskA | kMaskB | kMaskC,
                                   "hel");
  EXPECT_THAT(RoundTripIdentifiers(predicate),
              UnorderedElementsAre("text_a", "text_b", "text_c"));
}

// The FT.HYBRID parser sets SearchParameters::vector_score_only on a VSIM arm
// carrying a FILTER, rewriting the arm into `(<filter>)=>[KNN ...]`. In a
// cluster that arm is rebuilt on the shard from this wire request, and the
// rewritten query string is indistinguishable from a `text=>[KNN ...]` hybrid
// query -- so the flag itself has to cross. Without it the shard overwrites the
// KNN distance in Neighbor::score with BM25 relevance (ApplyHybridTextScore),
// sorts the arm by that relevance (TrimResults), and leaves a post-mutation
// refreshed distance out of the score (ProcessNeighborsForReply).
TEST_F(SearchConverterTest, VectorScoreOnlyRoundTrips) {
  for (bool value : {false, true}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema_name = "index_schema_name";
    parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
    parameters.vector_score_only = value;

    auto request = ParametersToGRPCSearchRequest(parameters);
    ASSERT_NE(request, nullptr);
    EXPECT_EQ(request->vector_score_only(), value);

    UnitTestSearchParameters decoded;
    VMSDK_EXPECT_OK(
        GRPCSearchRequestToParameters(*request, /*context=*/nullptr, &decoded));
    EXPECT_EQ(decoded.vector_score_only, value);
  }
}

// A bare `*` parses to a FilterParseResults with is_match_all set, a null
// root_predicate and query_operations at kNone. It carries no filter_input for
// the shard to parse, so if the flag does not cross the wire the shard sees
// exactly what an absent filter looks like and hands a null predicate to
// EvaluateFilterAsPrimary, which dereferences it (search.cc:335).
TEST_F(SearchConverterTest, IsMatchAllRoundTrips) {
  for (bool value : {false, true}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema_name = "index_schema_name";
    parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
    parameters.filter_parse_results.is_match_all = value;
    // Match-all carries no predicate and no operations; the flag is the only
    // thing distinguishing it from an absent filter.
    ASSERT_EQ(parameters.filter_parse_results.root_predicate, nullptr);

    auto request = ParametersToGRPCSearchRequest(parameters);
    ASSERT_NE(request, nullptr);
    EXPECT_EQ(request->is_match_all(), value);
    EXPECT_FALSE(request->has_root_filter_predicate());

    UnitTestSearchParameters decoded;
    VMSDK_EXPECT_OK(
        GRPCSearchRequestToParameters(*request, /*context=*/nullptr, &decoded));
    EXPECT_EQ(decoded.filter_parse_results.is_match_all, value);
  }
}

TEST_F(SearchConverterTest, ForceContentProcessingRoundTrips) {
  for (bool value : {false, true}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema_name = "index_schema_name";
    parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
    parameters.no_content = true;
    parameters.force_content_processing = value;

    auto request = ParametersToGRPCSearchRequest(parameters);
    ASSERT_NE(request, nullptr);
    EXPECT_EQ(request->force_content_processing(), value);

    UnitTestSearchParameters decoded;
    VMSDK_EXPECT_OK(
        GRPCSearchRequestToParameters(*request, /*context=*/nullptr, &decoded));
    EXPECT_EQ(decoded.force_content_processing, value);
    EXPECT_EQ(decoded.NoProcessingRequired(), !value);
  }
}

// An older coordinator leaves the field unset.
TEST_F(SearchConverterTest, SortByLookupKeyFlagRoundTrips) {
  UnitTestSearchParameters parameters;
  parameters.index_schema_name = "index_schema_name";
  parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
  auto request = ParametersToGRPCSearchRequest(parameters);
  ASSERT_NE(request, nullptr);
  EXPECT_TRUE(request->accepts_sortby_lookup_key());

  UnitTestSearchParameters decoded;
  VMSDK_EXPECT_OK(
      GRPCSearchRequestToParameters(*request, /*context=*/nullptr, &decoded));
  EXPECT_TRUE(decoded.sortby_by_lookup_key);

  request->clear_accepts_sortby_lookup_key();
  UnitTestSearchParameters from_old_coordinator;
  VMSDK_EXPECT_OK(GRPCSearchRequestToParameters(*request, /*context=*/nullptr,
                                                &from_old_coordinator));
  EXPECT_FALSE(from_old_coordinator.sortby_by_lookup_key);
}

TEST_F(SearchConverterTest, EfRuntimePresenceRoundTrips) {
  UnitTestSearchParameters omitted;
  omitted.index_schema_name = "index_schema_name";
  omitted.score_as = vmsdk::MakeUniqueValkeyString("__score");

  auto omitted_request = ParametersToGRPCSearchRequest(omitted);
  ASSERT_NE(omitted_request, nullptr);
  EXPECT_FALSE(omitted_request->has_ef());

  UnitTestSearchParameters decoded_omitted;
  VMSDK_EXPECT_OK(GRPCSearchRequestToParameters(
      *omitted_request, /*context=*/nullptr, &decoded_omitted));
  EXPECT_FALSE(decoded_omitted.ef.has_value());

  UnitTestSearchParameters explicit_value;
  explicit_value.index_schema_name = "index_schema_name";
  explicit_value.score_as = vmsdk::MakeUniqueValkeyString("__score");
  explicit_value.ef = 200;

  auto explicit_request = ParametersToGRPCSearchRequest(explicit_value);
  ASSERT_NE(explicit_request, nullptr);
  ASSERT_TRUE(explicit_request->has_ef());
  EXPECT_EQ(explicit_request->ef(), 200u);

  UnitTestSearchParameters decoded_explicit;
  VMSDK_EXPECT_OK(GRPCSearchRequestToParameters(
      *explicit_request, /*context=*/nullptr, &decoded_explicit));
  EXPECT_EQ(decoded_explicit.ef, 200u);
}

TEST_F(SearchConverterTest, HybridPolicyRoundTrips) {
  for (query::HybridPolicy value :
       {query::HybridPolicy::kAuto, query::HybridPolicy::kBatches,
        query::HybridPolicy::kAdHocBruteForce}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema_name = "index_schema_name";
    parameters.score_as = vmsdk::MakeUniqueValkeyString("__score");
    parameters.hybrid_policy = value;

    auto request = ParametersToGRPCSearchRequest(parameters);
    ASSERT_NE(request, nullptr);

    UnitTestSearchParameters decoded;
    VMSDK_EXPECT_OK(
        GRPCSearchRequestToParameters(*request, /*context=*/nullptr, &decoded));
    EXPECT_EQ(decoded.hybrid_policy, value);
  }
}

TEST_F(SearchConverterTest, RejectsMalformedVectorRangeInputs) {
  auto index = indexes::VectorHNSW<float>::Create(
                   CreateHNSWVectorIndexProto(2, data_model::DISTANCE_METRIC_L2,
                                              10, 16, 200, 10),
                   "vec", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
                   .value();
  VMSDK_EXPECT_OK(index_schema_->AddIndex("vec", "vec", index));
  const std::vector<float> query = {0.0f, 0.0f};
  const std::string valid_query = std::string(VectorToStr(query));
  auto decode = [&](double radius, const std::string& query_blob) {
    Predicate proto;
    auto* vr = proto.mutable_vector_range();
    vr->set_attribute_alias("vec");
    vr->set_radius(radius);
    vr->set_vector_param_name("blob");
    vr->set_query_vector(query_blob);
    absl::flat_hash_set<std::string> identifiers;
    return GRPCPredicateToPredicate(proto, index_schema_, identifiers);
  };

  constexpr double kNaN = std::bit_cast<double>(uint64_t{0x7ff8000000000000});
  constexpr double kNegativeInf =
      std::bit_cast<double>(uint64_t{0xfff0000000000000});
  for (double radius : {kNaN, -1.0, kNegativeInf}) {
    auto result = decode(radius, valid_query);
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument)
        << "radius " << radius;
  }
  for (size_t size :
       {size_t{0}, valid_query.size() - 1, valid_query.size() + 1}) {
    auto result = decode(1.0, std::string(size, '\0'));
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument)
        << "query size " << size;
  }

  constexpr double kPositiveInf =
      std::bit_cast<double>(uint64_t{0x7ff0000000000000});
  auto result = decode(kPositiveInf, valid_query);
  ASSERT_TRUE(result.ok()) << result.status();
  auto* vr = dynamic_cast<query::VectorRangePredicate*>(result->get());
  ASSERT_NE(vr, nullptr);
  EXPECT_EQ(vr->GetRadius(), std::numeric_limits<float>::max());
}

// A per-query VECTOR_RANGE EF_RUNTIME must reach the shard, and its absence
// must stay absent so the shard uses the field's EF_RUNTIME.
TEST_F(SearchConverterTest, VectorRangeEfRuntimeRoundTrips) {
  auto index = indexes::VectorHNSW<float>::Create(
                   CreateHNSWVectorIndexProto(2, data_model::DISTANCE_METRIC_L2,
                                              10, 16, 200, 10),
                   "vec", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
                   .value();
  VMSDK_EXPECT_OK(index_schema_->AddIndex("vec", "vec", index));
  const std::vector<float> query = {0.0f, 0.0f};
  for (const std::optional<size_t> ef :
       {std::optional<size_t>(), std::optional<size_t>(50)}) {
    query::VectorRangePredicate predicate("vec", "vec", 1.0, "blob",
                                          std::nullopt, std::nullopt);
    predicate.SetQueryVector(std::string(VectorToStr(query)));
    predicate.SetEfRuntime(ef);
    auto proto = PredicateToGRPCPredicate(predicate);
    ASSERT_NE(proto, nullptr);
    ASSERT_EQ(proto->vector_range().has_ef_runtime(), ef.has_value());
    if (ef.has_value()) {
      EXPECT_EQ(proto->vector_range().ef_runtime(), *ef);
    }
    std::unique_ptr<query::Predicate> decoded;
    RoundTripIdentifiers(predicate, &decoded);
    auto* vr = dynamic_cast<query::VectorRangePredicate*>(decoded.get());
    ASSERT_NE(vr, nullptr);
    EXPECT_EQ(vr->GetEfRuntime(), ef);
  }
}

// The shard does not range-check a wire EF_RUNTIME, as for KNN: 0 and the
// largest uint32 decode as given and the range search clamps them.
TEST_F(SearchConverterTest, VectorRangeWireEfRuntimeIsClampedNotRejected) {
  auto index = indexes::VectorHNSW<float>::Create(
                   CreateHNSWVectorIndexProto(2, data_model::DISTANCE_METRIC_L2,
                                              10, 16, 200, 10),
                   "vec", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
                   .value();
  VMSDK_EXPECT_OK(index_schema_->AddIndex("vec", "vec", index));
  for (int i = 0; i < 3; ++i) {
    const std::vector<float> vector = {0.1f * i, 0.0f};
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
        *index, StringInternStore::Intern(absl::StrCat("k", i)),
        VectorToStr(vector)));
  }
  const std::vector<float> query = {0.0f, 0.0f};
  for (const uint32_t ef :
       {uint32_t{0}, std::numeric_limits<uint32_t>::max()}) {
    SCOPED_TRACE(absl::StrCat("ef_runtime ", ef));
    Predicate proto;
    auto* vr = proto.mutable_vector_range();
    vr->set_attribute_alias("vec");
    vr->set_radius(1.0);
    vr->set_vector_param_name("blob");
    vr->set_query_vector(std::string(VectorToStr(query)));
    vr->set_ef_runtime(ef);
    absl::flat_hash_set<std::string> identifiers;
    auto predicate =
        GRPCPredicateToPredicate(proto, index_schema_, identifiers);
    ASSERT_TRUE(predicate.ok()) << predicate.status();
    auto* decoded =
        dynamic_cast<query::VectorRangePredicate*>(predicate->get());
    ASSERT_NE(decoded, nullptr);
    EXPECT_EQ(decoded->GetEfRuntime(), std::optional<size_t>(ef));

    UnitTestSearchParameters params;
    params.index_schema = index_schema_;
    params.filter_parse_results.root_predicate = std::move(predicate).value();
    params.has_vector_range = true;
    query::QueryContext query_ctx(*index_schema_,
                                  indexes::scoring::GetScorer(params.scorer));
    vmsdk::ReaderMutexLock lock(&params.index_schema->GetTimeSlicedMutex());
    auto neighbors = query::SearchVectorRangeQuery(params, query_ctx);
    ASSERT_TRUE(neighbors.ok()) << neighbors.status();
    EXPECT_EQ(neighbors->size(), 3u);
  }
}

// Older nodes accept $epsilon values such as inf, nan and 1e40 and forward them
// unchecked. A shard decoding one must answer an HNSW range query exactly.
TEST_F(SearchConverterTest, VectorRangeOutOfRangeEpsilonSearchesExactly) {
  constexpr int kNumKeys = 200;
  auto index = indexes::VectorHNSW<float>::Create(
                   CreateHNSWVectorIndexProto(2, data_model::DISTANCE_METRIC_L2,
                                              kNumKeys, 16, 200, 10),
                   "vec", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
                   .value();
  VMSDK_EXPECT_OK(index_schema_->AddIndex("vec", "vec", index));
  // Squared L2 from the origin: k0..k10 (k10 at 1.0, k11 at 1.21) are within
  // the radius 1.1.
  std::vector<std::string> expected;
  for (int i = 0; i < kNumKeys; ++i) {
    const std::vector<float> vector = {0.1f * i, 0.0f};
    const std::string key = absl::StrCat("k", i);
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
        *index, StringInternStore::Intern(key), VectorToStr(vector)));
    if (i <= 10) {
      expected.push_back(key);
    }
  }
  const std::vector<float> query = {0.0f, 0.0f};
  // Infinity and NaN are built from bits: -ffast-math may fold the
  // std::numeric_limits ones.
  for (const double epsilon :
       {std::bit_cast<double>(uint64_t{0x7FF0000000000000}),
        std::bit_cast<double>(uint64_t{0x7FF8000000000000}), 1e40}) {
    SCOPED_TRACE(absl::StrCat("epsilon ", epsilon));
    Predicate proto;
    auto* vr = proto.mutable_vector_range();
    vr->set_attribute_alias("vec");
    vr->set_radius(1.1);
    vr->set_vector_param_name("blob");
    vr->set_epsilon(epsilon);
    vr->set_query_vector(std::string(VectorToStr(query)));
    absl::flat_hash_set<std::string> identifiers;
    auto predicate =
        GRPCPredicateToPredicate(proto, index_schema_, identifiers);
    ASSERT_TRUE(predicate.ok()) << predicate.status();

    UnitTestSearchParameters params;
    params.index_schema = index_schema_;
    params.filter_parse_results.root_predicate = std::move(predicate).value();
    params.has_vector_range =
        query::CountVectorRangePredicates(
            params.filter_parse_results.root_predicate.get()) > 0;
    query::QueryContext query_ctx(*index_schema_,
                                  indexes::scoring::GetScorer(params.scorer));
    vmsdk::ReaderMutexLock lock(&params.index_schema->GetTimeSlicedMutex());
    auto neighbors = query::SearchVectorRangeQuery(params, query_ctx);
    ASSERT_TRUE(neighbors.ok()) << neighbors.status();
    std::vector<std::string> keys;
    for (const auto& neighbor : *neighbors) {
      keys.emplace_back(neighbor.external_id->Str());
    }
    EXPECT_THAT(keys, ::testing::UnorderedElementsAreArray(expected));
  }
}

}  // namespace

}  // namespace valkey_search::coordinator
