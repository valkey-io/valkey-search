/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/coordinator/search_converter.h"

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "src/commands/filter_parser.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/indexes/index_base.h"
#include "src/indexes/numeric.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/tag.h"
#include "src/indexes/vector_base.h"
#include "src/query/predicate.h"
#include "src/query/search.h"
#include "src/schema_manager.h"
#include "src/valkey_search.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::coordinator {

absl::Status CheckIndexConsistency(
    const IndexFingerprintVersion& expected_fingerprint_version,
    const IndexSchema& schema) {
  if (schema.GetFingerprint() != expected_fingerprint_version.fingerprint() ||
      schema.GetVersion() != expected_fingerprint_version.version()) {
    return absl::FailedPreconditionError("Slot fingerprint mismatch");
  }
  return absl::OkStatus();
}

absl::Status CheckSlotConsistency(uint64_t expected_slot_fingerprint) {
  // use the cached cluster map for now, refreshing the cluster map would need
  // the client to execute commands at that node, will use new core api in the
  // future
  auto cluster_map = ValkeySearch::Instance().GetClusterMap();
  CHECK(cluster_map);
  auto current_node_shard = cluster_map->GetCurrentNodeShard();
  CHECK(current_node_shard);
  if (current_node_shard->slots_fingerprint != expected_slot_fingerprint) {
    return absl::FailedPreconditionError("Slot fingerprint mismatch");
  }
  return absl::OkStatus();
}

absl::Status CheckRequestConsistency(const SearchIndexPartitionRequest& request,
                                     const IndexSchema& schema) {
  VMSDK_RETURN_IF_ERROR(
      CheckIndexConsistency(request.index_fingerprint_version(), schema));
  if (request.enable_consistency()) {
    return CheckSlotConsistency(request.slot_fingerprint());
  }
  return absl::OkStatus();
}

namespace {

absl::Status ValidateVectorRangeRadius(double radius) {
  if (indexes::scoring::IsNaN(radius)) {
    return absl::InvalidArgumentError(
        "VECTOR_RANGE radius is not a valid number");
  }
  if (indexes::scoring::IsNegativeNonZero(radius)) {
    return absl::InvalidArgumentError(
        "VECTOR_RANGE radius must be non-negative");
  }
  return absl::OkStatus();
}

}  // namespace

void SortByToGRPC(const std::optional<query::SortByParameter>& sortby,
                  SearchIndexPartitionRequest* request) {
  if (!sortby.has_value()) {
    return;
  }
  auto* proto = request->mutable_sortby();
  proto->set_field(sortby->field);
  proto->set_order(sortby->order == query::SortOrder::kAscending
                       ? coordinator::SORT_ORDER_ASCENDING
                       : coordinator::SORT_ORDER_DESCENDING);
}

std::optional<query::SortByParameter> SortByFromGRPC(
    const SearchIndexPartitionRequest& request) {
  if (!request.has_sortby()) {
    return std::nullopt;
  }
  query::SortByParameter sortby;
  sortby.field = request.sortby().field();
  sortby.order = request.sortby().order() == coordinator::SORT_ORDER_ASCENDING
                     ? query::SortOrder::kAscending
                     : query::SortOrder::kDescending;
  return sortby;
}

// Exhaustive switch so a newly added ScorerType fails to compile here instead
// of silently reaching the shard as the default scorer.
Scorer ScorerToGRPC(indexes::scoring::ScorerType scorer) {
  switch (scorer) {
    case indexes::scoring::ScorerType::kBm25Std:
      return coordinator::SCORER_BM25STD;
    case indexes::scoring::ScorerType::kTfidf:
      return coordinator::SCORER_TFIDF;
  }
  return coordinator::SCORER_BM25STD;
}

// An unset or unrecognized value (older or newer peer) means the default
// scorer.
indexes::scoring::ScorerType ScorerFromGRPC(Scorer scorer) {
  switch (scorer) {
    case coordinator::SCORER_TFIDF:
      return indexes::scoring::ScorerType::kTfidf;
    default:
      return indexes::scoring::ScorerType::kBm25Std;
  }
}

HybridPolicy HybridPolicyToGRPC(query::HybridPolicy hybrid_policy) {
  switch (hybrid_policy) {
    case query::HybridPolicy::kBatches:
      return coordinator::HYBRID_POLICY_BATCHES;
    case query::HybridPolicy::kAdHocBruteForce:
      return coordinator::HYBRID_POLICY_ADHOC_BF;
    case query::HybridPolicy::kAuto:
      return coordinator::HYBRID_POLICY_AUTO;
  }
  return coordinator::HYBRID_POLICY_AUTO;
}

query::HybridPolicy HybridPolicyFromGRPC(HybridPolicy hybrid_policy) {
  switch (hybrid_policy) {
    case coordinator::HYBRID_POLICY_BATCHES:
      return query::HybridPolicy::kBatches;
    case coordinator::HYBRID_POLICY_ADHOC_BF:
      return query::HybridPolicy::kAdHocBruteForce;
    default:
      return query::HybridPolicy::kAuto;
  }
}

static absl::StatusOr<std::unique_ptr<query::Predicate>> BuildPredicateFromGRPC(
    const Predicate& predicate, std::shared_ptr<IndexSchema> index_schema,
    absl::flat_hash_set<std::string>& attribute_identifiers);

absl::StatusOr<std::unique_ptr<query::Predicate>> GRPCPredicateToPredicate(
    const Predicate& predicate, std::shared_ptr<IndexSchema> index_schema,
    absl::flat_hash_set<std::string>& attribute_identifiers) {
  VMSDK_ASSIGN_OR_RETURN(
      auto result,
      BuildPredicateFromGRPC(predicate, index_schema, attribute_identifiers));
  if (predicate.has_weight()) {
    result->SetWeight(predicate.weight());
  }
  return result;
}

static absl::StatusOr<std::unique_ptr<query::Predicate>> BuildPredicateFromGRPC(
    const Predicate& predicate, std::shared_ptr<IndexSchema> index_schema,
    absl::flat_hash_set<std::string>& attribute_identifiers) {
  switch (predicate.predicate_case()) {
    case Predicate::kTag: {
      VMSDK_ASSIGN_OR_RETURN(
          auto index,
          index_schema->GetIndex(predicate.tag().attribute_alias()));
      if (index->GetIndexerType() != indexes::IndexerType::kTag) {
        return absl::InvalidArgumentError(
            absl::StrCat("`", predicate.tag().attribute_alias(),
                         "` is not indexed as a tag field"));
      }
      VMSDK_ASSIGN_OR_RETURN(
          auto identifier,
          index_schema->GetIdentifier(predicate.tag().attribute_alias()));
      attribute_identifiers.insert(identifier);
      auto tag_index = dynamic_cast<indexes::Tag*>(index.get());

      // Parsing QUERY STRING: raw_tag_string originates from user query.
      // Use FilterParser::ParseQueryTags to ensure consistent parsing with '|'
      // separator (query language OR syntax).
      VMSDK_ASSIGN_OR_RETURN(
          auto parsed_tags,
          FilterParser::ParseQueryTags(predicate.tag().raw_tag_string()));
      auto tag_predicate = std::make_unique<query::TagPredicate>(
          tag_index, predicate.tag().attribute_alias(), identifier,
          predicate.tag().raw_tag_string(), parsed_tags);
      return tag_predicate;
    }
    case Predicate::kNumeric: {
      VMSDK_ASSIGN_OR_RETURN(
          auto index,
          index_schema->GetIndex(predicate.numeric().attribute_alias()));
      if (index->GetIndexerType() != indexes::IndexerType::kNumeric) {
        return absl::InvalidArgumentError(
            absl::StrCat("`", predicate.numeric().attribute_alias(),
                         "` is not indexed as a numeric field"));
      }
      VMSDK_ASSIGN_OR_RETURN(
          auto identifier,
          index_schema->GetIdentifier(predicate.numeric().attribute_alias()));
      attribute_identifiers.insert(identifier);
      auto numeric_index = dynamic_cast<indexes::Numeric*>(index.get());
      auto numeric_predicate = std::make_unique<query::NumericPredicate>(
          numeric_index, predicate.numeric().attribute_alias(), identifier,
          predicate.numeric().start(), predicate.numeric().is_inclusive_start(),
          predicate.numeric().end(), predicate.numeric().is_inclusive_end());
      return numeric_predicate;
    }
    case Predicate::kAnd: {
      std::vector<std::unique_ptr<query::Predicate>> children;
      children.reserve(predicate.and_().children_size());
      for (const auto& child_predicate : predicate.and_().children()) {
        VMSDK_ASSIGN_OR_RETURN(
            auto child, GRPCPredicateToPredicate(child_predicate, index_schema,
                                                 attribute_identifiers));
        children.push_back(std::move(child));
      }
      // Extract slop and inorder if present
      std::optional<uint32_t> slop = std::nullopt;
      bool inorder = false;
      if (predicate.and_().has_slop()) {
        slop = predicate.and_().slop();
      }
      inorder = predicate.and_().inorder();

      return std::make_unique<query::ComposedPredicate>(
          query::LogicalOperator::kAnd, std::move(children), slop, inorder);
    }
    case Predicate::kOr: {
      std::vector<std::unique_ptr<query::Predicate>> children;
      children.reserve(predicate.or_().children_size());
      for (const auto& child_predicate : predicate.or_().children()) {
        VMSDK_ASSIGN_OR_RETURN(
            auto child, GRPCPredicateToPredicate(child_predicate, index_schema,
                                                 attribute_identifiers));
        children.push_back(std::move(child));
      }
      return std::make_unique<query::ComposedPredicate>(
          query::LogicalOperator::kOr, std::move(children));
    }
    case Predicate::kNegate: {
      VMSDK_ASSIGN_OR_RETURN(
          auto predicate,
          GRPCPredicateToPredicate(predicate.negate().predicate(), index_schema,
                                   attribute_identifiers));
      return std::make_unique<query::NegatePredicate>(std::move(predicate));
    }
    case Predicate::kTerm: {
      auto text_index_schema = index_schema->GetTextIndexSchema();
      if (!text_index_schema) {
        return absl::InvalidArgumentError("Index does not have any text field");
      }
      auto identifiers = index_schema->GetTextIdentifiersByFieldMask(
          predicate.term().field_mask());
      attribute_identifiers.insert(identifiers.begin(), identifiers.end());
      return std::make_unique<query::TermPredicate>(
          text_index_schema, predicate.term().field_mask(),
          predicate.term().content(), predicate.term().exact());
    }
    case Predicate::kPrefix: {
      auto text_index_schema = index_schema->GetTextIndexSchema();
      if (!text_index_schema) {
        return absl::InvalidArgumentError("Index does not have any text field");
      }
      auto identifiers = index_schema->GetTextIdentifiersByFieldMask(
          predicate.prefix().field_mask());
      attribute_identifiers.insert(identifiers.begin(), identifiers.end());
      return std::make_unique<query::PrefixPredicate>(
          text_index_schema, predicate.prefix().field_mask(),
          predicate.prefix().content());
    }
    case Predicate::kSuffix: {
      auto text_index_schema = index_schema->GetTextIndexSchema();
      if (!text_index_schema) {
        return absl::InvalidArgumentError("Index does not have any text field");
      }
      auto identifiers = index_schema->GetTextIdentifiersByFieldMask(
          predicate.suffix().field_mask());
      attribute_identifiers.insert(identifiers.begin(), identifiers.end());
      return std::make_unique<query::SuffixPredicate>(
          text_index_schema, predicate.suffix().field_mask(),
          predicate.suffix().content());
    }
    case Predicate::kInfix: {
      auto text_index_schema = index_schema->GetTextIndexSchema();
      if (!text_index_schema) {
        return absl::InvalidArgumentError("Index does not have any text field");
      }
      auto identifiers = index_schema->GetTextIdentifiersByFieldMask(
          predicate.infix().field_mask());
      attribute_identifiers.insert(identifiers.begin(), identifiers.end());
      return std::make_unique<query::InfixPredicate>(
          text_index_schema, predicate.infix().field_mask(),
          predicate.infix().content());
    }
    case Predicate::kFuzzy: {
      auto text_index_schema = index_schema->GetTextIndexSchema();
      if (!text_index_schema) {
        return absl::InvalidArgumentError("Index does not have any text field");
      }
      auto identifiers = index_schema->GetTextIdentifiersByFieldMask(
          predicate.fuzzy().field_mask());
      attribute_identifiers.insert(identifiers.begin(), identifiers.end());
      return std::make_unique<query::FuzzyPredicate>(
          text_index_schema, predicate.fuzzy().field_mask(),
          predicate.fuzzy().content(), predicate.fuzzy().distance());
    }
    case Predicate::kVectorRange: {
      const auto& vr = predicate.vector_range();
      VMSDK_RETURN_IF_ERROR(ValidateVectorRangeRadius(vr.radius()));
      VMSDK_ASSIGN_OR_RETURN(auto identifier,
                             index_schema->GetIdentifier(vr.attribute_alias()));
      VMSDK_ASSIGN_OR_RETURN(auto index,
                             index_schema->GetIndex(vr.attribute_alias()));
      auto* vector_index = dynamic_cast<indexes::VectorBase*>(index.get());
      if (vector_index == nullptr) {
        return absl::InvalidArgumentError(absl::StrCat(
            "'", vr.attribute_alias(), "' is not indexed as a vector field"));
      }
      if (!vector_index->IsValidSizeVector(vr.query_vector())) {
        return absl::InvalidArgumentError(
            absl::StrCat("Vector blob size (", vr.query_vector().size(),
                         ") does not match index dimensions (",
                         vector_index->GetVectorDataSize(), ")"));
      }
      attribute_identifiers.insert(identifier);
      std::optional<std::string> score_as;
      if (vr.has_score_as()) {
        score_as = vr.score_as();
      }
      std::optional<double> epsilon;
      if (vr.has_epsilon()) {
        epsilon = vr.epsilon();
      }
      auto vr_predicate = std::make_unique<query::VectorRangePredicate>(
          vr.attribute_alias(), identifier, vr.radius(), vr.vector_param_name(),
          score_as, epsilon);
      if (!vr.query_vector().empty()) {
        vr_predicate->SetQueryVector(vr.query_vector());
      }
      if (!vr.radius_param_name().empty()) {
        vr_predicate->SetRadiusParamName(vr.radius_param_name());
      }
      // Not range-checked, as KNN's ef is not: the shard clamps it to
      // [1, search.max-nonvector-search-results-fetched], so a coordinator
      // with a different search.max-vector-ef-runtime cannot fail the query.
      if (vr.has_ef_runtime()) {
        vr_predicate->SetEfRuntime(vr.ef_runtime());
      }
      return vr_predicate;
    }
    case Predicate::PREDICATE_NOT_SET:
      return absl::InvalidArgumentError("Predicate not set");
  }
  CHECK(false);
}

absl::Status GRPCSearchRequestToParameters(
    const SearchIndexPartitionRequest& request,
    grpc::CallbackServerContext* context, query::SearchParameters* parameters) {
  parameters->timeout_ms = request.timeout_ms();
  parameters->cancellation_token = cancel::Make(request.timeout_ms(), context);
  parameters->db_num = request.db_num();
  parameters->index_schema_name = request.index_schema_name();
  parameters->attribute_alias = request.attribute_alias();
  VMSDK_ASSIGN_OR_RETURN(parameters->index_schema,
                         SchemaManager::Instance().GetIndexSchema(
                             request.db_num(), request.index_schema_name()));
  if (request.has_score_as()) {
    parameters->score_as = vmsdk::MakeUniqueValkeyString(request.score_as());
  } else {
    VMSDK_ASSIGN_OR_RETURN(parameters->score_as,
                           parameters->index_schema->DefaultReplyScoreAs(
                               request.attribute_alias()));
  }
  parameters->query = request.query();
  parameters->dialect = request.dialect();
  parameters->k = request.k();
  if (request.has_ef()) {
    parameters->ef = request.ef();
  }
  parameters->limit = query::LimitParameter{request.limit().first_index(),
                                            request.limit().number()};
  parameters->no_content = request.no_content();
  parameters->force_content_processing = request.force_content_processing();
  if (request.has_content_limit()) {
    parameters->content_limit = request.content_limit();
  }
  parameters->enable_partial_results = request.enable_partial_results();
  parameters->enable_consistency = request.enable_consistency();
  if (request.has_root_filter_predicate()) {
    VMSDK_ASSIGN_OR_RETURN(
        parameters->filter_parse_results.root_predicate,
        GRPCPredicateToPredicate(
            request.root_filter_predicate(), parameters->index_schema,
            parameters->filter_parse_results.filter_identifiers));
  }
  for (auto& return_parameter : request.return_parameters()) {
    parameters->return_attributes.emplace_back(query::ReturnAttribute(
        vmsdk::MakeUniqueValkeyString(return_parameter.identifier()),
        vmsdk::MakeUniqueValkeyString(return_parameter.alias())));
  }
  parameters->index_fingerprint_version = request.index_fingerprint_version();
  parameters->slot_fingerprint = request.slot_fingerprint();
  parameters->filter_parse_results.query_operations =
      static_cast<QueryOperations>(request.query_operations());
  parameters->filter_parse_results.is_match_all = request.is_match_all();
  parameters->sortby_parameter = SortByFromGRPC(request);
  // Detect VectorRangePredicate nodes in the deserialized predicate tree so the
  // search path can handle single-VR queries. Single-VR model: the matched
  // distance is carried in Neighbor::distance, not a score-slot side channel.
  if (parameters->filter_parse_results.root_predicate) {
    parameters->has_vector_range =
        query::CountVectorRangePredicates(
            parameters->filter_parse_results.root_predicate.get()) > 0;
  }
  parameters->scorer = ScorerFromGRPC(request.scorer());
  parameters->vector_score_only = request.vector_score_only();
  if (request.has_inkeys()) {
    auto& dest = parameters->inkeys.emplace();
    dest.reserve(request.inkeys().keys().size());
    for (const auto& key : request.inkeys().keys()) {
      dest.insert(key);
    }
  }
  parameters->hybrid_policy = HybridPolicyFromGRPC(request.hybrid_policy());
  // A sender that predates `all_content` spelled a whole-record request as
  // "no_content is off and nothing was named", so read that encoding back
  // here. A current sender produces that combination in one case only: a
  // cluster FT.HYBRID whose LOAD needs no fields, which cannot set no_content
  // (see ApplyAggregateProjection in fanout.cc). The shard then fetches the
  // whole record and the coordinator drops it -- wasted work, not a wrong
  // answer.
  parameters->all_content =
      request.all_content() ||
      (!request.no_content() && parameters->return_attributes.empty());
  parameters->sortby_by_lookup_key = request.accepts_sortby_lookup_key();
  return absl::OkStatus();
}

static std::unique_ptr<Predicate> BuildGRPCPredicate(
    const query::Predicate& predicate);

std::unique_ptr<Predicate> PredicateToGRPCPredicate(
    const query::Predicate& predicate) {
  auto proto = BuildGRPCPredicate(predicate);
  if (proto != nullptr) {
    // Carry the query-modifier weight ($weight:N) to the shard so per-shard
    // scoring matches standalone; without this the leaf/group weight is lost.
    proto->set_weight(predicate.GetWeight());
  }
  return proto;
}

static std::unique_ptr<Predicate> BuildGRPCPredicate(
    const query::Predicate& predicate) {
  switch (predicate.GetType()) {
    // TODO: Support CME Fanouts of TextPredicate
    case query::PredicateType::kTag: {
      auto tag_predicate = dynamic_cast<const query::TagPredicate*>(&predicate);
      auto tag_predicate_proto = std::make_unique<Predicate>();
      tag_predicate_proto->mutable_tag()->set_attribute_alias(
          tag_predicate->GetAlias());
      tag_predicate_proto->mutable_tag()->set_raw_tag_string(
          tag_predicate->GetTagString());
      return tag_predicate_proto;
    }
    case query::PredicateType::kNumeric: {
      auto numeric_predicate =
          dynamic_cast<const query::NumericPredicate*>(&predicate);
      auto numeric_predicate_proto = std::make_unique<Predicate>();
      numeric_predicate_proto->mutable_numeric()->set_attribute_alias(
          std::string(numeric_predicate->GetAlias()));
      numeric_predicate_proto->mutable_numeric()->set_start(
          numeric_predicate->GetStart());
      numeric_predicate_proto->mutable_numeric()->set_is_inclusive_start(
          numeric_predicate->IsStartInclusive());
      numeric_predicate_proto->mutable_numeric()->set_end(
          numeric_predicate->GetEnd());
      numeric_predicate_proto->mutable_numeric()->set_is_inclusive_end(
          numeric_predicate->IsEndInclusive());
      return numeric_predicate_proto;
    }
    case query::PredicateType::kComposedAnd: {
      auto and_predicate_proto = std::make_unique<Predicate>();
      auto composed_and_predicate =
          dynamic_cast<const query::ComposedPredicate*>(&predicate);
      for (const auto& child : composed_and_predicate->GetChildren()) {
        auto child_proto = PredicateToGRPCPredicate(*child);
        and_predicate_proto->mutable_and_()->mutable_children()->AddAllocated(
            child_proto.release());
      }
      // Add slop and inorder if present
      if (composed_and_predicate->GetSlop().has_value()) {
        and_predicate_proto->mutable_and_()->set_slop(
            composed_and_predicate->GetSlop().value());
      }
      and_predicate_proto->mutable_and_()->set_inorder(
          composed_and_predicate->GetInorder());
      return and_predicate_proto;
    }
    case query::PredicateType::kComposedOr: {
      auto or_predicate_proto = std::make_unique<Predicate>();
      auto composed_or_predicate =
          dynamic_cast<const query::ComposedPredicate*>(&predicate);
      for (const auto& child : composed_or_predicate->GetChildren()) {
        auto child_proto = PredicateToGRPCPredicate(*child);
        or_predicate_proto->mutable_or_()->mutable_children()->AddAllocated(
            child_proto.release());
      }
      return or_predicate_proto;
    }
    case query::PredicateType::kNegate: {
      auto negate_predicate_proto = std::make_unique<Predicate>();
      auto negate_predicate =
          dynamic_cast<const query::NegatePredicate*>(&predicate);
      negate_predicate_proto->mutable_negate()->set_allocated_predicate(
          PredicateToGRPCPredicate(*negate_predicate->GetPredicate())
              .release());
      return negate_predicate_proto;
    }
    case query::PredicateType::kText: {
      if (auto term = dynamic_cast<const query::TermPredicate*>(&predicate)) {
        auto proto = std::make_unique<Predicate>();
        proto->mutable_term()->set_field_mask(term->GetFieldMask());
        proto->mutable_term()->set_content(std::string(term->GetTextString()));
        proto->mutable_term()->set_exact(term->IsExact());
        return proto;
      } else if (auto prefix =
                     dynamic_cast<const query::PrefixPredicate*>(&predicate)) {
        auto proto = std::make_unique<Predicate>();
        proto->mutable_prefix()->set_field_mask(prefix->GetFieldMask());
        proto->mutable_prefix()->set_content(
            std::string(prefix->GetTextString()));
        return proto;
      } else if (auto suffix =
                     dynamic_cast<const query::SuffixPredicate*>(&predicate)) {
        auto proto = std::make_unique<Predicate>();
        proto->mutable_suffix()->set_field_mask(suffix->GetFieldMask());
        proto->mutable_suffix()->set_content(
            std::string(suffix->GetTextString()));
        return proto;
      } else if (auto infix =
                     dynamic_cast<const query::InfixPredicate*>(&predicate)) {
        auto proto = std::make_unique<Predicate>();
        proto->mutable_infix()->set_field_mask(infix->GetFieldMask());
        proto->mutable_infix()->set_content(
            std::string(infix->GetTextString()));
        return proto;
      } else if (auto fuzzy =
                     dynamic_cast<const query::FuzzyPredicate*>(&predicate)) {
        auto proto = std::make_unique<Predicate>();
        proto->mutable_fuzzy()->set_field_mask(fuzzy->GetFieldMask());
        proto->mutable_fuzzy()->set_content(
            std::string(fuzzy->GetTextString()));
        proto->mutable_fuzzy()->set_distance(fuzzy->GetDistance());
        return proto;
      }
      return nullptr;
    }
    case query::PredicateType::kNone: {
      return nullptr;
    }
    case query::PredicateType::kVectorRange: {
      auto vr_predicate =
          dynamic_cast<const query::VectorRangePredicate*>(&predicate);
      auto proto = std::make_unique<Predicate>();
      proto->mutable_vector_range()->set_attribute_alias(
          std::string(vr_predicate->GetAlias()));
      proto->mutable_vector_range()->set_radius(vr_predicate->GetRadius());
      proto->mutable_vector_range()->set_vector_param_name(
          std::string(vr_predicate->GetVectorParamName()));
      if (vr_predicate->GetScoreAs().has_value()) {
        proto->mutable_vector_range()->set_score_as(
            vr_predicate->GetScoreAs().value());
      }
      if (vr_predicate->GetEpsilon().has_value()) {
        proto->mutable_vector_range()->set_epsilon(
            vr_predicate->GetEpsilon().value());
      }
      proto->mutable_vector_range()->set_query_vector(
          std::string(vr_predicate->GetQueryVector()));
      if (!vr_predicate->GetRadiusParamName().empty()) {
        proto->mutable_vector_range()->set_radius_param_name(
            std::string(vr_predicate->GetRadiusParamName()));
      }
      if (vr_predicate->GetEfRuntime().has_value()) {
        proto->mutable_vector_range()->set_ef_runtime(
            vr_predicate->GetEfRuntime().value());
      }
      return proto;
    }
  }
  CHECK(false);
}

std::unique_ptr<SearchIndexPartitionRequest> ParametersToGRPCSearchRequest(
    const query::SearchParameters& parameters) {
  auto request = std::make_unique<SearchIndexPartitionRequest>();
  request->set_db_num(parameters.db_num);
  request->set_index_schema_name(parameters.index_schema_name);
  request->set_attribute_alias(parameters.attribute_alias);
  request->set_score_as(vmsdk::ToStringView(parameters.score_as.get()));
  request->set_query(parameters.query);
  request->set_dialect(parameters.dialect);
  request->set_k(parameters.k);
  if (parameters.ef.has_value()) {
    request->set_ef(parameters.ef.value());
  }
  request->mutable_limit()->set_first_index(parameters.limit.first_index);
  request->mutable_limit()->set_number(parameters.limit.number);
  request->set_timeout_ms(parameters.timeout_ms);
  request->set_no_content(parameters.no_content);
  request->set_force_content_processing(!parameters.NoProcessingRequired());
  request->set_all_content(parameters.all_content);
  request->set_accepts_sortby_lookup_key(true);
  if (parameters.content_limit.has_value()) {
    request->set_content_limit(*parameters.content_limit);
  }
  request->set_enable_partial_results(parameters.enable_partial_results);
  request->set_enable_consistency(parameters.enable_consistency);
  if (parameters.filter_parse_results.root_predicate != nullptr) {
    auto predicate = PredicateToGRPCPredicate(
        *parameters.filter_parse_results.root_predicate);
    if (predicate != nullptr) {
      request->mutable_root_filter_predicate()->Swap(predicate.get());
    }
  } else {
    request->clear_root_filter_predicate();
  }
  for (const auto& return_attribute : parameters.return_attributes) {
    auto return_parameter = request->add_return_parameters();
    return_parameter->set_identifier(
        vmsdk::ToStringView(return_attribute.identifier.get()));
    // The receiving node consumes this as `attribute_alias` and uses it to look
    // up the index to fetch from. It must therefore be the *source* attribute
    // alias, never the (possibly renamed) output alias -- otherwise a rename
    // onto the name of another declared field would fetch that other field.
    // The output alias never crosses the wire: the requesting node labels the
    // reply from its own copy of `return_attributes`.
    return_parameter->set_alias(
        vmsdk::ToStringView(return_attribute.attribute_alias
                                ? return_attribute.attribute_alias.get()
                                : return_attribute.identifier.get()));
  }
  *request->mutable_index_fingerprint_version() =
      parameters.index_fingerprint_version;
  request->set_slot_fingerprint(parameters.slot_fingerprint);
  request->set_query_operations(
      static_cast<uint64_t>(parameters.filter_parse_results.query_operations));
  request->set_is_match_all(parameters.filter_parse_results.is_match_all);
  SortByToGRPC(parameters.sortby_parameter, request.get());
  request->set_scorer(ScorerToGRPC(parameters.scorer));
  request->set_vector_score_only(parameters.vector_score_only);
  if (parameters.inkeys.has_value()) {
    auto* inkeys_filter = request->mutable_inkeys();
    for (const auto& key : *parameters.inkeys) {
      inkeys_filter->add_keys(key);
    }
  }
  request->set_hybrid_policy(HybridPolicyToGRPC(parameters.hybrid_policy));
  return request;
}

}  // namespace valkey_search::coordinator
