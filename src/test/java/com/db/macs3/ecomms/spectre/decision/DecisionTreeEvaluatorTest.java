package com.db.macs3.ecomms.spectre.decision;

import com.db.macs3.ecomms.spectre.model.decision.FeatureGroup;
import com.db.macs3.ecomms.spectre.model.decision.MessageEvaluationResult;
import com.db.macs3.ecomms.spectre.model.match.AreaMatch;
import com.db.macs3.ecomms.spectre.model.match.MatchArea;
import com.db.macs3.ecomms.spectre.model.match.MatchSpan;
import com.db.macs3.ecomms.spectre.model.match.TermMatchResult;
import com.db.macs3.ecomms.spectre.model.view.FeatureDecisionRow;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("DecisionTreeEvaluator")
class DecisionTreeEvaluatorTest {

    private static final LocalDate SOME_DATE = LocalDate.parse("2026-08-16");

    private static FeatureDecisionRow row(String featureId, String featureType, String featuresToApply,
                                           boolean isNoiseReduction, String operator) {
        return new FeatureDecisionRow("proc-1", "msg-101", SOME_DATE, "Lexicon-Tagging",
                featureType, Long.parseLong(featureId), featureId + "-name", "lexicon", featuresToApply,
                isNoiseReduction, operator, "{}", SOME_DATE, "101");
    }

    private static TermMatchResult oneMatch(String termId, MatchArea area, int start, int end, String text) {
        return new TermMatchResult(termId, "pattern-" + termId,
                List.of(new AreaMatch(area, area == MatchArea.ATTACHMENT ? "att-1" : null,
                        new MatchSpan(start, end, text))));
    }

    private static List<TermMatchResult> flattenAll(MessageEvaluationResult r) {
        List<TermMatchResult> all = new ArrayList<>();
        for (var v : r.getFinalLexiconMatchesByFeatureId().values()) all.addAll(v);
        return all;
    }

    @Nested
    @DisplayName("noise-reduction short-circuit")
    class NoiseReductionShortCircuit {

        @Test
        @DisplayName("an OR group with any member hit short-circuits — no later group is even scanned")
        void orGroupHitShortCircuits() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    row("3", "composite", "lex_a", true, "OR"),
                    row("3", "composite", "lex_b", true, "OR"),
                    row("2", "disclaimer", "disc_1", false, null),
                    row("1", "lexicon", "lex_std", false, null)
            ));
            Map<String, List<TermMatchResult>> canned = new HashMap<>();
            canned.put("lex_a", List.of());
            canned.put("lex_b", List.of(oneMatch("lex_b::1", MatchArea.MESSAGE_BODY, 0, 4, "spam")));

            List<String> scannedFeatures = new ArrayList<>();
            DecisionTreeEvaluator.FeatureRowScanner scanner = r -> {
                scannedFeatures.add(r.getFeaturesToApply());
                return canned.getOrDefault(r.getFeaturesToApply(), List.of());
            };

            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-101", groups, scanner);

            assertThat(result.isShortCircuited()).isTrue();
            assertThat(flattenAll(result)).isEmpty();
            assertThat(scannedFeatures).doesNotContain("disc_1", "lex_std");
            assertThat(result.getEvaluatedGroups()).hasSize(1);
        }

        @Test
        @DisplayName("an AND group with only SOME members hit does NOT short-circuit — processing continues")
        void andGroupPartialHitProceeds() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    row("5", "NoiseReduction", "spam_1", true, "AND"),
                    row("5", "NoiseReduction", "spam_2", true, "AND"),
                    row("1", "lexicon", "lex_std", false, null)
            ));
            Map<String, List<TermMatchResult>> canned = new HashMap<>();
            canned.put("spam_1", List.of(oneMatch("spam_1::1", MatchArea.MESSAGE_BODY, 0, 4, "spam")));
            canned.put("spam_2", List.of()); // AND requires BOTH -- group is not a hit
            canned.put("lex_std", List.of(oneMatch("lex_std::1", MatchArea.MESSAGE_BODY, 10, 14, "bomb")));

            DecisionTreeEvaluator.FeatureRowScanner scanner = r -> canned.getOrDefault(r.getFeaturesToApply(), List.of());
            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-102", groups, scanner);

            assertThat(result.isShortCircuited()).isFalse();
            assertThat(flattenAll(result)).hasSize(1);
        }
    }

    @Nested
    @DisplayName("disclaimer-overlap suppression (full containment only)")
    class DisclaimerSuppression {

        @Test
        @DisplayName("a fully-contained match is suppressed; a partially-overlapping one is NOT")
        void fullContainmentOnly() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    row("2", "disclaimer", "disc_1", false, null),
                    row("1", "lexicon", "lex_std", false, null)
            ));
            Map<String, List<TermMatchResult>> canned = new HashMap<>();
            canned.put("disc_1", List.of(oneMatch("disc_1::1", MatchArea.MESSAGE_BODY, 10, 34, "confidential information")));
            canned.put("lex_std", List.of(
                    new TermMatchResult("lex_std::1", "p1", List.of(
                            new AreaMatch(MatchArea.MESSAGE_BODY, null, new MatchSpan(15, 27, "information")))),
                    new TermMatchResult("lex_std::2", "p2", List.of(
                            new AreaMatch(MatchArea.MESSAGE_BODY, null, new MatchSpan(30, 40, "partial"))))));

            DecisionTreeEvaluator.FeatureRowScanner scanner = r -> canned.getOrDefault(r.getFeaturesToApply(), List.of());
            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-103", groups, scanner);

            assertThat(flattenAll(result)).hasSize(1);
            assertThat(flattenAll(result).getFirst().getTermId()).isEqualTo("lex_std::2");
            assertThat(result.getSuppressedLexiconMatchCount()).isEqualTo(1);
        }

        @Test
        @DisplayName("a disclaimer match in SUBJECT does not suppress a lexicon match at the same " +
                     "numeric indices in MESSAGE_BODY — different coordinate spaces")
        void doesNotCrossAreaBoundaries() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    row("2", "disclaimer", "disc_1", false, null),
                    row("1", "lexicon", "lex_std", false, null)
            ));
            Map<String, List<TermMatchResult>> canned = new HashMap<>();
            canned.put("disc_1", List.of(oneMatch("disc_1::1", MatchArea.SUBJECT, 0, 10, "disclaimer")));
            canned.put("lex_std", List.of(oneMatch("lex_std::1", MatchArea.MESSAGE_BODY, 0, 10, "disclaimer")));

            DecisionTreeEvaluator.FeatureRowScanner scanner = r -> canned.getOrDefault(r.getFeaturesToApply(), List.of());
            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-104", groups, scanner);

            assertThat(flattenAll(result)).hasSize(1);
        }

        @Test
        @DisplayName("finalLexiconMatchesByFeatureId preserves per-group structure, needed to rebuild " +
                     "which evaluated group each surviving match belongs to")
        void preservesPerGroupStructure() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    row("1", "lexicon", "lex_a", false, null),
                    row("4", "lexicon", "lex_b", false, null)
            ));
            Map<String, List<TermMatchResult>> canned = Map.of(
                    "lex_a", List.of(oneMatch("lex_a::1", MatchArea.MESSAGE_BODY, 0, 4, "bomb")),
                    "lex_b", List.of(oneMatch("lex_b::1", MatchArea.MESSAGE_BODY, 10, 14, "riot")));
            DecisionTreeEvaluator.FeatureRowScanner scanner = r -> canned.getOrDefault(r.getFeaturesToApply(), List.of());
            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-105", groups, scanner);

            assertThat(result.getFinalLexiconMatchesByFeatureId()).containsKeys(1L, 4L);
            assertThat(result.getFinalLexiconMatchesByFeatureId().get(1L).getFirst().getTermId()).isEqualTo("lex_a::1");
            assertThat(result.getFinalLexiconMatchesByFeatureId().get(4L).getFirst().getTermId()).isEqualTo("lex_b::1");
        }
    }

    // ── policy_id scoping ───────────────────────────────────────────────────

    private static FeatureDecisionRow policyRow(long policyId, long featureId, String featureType, long lexiconId,
                                                boolean isNoiseReduction, String operator) {
        String lexicon = "lex_" + lexiconId;
        return new FeatureDecisionRow("proc-1", "msg-1", SOME_DATE, "Lexicon-Tagging", featureType, featureId,
                "f" + featureId, "lexicon", lexicon, lexiconId, isNoiseReduction, operator,
                "{\"lexicon\":\"" + lexicon + "\"}", SOME_DATE, "101", policyId, "policy-" + policyId);
    }

    @Nested
    @DisplayName("policy_id: each policy is its own decision tree")
    class PolicyScoping {

        // The example from the requirement (message 1). The xyz row's feature_id is 13 here: with feature_id 10 it
        // would contradict policy 101's other feature-10 rows (is_noise_reduction Y, operator AND).
        private List<FeatureDecisionRow> message1Rows() {
            return List.of(
                    policyRow(100, 10, "NoiseReduction", 10, true, null),
                    policyRow(100, 11, "lexicon", 11, false, null),
                    policyRow(101, 10, "NoiseReduction", 10, true, "AND"),
                    policyRow(101, 10, "NoiseReduction", 12, true, "AND"),
                    policyRow(101, 13, "lexicon", 15, false, null));
        }

        @Test
        @DisplayName("a NoiseReduction hit in policy 100 skips only policy 100; policy 101 is still evaluated")
        void noiseHitShortCircuitsOnlyItsOwnPolicy() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(message1Rows());
            Map<String, List<TermMatchResult>> canned = new HashMap<>();
            canned.put("lex_10", List.of(oneMatch("lex_10::1", MatchArea.MESSAGE_BODY, 0, 4, "spam")));
            canned.put("lex_15", List.of(oneMatch("lex_15::1", MatchArea.MESSAGE_BODY, 10, 14, "rate")));
            canned.put("lex_11", List.of(oneMatch("lex_11::1", MatchArea.MESSAGE_BODY, 20, 24, "fix")));
            List<String> scanned = new ArrayList<>();
            DecisionTreeEvaluator.FeatureRowScanner scanner = r -> {
                scanned.add(r.getFeaturesToApply());
                return canned.getOrDefault(r.getFeaturesToApply(), List.of());
            };

            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-1", groups, scanner);

            // Policy 100: NR group (lex_10) hit -> lex_11 never evaluated. Policy 101: NR AND group (lex_10 hit,
            // lex_12 not) is no hit -> its lexicon lex_15 is evaluated.
            assertThat(result.getEvaluatedGroups())
                    .extracting(g -> g.getGroup().getPolicyId() + ":" + g.getGroup().getFeatureId() + ":" + g.isHit())
                    .containsExactly("100:10:true", "101:10:false", "101:13:true");
            assertThat(scanned).doesNotContain("lex_11");
            // lex_10 is a member under both policies but scanned once.
            assertThat(scanned).containsExactly("lex_10", "lex_12", "lex_15");
            assertThat(result.isShortCircuited()).isTrue();
            assertThat(flattenAll(result)).extracting(TermMatchResult::getTermId).containsExactly("lex_15::1");
        }

        @Test
        @DisplayName("the same feature_id under two policies forms two groups (message 2 of the example)")
        void sameFeatureUnderTwoPoliciesIsTwoGroups() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    policyRow(102, 10, "lexicon", 15, false, null),
                    policyRow(100, 10, "lexicon", 10, false, null)));

            assertThat(groups).extracting(FeatureGroup::getPolicyId).containsExactly(100L, 102L);
            assertThat(groups).allSatisfy(g -> assertThat(g.getMembers()).hasSize(1));
            assertThat(groups.getFirst().getPolicyName()).isEqualTo("policy-100");
        }

        @Test
        @DisplayName("groups are ordered by policy, then NoiseReduction -> Disclaimer -> Lexicon within each policy")
        void orderWithinEachPolicy() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    policyRow(200, 1, "lexicon", 1, false, null),
                    policyRow(100, 2, "lexicon", 2, false, null),
                    policyRow(200, 3, "disclaimer", 3, false, null),
                    policyRow(100, 4, "NoiseReduction", 4, true, null)));

            assertThat(groups).extracting(g -> g.getPolicyId() + ":" + g.getFeatureId())
                    .containsExactly("100:4", "100:2", "200:3", "200:1");
        }

        @Test
        @DisplayName("a disclaimer suppresses Lexicon matches of its own policy only")
        void disclaimerSuppressesWithinItsPolicyOnly() {
            List<FeatureGroup> groups = FeatureGroupingService.groupAndOrder(List.of(
                    policyRow(100, 1, "disclaimer", 1, false, null),
                    policyRow(100, 2, "lexicon", 2, false, null),
                    policyRow(101, 3, "lexicon", 3, false, null)));
            Map<String, List<TermMatchResult>> canned = new HashMap<>();
            canned.put("lex_1", List.of(oneMatch("lex_1::1", MatchArea.MESSAGE_BODY, 0, 50, "disclaimer text")));
            canned.put("lex_2", List.of(oneMatch("lex_2::1", MatchArea.MESSAGE_BODY, 5, 10, "inner")));
            canned.put("lex_3", List.of(oneMatch("lex_3::1", MatchArea.MESSAGE_BODY, 5, 10, "inner")));

            MessageEvaluationResult result = DecisionTreeEvaluator.evaluate("msg-1", groups,
                    r -> canned.getOrDefault(r.getFeaturesToApply(), List.of()));

            assertThat(result.getSuppressedLexiconMatchCount()).isEqualTo(1);
            assertThat(result.getFinalLexiconMatchesByFeatureId()).containsOnlyKeys(3L);
            assertThat(result.getEvaluatedGroups().get(1).getSurvivingLexiconMatches()).isEmpty();
            assertThat(result.getEvaluatedGroups().get(2).getSurvivingLexiconMatches()).hasSize(1);
        }
    }
}
