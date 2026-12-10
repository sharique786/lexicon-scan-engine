package com.db.macs3.ecomms.spectre.decision;

import com.db.macs3.ecomms.spectre.constants.BqColumns;
import com.db.macs3.ecomms.spectre.model.decision.FeatureGroup;
import com.db.macs3.ecomms.spectre.model.decision.GroupEvaluationResult;
import com.db.macs3.ecomms.spectre.model.decision.MessageEvaluationResult;
import com.db.macs3.ecomms.spectre.model.match.AreaMatch;
import com.db.macs3.ecomms.spectre.model.match.MatchArea;
import com.db.macs3.ecomms.spectre.model.match.TermMatchResult;
import com.db.macs3.ecomms.spectre.model.view.FeatureDecisionRow;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Evaluates one message's ordered {@link FeatureGroup}s (see
 * {@code FeatureGroupingService}) against the decision tree: NoiseReduction
 * → Disclaimer → Lexicon ordering, a noise-reduction short-circuit rule, and
 * disclaimer-precedence suppression.
 *
 * <h2>Policies: one independent decision tree each</h2>
 * <p>Groups are scoped to a {@code policy_id} (see {@code FeatureGroupingService}), and each policy is evaluated as
 * its own tree: a NoiseReduction hit stops only the rest of THAT policy, and a disclaimer suppresses only Lexicon
 * matches of THAT policy. Other policies of the same message are always evaluated. A lexicon used by several
 * policies is scanned once per message and its result reused.
 *
 * <h2>Noise reduction: evaluated group-by-group, short-circuits (within its policy) on first hit</h2>
 * <p>Each NoiseReduction-category group is evaluated independently, using
 * ONLY its own {@link FeatureGroup#getOperator()} across its own members —
 * there is no additional combination operator ACROSS different
 * {@code featureId}s. Groups are evaluated in order; the moment any one of
 * them is a hit, evaluation of that POLICY stops immediately — its further
 * NoiseReduction groups, its Disclaimer group, and its Lexicon groups are simply never
 * evaluated, not evaluated-and-ignored.
 *
 * <h2>Disclaimer: a precedence lexicon</h2>
 * <p>Disclaimer is a Hyperscan-scanned feature like any other lexicon (ordinary bundle, ordinary scan), processed before
 * the standard Lexicon groups. Its matches suppress overlapping Lexicon matches — full containment only (a Lexicon match is
 * suppressed only when ENTIRELY inside a disclaimer match's span, never on partial overlap), and only within the SAME area
 * (subject-vs-subject, body-vs-body, or the SAME attachment's content; indices from different areas are unrelated coordinate
 * spaces). The disclaimer hit itself is not suppressed and is reported in the detail tables by {@code OutputRowBuilder}.
 */
public final class DecisionTreeEvaluator {

    /**
     * Scans one {@link FeatureDecisionRow} (one lexicon feature applied to
     * one message) and returns every term match found, across whatever
     * areas that row's {@code feature_definition.body.scope} covers. Left
     * as a caller-supplied function so decision-tree ORDERING/SHORT-CIRCUIT/
     * SUPPRESSION logic can be tested independently of Hyperscan/GCS — see
     * {@code FeatureScanOrchestrator} for the real, Spark-facing implementation.
     */
    @FunctionalInterface
    public interface FeatureRowScanner {
        List<TermMatchResult> scan(FeatureDecisionRow row);
    }

    private DecisionTreeEvaluator() {
    }

    /**
     * @param messageId     the message being evaluated, for the result's identity
     * @param orderedGroups from {@code FeatureGroupingService.groupAndOrder} — within each policy, MUST already
     *                      be in NoiseReduction → Disclaimer → Lexicon order; this method
     *                      does not re-sort
     * @param scanner       scans one row on demand
     */
    public static MessageEvaluationResult evaluate(String messageId, List<FeatureGroup> orderedGroups,
                                                   FeatureRowScanner scanner) {
        List<GroupEvaluationResult> evaluatedGroups = new ArrayList<>();
        // One entry per policy_id (null is a valid key: rows without a policy form one policy).
        Map<Long, PolicyState> policies = new LinkedHashMap<>();
        FeatureRowScanner memoScanner = memoizing(scanner);

        for (FeatureGroup group : orderedGroups) {
            PolicyState policy = policies.computeIfAbsent(group.getPolicyId(), k -> new PolicyState());
            if (policy.shortCircuited) {
                // A NoiseReduction hit earlier in THIS policy: its remaining groups are never evaluated. Other
                // policies are unaffected and continue below.
                continue;
            }
            GroupEvaluationResult groupResult = evaluateGroup(group, memoScanner);
            evaluatedGroups.add(groupResult);

            if (group.isNoiseReduction() && groupResult.isHit()) {
                policy.shortCircuited = true;
            } else if (group.isDisclaimer()) {
                policy.disclaimerMatches.addAll(flatten(groupResult));
            }
        }

        // Suppression is per policy: a disclaimer only suppresses Lexicon matches of its own policy.
        Map<Long, List<TermMatchResult>> finalByFeatureId = new LinkedHashMap<>();
        List<TermMatchResult> allDisclaimerMatches = new ArrayList<>();
        int totalSuppressed = 0;
        for (PolicyState policy : policies.values()) {
            allDisclaimerMatches.addAll(policy.disclaimerMatches);
        }
        for (GroupEvaluationResult groupResult : evaluatedGroups) {
            FeatureGroup group = groupResult.getGroup();
            if (group.isNoiseReduction() || group.isDisclaimer()) {
                continue;
            }
            List<AreaMatch> disclaimerSpans = flattenSpans(policies.get(group.getPolicyId()).disclaimerMatches);
            Suppression suppression = suppressDisclaimerOverlaps(flatten(groupResult), disclaimerSpans);
            totalSuppressed += suppression.suppressedCount();
            groupResult.setSurvivingLexiconMatches(suppression.kept());
            if (!suppression.kept().isEmpty()) {
                // The same feature_id can be evaluated under several policies: keep each term once.
                mergeByTermId(finalByFeatureId.computeIfAbsent(group.getFeatureId(), k -> new ArrayList<>()),
                        suppression.kept());
            }
        }

        boolean anyShortCircuited = policies.values().stream().anyMatch(p -> p.shortCircuited);
        return new MessageEvaluationResult(messageId, evaluatedGroups, anyShortCircuited, allDisclaimerMatches,
                finalByFeatureId, totalSuppressed);
    }

    /** Per-policy decision-tree state. */
    private static final class PolicyState {
        private boolean shortCircuited;
        private final List<TermMatchResult> disclaimerMatches = new ArrayList<>();
    }

    private static void mergeByTermId(List<TermMatchResult> target, List<TermMatchResult> additions) {
        for (TermMatchResult addition : additions) {
            if (target.stream().noneMatch(existing -> existing.getTermId().equals(addition.getTermId()))) {
                target.add(addition);
            }
        }
    }

    /**
     * The same lexicon can be a member of several policies' groups. Its scan result depends only on the message and
     * the row's lexicon/definition, so it is scanned once per message and reused — without this a lexicon applied
     * under N policies would be scanned N times.
     */
    private static FeatureRowScanner memoizing(FeatureRowScanner scanner) {
        Map<ScanKey, List<TermMatchResult>> cache = new HashMap<>();
        return row -> {
            ScanKey key = new ScanKey(row.getFeaturesToApply(), row.getFeaturesToApplyId(), row.getFeatureDefinitionJson());
            List<TermMatchResult> cached = cache.get(key);
            if (cached == null) {
                cached = scanner.scan(row);
                cached = cached == null ? List.of() : cached;
                cache.put(key, cached);
            }
            return cached;
        };
    }

    private record ScanKey(String featuresToApply, Long featuresToApplyId, String featureDefinitionJson) {
    }

    private static List<AreaMatch> flattenSpans(List<TermMatchResult> termMatches) {
        List<AreaMatch> spans = new ArrayList<>();
        for (TermMatchResult termMatch : termMatches) {
            spans.addAll(termMatch.getMatches());
        }
        return spans;
    }

    // ── Group evaluation ─────────────────────────────────────────────────────

    private static GroupEvaluationResult evaluateGroup(FeatureGroup group, FeatureRowScanner scanner) {
        Map<FeatureDecisionRow, List<TermMatchResult>> memberMatches = new LinkedHashMap<>();
        Map<FeatureDecisionRow, Boolean> memberHit = new LinkedHashMap<>();

        for (FeatureDecisionRow member : group.getMembers()) {
            List<TermMatchResult> matches = scanner.scan(member);
            matches = matches == null ? List.of() : matches;
            memberMatches.put(member, matches);
            // minimumHits is informational only for this engine — any match at all, for
            // any term within this member's lexicon, counts as a hit.
            memberHit.put(member, !matches.isEmpty());
        }

        boolean groupHit = resolveGroupHit(group, memberHit);
        return new GroupEvaluationResult(group, memberMatches, memberHit, groupHit);
    }

    /**
     * Resolves a group's overall hit status from its members' individual hit
     * statuses — single-member groups need no operator (that one member's
     * hit status IS the group's); multi-member groups apply
     * {@link FeatureGroup#getOperator()}: OR = any member hit, AND = every
     * member hit.
     */
    private static boolean resolveGroupHit(FeatureGroup group, Map<FeatureDecisionRow, Boolean> memberHit) {
        if (!group.isMultiMember()) {
            return memberHit.values().iterator().next();
        }
        boolean isOr = BqColumns.OPERATOR_OR.equalsIgnoreCase(group.getOperator());
        boolean isAnd = BqColumns.OPERATOR_AND.equalsIgnoreCase(group.getOperator());
        if (!isOr && !isAnd) {
            throw new IllegalStateException(
                    "featureId=" + group.getFeatureId() + " has an unrecognised operator: '" + group.getOperator()
                            + "' — expected OR or AND.");
        }
        if (isOr) {
            return memberHit.values().stream().anyMatch(Boolean::booleanValue);
        }
        return memberHit.values().stream().allMatch(Boolean::booleanValue);
    }

    private static List<TermMatchResult> flatten(GroupEvaluationResult result) {
        List<TermMatchResult> all = new ArrayList<>();
        for (List<TermMatchResult> perMember : result.getMemberMatches().values()) {
            all.addAll(perMember);
        }
        return all;
    }

    // ── Disclaimer-overlap suppression ──────────────────────────────────────

    private static final class Suppression {
        private final List<TermMatchResult> kept;
        private final int suppressedCount;

        Suppression(List<TermMatchResult> kept, int suppressedCount) {
            this.kept = kept;
            this.suppressedCount = suppressedCount;
        }

        List<TermMatchResult> kept() {
            return kept;
        }

        int suppressedCount() {
            return suppressedCount;
        }
    }

    /**
     * Removes any Lexicon-category {@link AreaMatch} that is FULLY CONTAINED
     * within a disclaimer match's span, comparing only within the SAME area
     * (and, for {@code ATTACHMENT}, the same {@code attachmentId} — see
     * class Javadoc). A {@link TermMatchResult} left with zero surviving
     * matches after suppression is dropped entirely, since
     * {@link TermMatchResult} requires at least one match.
     */
    private static Suppression suppressDisclaimerOverlaps(List<TermMatchResult> rawGroupMatches,
                                                          List<AreaMatch> disclaimerSpans) {
        if (disclaimerSpans.isEmpty()) {
            return new Suppression(rawGroupMatches, 0);
        }

        List<TermMatchResult> kept = new ArrayList<>();
        int suppressedCount = 0;

        for (TermMatchResult termMatch : rawGroupMatches) {
            List<AreaMatch> survivingMatches = new ArrayList<>();
            for (AreaMatch lexiconMatch : termMatch.getMatches()) {
                boolean suppressed = disclaimerSpans.stream().anyMatch(disclaimerMatch ->
                        sameAreaScope(lexiconMatch, disclaimerMatch)
                                && lexiconMatch.getSpan().isFullyContainedIn(disclaimerMatch.getSpan()));
                if (suppressed) {
                    suppressedCount++;
                } else {
                    survivingMatches.add(lexiconMatch);
                }
            }
            if (!survivingMatches.isEmpty()) {
                kept.add(new TermMatchResult(termMatch.getTermId(), termMatch.getTermRegexPattern(),
                        termMatch.getTermDescription(), survivingMatches));
            }
        }

        return new Suppression(kept, suppressedCount);
    }

    /**
     * True iff two matches are in the same coordinate space — same area, and same attachment if the area is ATTACHMENT.
     */
    private static boolean sameAreaScope(AreaMatch first, AreaMatch second) {
        if (first.getArea() != second.getArea()) {
            return false;
        }
        if (first.getArea() == MatchArea.ATTACHMENT) {
            return first.getAttachmentId().equals(second.getAttachmentId());
        }
        return true;
    }
}
