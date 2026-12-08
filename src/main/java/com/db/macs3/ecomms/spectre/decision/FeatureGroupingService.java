package com.db.macs3.ecomms.spectre.decision;

import com.db.macs3.ecomms.spectre.model.decision.FeatureGroup;
import com.db.macs3.ecomms.spectre.model.view.FeatureDecisionRow;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Groups one message's {@link FeatureDecisionRow}s (all sharing one
 * {@code messageId}) by ({@code policyId}, {@code featureId}) into {@link FeatureGroup}s, in the
 * order {@code DecisionTreeEvaluator} must process them: policy by policy (ascending {@code policy_id},
 * null last), and within each policy NoiseReduction groups first, then Disclaimer, then everything else.
 *
 * <p>This class is pure/Spark-agnostic — it operates on plain Java lists, so
 * it can be unit tested directly and called identically whether the caller
 * obtained the per-message row list via a Spark {@code groupByKey}/
 * {@code cogroup} or by any other means.
 */
public final class FeatureGroupingService {

    private FeatureGroupingService() {
    }

    /**
     * Groups {@code rowsForOneMessage} by {@code featureId} and orders the
     * resulting groups for decision-tree processing.
     *
     * @param rowsForOneMessage every {@link FeatureDecisionRow} for a single
     *                          {@code messageId} — behaviour is undefined
     *                          (rows will be silently mixed) if rows for more
     *                          than one message are passed together
     * @return groups in processing order, per policy (ascending {@code policy_id}): every {@code is_noise_reduction=Y}
     * group of that policy first (in the order their {@code featureId} first
     * appeared in {@code rowsForOneMessage}), then every
     * {@code disclaimer}-type group, then every remaining group
     * @throws IllegalArgumentException if a {@code featureId}'s member rows
     *                                  disagree on {@code featureType} or
     *                                  {@code isNoiseReduction} — this would
     *                                  indicate a data-quality problem in the
     *                                  view itself, surfaced loudly rather
     *                                  than silently resolved by picking one
     */
    public static List<FeatureGroup> groupAndOrder(List<FeatureDecisionRow> rowsForOneMessage) {
        if (rowsForOneMessage == null || rowsForOneMessage.isEmpty()) {
            return List.of();
        }

        // Grouped by (policy_id, feature_id): a group is one feature WITHIN one policy, so the same feature_id
        // under two policies forms two independent groups. LinkedHashMap preserves first-seen order, which
        // determines relative ordering WITHIN a processing category below. feature_id stays a LONG (see
        // FeatureDecisionRow) — it matches the output schemas' INTEGER id columns.
        Map<GroupKey, List<FeatureDecisionRow>> byPolicyAndFeature = new LinkedHashMap<>();
        for (FeatureDecisionRow row : rowsForOneMessage) {
            byPolicyAndFeature.computeIfAbsent(new GroupKey(row.getPolicyId(), row.getFeatureId()),
                    k -> new ArrayList<>()).add(row);
        }

        List<FeatureGroup> groups = new ArrayList<>(byPolicyAndFeature.size());
        for (Map.Entry<GroupKey, List<FeatureDecisionRow>> entry : byPolicyAndFeature.entrySet()) {
            groups.add(buildGroup(entry.getKey().featureId(), entry.getValue()));
        }

        // Policies in ascending policy_id order (null last) — the view's collect_list order is not deterministic,
        // so first-seen policy order would vary run to run. Within a policy: NoiseReduction, Disclaimer, the rest.
        groups.sort(Comparator.comparing(FeatureGroup::getPolicyId, Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparingInt(FeatureGroupingService::processingCategory));
        return groups;
    }

    private record GroupKey(Long policyId, Long featureId) {
    }

    private static FeatureGroup buildGroup(Long featureId, List<FeatureDecisionRow> members) {
        FeatureDecisionRow first = members.getFirst();
        validateConsistency(featureId, members, first);

        String operator = members.size() > 1 ? first.getOperator() : null;
        if (members.size() > 1 && (operator == null || operator.isBlank())) {
            throw new IllegalArgumentException(
                    "featureId=" + featureId + " (policy_id=" + first.getPolicyId() + ") has " + members.size()
                            + " member rows but no operator value — an operator is required to combine "
                            + "multiple sub-features.");
        }

        return new FeatureGroup(
                featureId,
                first.getFeatureName(),
                first.getFeatureType(),
                first.isNoiseReduction(),
                operator,
                members,
                first.getPolicyId(),
                first.getPolicyName());
    }

    private static void validateConsistency(Long featureId, List<FeatureDecisionRow> members, FeatureDecisionRow first) {
        for (FeatureDecisionRow row : members) {
            if (!sameValue(row.getFeatureType(), first.getFeatureType())) {
                throw new IllegalArgumentException(
                        "featureId=" + featureId + " (policy_id=" + first.getPolicyId() + ") has inconsistent featureType across its member rows: '"
                                + first.getFeatureType() + "' vs '" + row.getFeatureType() + "'");
            }
            if (row.isNoiseReduction() != first.isNoiseReduction()) {
                throw new IllegalArgumentException(
                        "featureId=" + featureId + " (policy_id=" + first.getPolicyId() + ") has inconsistent is_noise_reduction across its member rows: '"
                                + first.isNoiseReduction() + "' vs '" + row.isNoiseReduction() + "'");
            }
            if (members.size() > 1 && !sameValue(row.getOperator(), first.getOperator())) {
                throw new IllegalArgumentException(
                        "featureId=" + featureId + " (policy_id=" + first.getPolicyId() + ") has inconsistent operator across its member rows: '"
                                + first.getOperator() + "' vs '" + row.getOperator() + "'");
            }
        }
    }

    private static boolean sameValue(String left, String right) {
        return Objects.equals(left, right);
    }

    /**
     * Lower sorts first: 0 = NoiseReduction, 1 = Disclaimer, 2 = everything else (standard Lexicon/Composite).
     */
    private static int processingCategory(FeatureGroup group) {
        if (group.isNoiseReduction()) {
            return 0;
        }
        if (group.isDisclaimer()) {
            return 1;
        }
        return 2;
    }
}
