package com.db.macs3.ecomms.spectre.bq;

import com.db.macs3.ecomms.spectre.constants.BqColumns;
import com.db.macs3.ecomms.spectre.model.view.FeatureDecisionRow;
import com.db.macs3.ecomms.spectre.util.RowReaders;
import org.apache.spark.sql.Row;

import java.io.Serial;
import java.io.Serializable;

/**
 * Converts one Spark {@link Row} of {@code vw_src_msg_lexicon_decision_mapping}
 * query results into a {@link FeatureDecisionRow}.
 *
 * <p>Kept as a small, standalone, side-effect-free function specifically so
 * the mapping from BQ column name to {@link FeatureDecisionRow} field is in
 * exactly one place (see {@code BqColumns.View} for the column name
 * constants this reads by) — every other class works with
 * {@link FeatureDecisionRow} directly and has no knowledge of the
 * underlying column names at all.
 *
 * <p><b>Not every column is STRING:</b> {@code dataset_partition}/{@code feature_partition_value} are DATE,
 * {@code feature_id}/{@code policy_id} are LONG (INTEGER) and {@code is_noise_reduction} is BOOLEAN. {@link RowReaders#getDateOrNull},
 * {@link RowReaders#getLongOrNull} and {@link RowReaders#getBooleanOrDefault} read those four; every other column is
 * STRING and uses {@link RowReaders#getStringOrNull}.
 */
public final class ViewRowConverter implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private ViewRowConverter() {
    }

    public static FeatureDecisionRow fromRow(Row row) {
        return fromRow(row, null);
    }

    /**
     * @param definitionsByKey key -> {@code feature_definition} JSON for rows that carry
     *                         {@code feature_definition_key} instead of the JSON (see {@code FeatureSetLayout});
     *                         null reads the JSON column directly
     * @throws IllegalStateException when a row's key is not in {@code definitionsByKey}
     */
    public static FeatureDecisionRow fromRow(Row row, java.util.Map<Integer, String> definitionsByKey) {
        return new FeatureDecisionRow(
                RowReaders.getStringOrNull(row, BqColumns.View.PROCESS_ID),
                RowReaders.getStringOrNull(row, BqColumns.View.MESSAGE_ID),
                RowReaders.getDateOrNull(row, BqColumns.View.DATASET_PARTITION),
                RowReaders.getStringOrNull(row, BqColumns.View.FEATURE_TAGGING_TYPE),
                RowReaders.getStringOrNull(row, BqColumns.View.FEATURE_TYPE),
                RowReaders.getLongOrNull(row, BqColumns.View.FEATURE_ID),
                RowReaders.getStringOrNull(row, BqColumns.View.FEATURE_NAME),
                RowReaders.getStringOrNull(row, BqColumns.View.SUB_FEATURE_TYPE),
                RowReaders.getStringOrNull(row, BqColumns.View.FEATURES_TO_APPLY),
                RowReaders.getLongOrNull(row, BqColumns.View.FEATURES_TO_APPLY_ID),
                RowReaders.getBooleanOrDefault(row, BqColumns.View.IS_NOISE_REDUCTION),
                RowReaders.getStringOrNull(row, BqColumns.View.OPERATOR),
                featureDefinition(row, definitionsByKey),
                RowReaders.getDateOrNull(row, BqColumns.View.FEATURE_PARTITION_VALUE),
                RowReaders.getLongAsStringOrNull(row, BqColumns.View.POLICY_ENGINE_ID),
                RowReaders.getLongOrNull(row, BqColumns.View.POLICY_ID),
                RowReaders.getStringOrNull(row, BqColumns.View.POLICY_NAME)
        );
    }

    private static String featureDefinition(Row row, java.util.Map<Integer, String> definitionsByKey) {
        if (definitionsByKey != null && RowReaders.hasNonNullField(row, BqColumns.View.FEATURE_DEFINITION_KEY)) {
            Integer key = row.getAs(BqColumns.View.FEATURE_DEFINITION_KEY);
            String definition = definitionsByKey.get(key);
            if (definition == null) {
                throw new IllegalStateException("Unknown " + BqColumns.View.FEATURE_DEFINITION_KEY + " " + key);
            }
            return definition; // the broadcast map's own instance: shared by every row of this definition
        }
        return RowReaders.getStringOrNull(row, BqColumns.View.FEATURE_DEFINITION);
    }
}
