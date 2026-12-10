package com.db.macs3.ecomms.spectre.model.view;

import com.db.macs3.ecomms.spectre.util.EqualsSupport;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDate;
import java.util.Objects;

/**
 * One row of {@code vw_src_msg_lexicon_decision_mapping} — a single (message_id, feature) pairing the
 * decision engine must evaluate. A message with several applicable features (composite sub-features,
 * standalone lexicons, a disclaimer, NoiseReduction rules) produces several rows sharing one
 * {@code messageId}.
 *
 * <p>{@link Serializable}: the row travels inside Spark's shuffle/join machinery (grouped by
 * {@code messageId} against the AVRO message dataset).
 *
 * <p>Field types mirror the view's column types: {@link #getDatasetPartition}/{@link #getFeaturePartitionValue}
 * are DATE, {@link #getFeatureId} is a LONG (INTEGER) and stays a {@code Long} through
 * {@code FeatureGroup} to the output tables' INTEGER id columns, and {@link #isNoiseReduction} is a BOOLEAN.
 * Every other column is a STRING.
 */
public class FeatureDecisionRow implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String processId;
    private String messageId;
    private LocalDate datasetPartition;
    private String featureTaggingType;
    private String featureType;
    private Long featureId;
    private String featureName;
    private String subFeatureType;
    private String featuresToApply;
    private Long featuresToApplyId;
    private boolean isNoiseReduction;
    private String operator;
    private String featureDefinitionJson;
    private LocalDate featurePartitionValue;
    private String policyEngineId;
    private Long policyId;
    private String policyName;

    /**
     * @param processId             the process run this row belongs to
     * @param messageId             joins to the AVRO message dataset's {@code message_id}
     * @param datasetPartition      the view's own partition column (distinct from the
     *                              Airflow-supplied {@code dataset_partition_value} used to
     *                              query the view — see {@code FeatureDecisionViewReader}); DATE
     * @param featureTaggingType    e.g. {@code "Lexicon-Tagging"} — carried through to
     *                              {@code feature-hit-summary.feature_hit_type} verbatim
     * @param featureType           {@link com.db.macs3.ecomms.spectre.constants.BqColumns.FeatureType} —
     *                              {@code lexicon}, {@code composite}, {@code disclaimer}, or {@code NoiseReduction}
     * @param featureId             groups rows belonging to the same (possibly composite) feature —
     *                              see {@code FeatureGroupingService}; LONG (INTEGER) in the view,
     *                              not STRING
     * @param featureName           the feature's display name (parent name for a composite grouping)
     * @param subFeatureType        non-null (currently always {@code "lexicon"}) when this row is
     *                              one sub-feature of a composite/NoiseReduction grouping
     * @param featuresToApply       the actual lexicon feature name for THIS row — this is what
     *                              gets looked up inside {@code feature_definition.body.lexiconName}
     *                              to resolve the {@code .hdb} filename, NOT {@code featureName}
     *                              (which may be a composite parent's display label)
     * @param isNoiseReduction      the group's {@code is_noise_reduction} flag — a BOOLEAN column
     *                              in the view
     * @param operator              {@code "OR"} / {@code "AND"} / null — combines sibling rows
     *                              sharing the same {@code featureId} (composite/NoiseReduction only)
     * @param featureDefinitionJson raw JSON string — parsed on demand via
     *                              {@link com.db.macs3.ecomms.spectre.model.feature.FeatureDefinition#parse}
     * @param featurePartitionValue the feature-master partition this row was tagged under; DATE
     * @param policyEngineId        the policy engine this feature belongs to
     */
    public FeatureDecisionRow(String processId, String messageId, LocalDate datasetPartition,
                              String featureTaggingType, String featureType, Long featureId,
                              String featureName, String subFeatureType, String featuresToApply,
                              boolean isNoiseReduction, String operator, String featureDefinitionJson,
                              LocalDate featurePartitionValue, String policyEngineId) {
        this(processId, messageId, datasetPartition, featureTaggingType, featureType, featureId, featureName,
                subFeatureType, featuresToApply, null, isNoiseReduction, operator, featureDefinitionJson,
                featurePartitionValue, policyEngineId);
    }

    /**
     * As above, plus {@code featuresToApplyId} — the view's {@code lexicon_features_to_apply_id} (LONG/INTEGER),
     * the id of the lexicon named by {@code featuresToApply}; reported as {@code evaluated_lexicons.id}.
     */
    public FeatureDecisionRow(String processId, String messageId, LocalDate datasetPartition,
                              String featureTaggingType, String featureType, Long featureId,
                              String featureName, String subFeatureType, String featuresToApply,
                              Long featuresToApplyId,
                              boolean isNoiseReduction, String operator, String featureDefinitionJson,
                              LocalDate featurePartitionValue, String policyEngineId) {
        this(processId, messageId, datasetPartition, featureTaggingType, featureType, featureId, featureName,
                subFeatureType, featuresToApply, featuresToApplyId, isNoiseReduction, operator, featureDefinitionJson,
                featurePartitionValue, policyEngineId, null, null);
    }

    /**
     * As above, plus the view's {@code policy_id} (LONG) and {@code policy_name}. Each policy is evaluated as its
     * own decision tree (see {@code DecisionTreeEvaluator}); the same feature can appear under several policies.
     */
    public FeatureDecisionRow(String processId, String messageId, LocalDate datasetPartition,
                              String featureTaggingType, String featureType, Long featureId,
                              String featureName, String subFeatureType, String featuresToApply,
                              Long featuresToApplyId,
                              boolean isNoiseReduction, String operator, String featureDefinitionJson,
                              LocalDate featurePartitionValue, String policyEngineId,
                              Long policyId, String policyName) {
        this.policyId = policyId;
        this.policyName = policyName;
        this.featuresToApplyId = featuresToApplyId;
        this.processId = processId;
        this.messageId = messageId;
        this.datasetPartition = datasetPartition;
        this.featureTaggingType = featureTaggingType;
        this.featureType = featureType;
        this.featureId = featureId;
        this.featureName = featureName;
        this.subFeatureType = subFeatureType;
        this.featuresToApply = featuresToApply;
        this.isNoiseReduction = isNoiseReduction;
        this.operator = operator;
        this.featureDefinitionJson = featureDefinitionJson;
        this.featurePartitionValue = featurePartitionValue;
        this.policyEngineId = policyEngineId;
    }

    public String getProcessId() {
        return processId;
    }

    public void setProcessId(String processId) {
        this.processId = processId;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public LocalDate getDatasetPartition() {
        return datasetPartition;
    }

    public void setDatasetPartition(LocalDate datasetPartition) {
        this.datasetPartition = datasetPartition;
    }

    public String getFeatureTaggingType() {
        return featureTaggingType;
    }

    public void setFeatureTaggingType(String featureTaggingType) {
        this.featureTaggingType = featureTaggingType;
    }

    public String getFeatureType() {
        return featureType;
    }

    public void setFeatureType(String featureType) {
        this.featureType = featureType;
    }

    public Long getFeatureId() {
        return featureId;
    }

    public void setFeatureId(Long featureId) {
        this.featureId = featureId;
    }

    public String getFeatureName() {
        return featureName;
    }

    public void setFeatureName(String featureName) {
        this.featureName = featureName;
    }

    public String getSubFeatureType() {
        return subFeatureType;
    }

    public void setSubFeatureType(String subFeatureType) {
        this.subFeatureType = subFeatureType;
    }

    public String getFeaturesToApply() {
        return featuresToApply;
    }

    public void setFeaturesToApply(String featuresToApply) {
        this.featuresToApply = featuresToApply;
    }

    public Long getFeaturesToApplyId() {
        return featuresToApplyId;
    }

    public void setFeaturesToApplyId(Long featuresToApplyId) {
        this.featuresToApplyId = featuresToApplyId;
    }

    public boolean isNoiseReduction() {
        return isNoiseReduction;
    }

    public void setNoiseReduction(boolean isNoiseReduction) {
        this.isNoiseReduction = isNoiseReduction;
    }

    public String getOperator() {
        return operator;
    }

    public void setOperator(String operator) {
        this.operator = operator;
    }

    public String getFeatureDefinitionJson() {
        return featureDefinitionJson;
    }

    public void setFeatureDefinitionJson(String featureDefinitionJson) {
        this.featureDefinitionJson = featureDefinitionJson;
    }

    public LocalDate getFeaturePartitionValue() {
        return featurePartitionValue;
    }

    public void setFeaturePartitionValue(LocalDate featurePartitionValue) {
        this.featurePartitionValue = featurePartitionValue;
    }

    public String getPolicyEngineId() {
        return policyEngineId;
    }

    public void setPolicyEngineId(String policyEngineId) {
        this.policyEngineId = policyEngineId;
    }

    public Long getPolicyId() {
        return policyId;
    }

    public void setPolicyId(Long policyId) {
        this.policyId = policyId;
    }

    public String getPolicyName() {
        return policyName;
    }

    public void setPolicyName(String policyName) {
        this.policyName = policyName;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || this.getClass() != obj.getClass()) {
            return false;
        }
        FeatureDecisionRow other = (FeatureDecisionRow) obj;
        return isNoiseReduction == other.isNoiseReduction
                && EqualsSupport.fieldsEqual(
                        processId, other.processId, messageId, other.messageId,
                        datasetPartition, other.datasetPartition, featureTaggingType, other.featureTaggingType,
                        featureType, other.featureType, featureId, other.featureId,
                        featureName, other.featureName, subFeatureType, other.subFeatureType,
                        featuresToApply, other.featuresToApply, featuresToApplyId, other.featuresToApplyId, operator, other.operator,
                        featureDefinitionJson, other.featureDefinitionJson,
                        featurePartitionValue, other.featurePartitionValue,
                        policyEngineId, other.policyEngineId, policyId, other.policyId,
                        policyName, other.policyName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(processId, messageId, datasetPartition, featureTaggingType, featureType,
                featureId, featureName, subFeatureType, featuresToApply, featuresToApplyId, isNoiseReduction, operator,
                featureDefinitionJson, featurePartitionValue, policyEngineId, policyId, policyName);
    }

    @Override
    public String toString() {
        return "FeatureDecisionRow[processId=" + processId + ", messageId=" + messageId
                + ", datasetPartition=" + datasetPartition + ", featureTaggingType=" + featureTaggingType
                + ", featureType=" + featureType + ", featureId=" + featureId + ", featureName=" + featureName
                + ", subFeatureType=" + subFeatureType + ", featuresToApply=" + featuresToApply + ", featuresToApplyId=" + featuresToApplyId
                + ", isNoiseReduction=" + isNoiseReduction + ", operator=" + operator
                + ", featureDefinitionJson=" + featureDefinitionJson
                + ", featurePartitionValue=" + featurePartitionValue + ", policyEngineId=" + policyEngineId
                + ", policyId=" + policyId + ", policyName=" + policyName + "]";
    }
}
