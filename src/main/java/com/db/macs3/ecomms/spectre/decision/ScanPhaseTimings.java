package com.db.macs3.ecomms.spectre.decision;

/**
 * Task-local nanosecond totals for each phase of message processing, so a run can report WHERE scan time goes
 * (HTML stripping vs bundle loading vs {@code hs_scan} vs Java term evaluation vs the rest).
 *
 * <p>Plain mutable longs: one instance per Spark task (one partition, one thread), never shared, never serialized.
 * {@code PartitionProcessor} adds the totals to the driver-registered accumulators once, when the task finishes.
 */
public final class ScanPhaseTimings {

    private long prefetchNanos;
    private long convertNanos;
    private long stripNanos;
    private long bundleLoadNanos;
    private long hyperscanNanos;
    private long termEvaluationNanos;
    private long decisionTreeNanos;
    private long outputNanos;
    private long messages;
    private long failedMessages;
    private long featureScans;

    public void addPrefetch(long nanos) { prefetchNanos += nanos; }
    public void addConvert(long nanos) { convertNanos += nanos; }
    void addStrip(long nanos) { stripNanos += nanos; }
    void addBundleLoad(long nanos) { bundleLoadNanos += nanos; }
    void addHyperscan(long nanos) { hyperscanNanos += nanos; }
    void addTermEvaluation(long nanos) { termEvaluationNanos += nanos; }
    void addFeatureScan() { featureScans++; }
    /** Whole {@code DecisionTreeEvaluator.evaluate} call, INCLUDING strip/load/scan/term evaluation. */
    public void addDecisionTree(long nanos) { decisionTreeNanos += nanos; }
    public void addOutput(long nanos) { outputNanos += nanos; }
    public void addMessage(boolean failed) {
        messages++;
        if (failed) {
            failedMessages++;
        }
    }

    public long prefetchNanos() { return prefetchNanos; }
    public long convertNanos() { return convertNanos; }
    public long stripNanos() { return stripNanos; }
    public long bundleLoadNanos() { return bundleLoadNanos; }
    public long hyperscanNanos() { return hyperscanNanos; }
    public long termEvaluationNanos() { return termEvaluationNanos; }
    public long decisionTreeNanos() { return decisionTreeNanos; }
    public long outputNanos() { return outputNanos; }
    public long messages() { return messages; }
    public long failedMessages() { return failedMessages; }
    public long featureScans() { return featureScans; }
}
