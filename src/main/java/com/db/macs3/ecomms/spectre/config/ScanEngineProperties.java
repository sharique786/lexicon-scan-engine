package com.db.macs3.ecomms.spectre.config;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.gliwka.hyperscan.wrapper.CollapsingScanner;

import java.io.Serial;
import java.io.Serializable;

/**
 * Job-infrastructure tuning — the {@code spectre.engine.scan-engine:} block of the {@link DataprocConfig} YAML
 * ({@code --config_file_path}), at the same level as {@code bigquery:}. It used to be the {@code scan-engine:} block
 * of {@code application.yml}; moving it into the per-run config file lets it change without rebuilding the jar.
 *
 * <p>Bound by Jackson through the {@code @JsonProperty} setters (kebab-case keys, e.g. {@code max-tail-chars}). The
 * field initialisers are the defaults for an absent key or an absent block, and equal the values the old
 * {@code application.yml} carried, so a config file without the block behaves as before. An UNKNOWN key in the block
 * fails the config parse ({@link #rejectUnknown}) rather than being silently ignored — a misspelt tuning key would
 * otherwise quietly fall back to its default.
 *
 * <p>Also a Spring bean (see {@code ScanEngineConfiguration}), built from the parsed {@link DataprocConfig}.
 */
public class ScanEngineProperties implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;


    /** {@code max-cached-databases-per-partition}: bundles each partition's own LRU holds — see {@code HyperscanBundleLoader}. */
    private int maxCachedDatabasesPerPartition = 50;

    /**
     * {@code shared-bundle-cache-enabled}: share loaded Hyperscan bundles between all tasks of one executor (see
     * {@code SharedBundleCache}) instead of every task loading its own copy. False restores per-partition loading.
     */
    private boolean sharedBundleCacheEnabled = true;

    /**
     * {@code max-shared-idle-bundles-per-executor}: bundles NO running task uses that an executor keeps open for the
     * next task. Each costs native (off-heap) memory — budget it in {@code spark.executor.memoryOverhead}. Only used
     * when the shared cache is on.
     */
    private int maxSharedIdleBundlesPerExecutor = 32;

    /**
     * {@code sort-partitions-by-feature-set}: sort each partition's messages by their feature set before scanning, so
     * messages needing the same bundles run back to back. Pure ordering — no effect on results.
     */
    private boolean sortPartitionsByFeatureSet = false;

    /**
     * {@code partition-by-feature-set}: range-partition messages by feature set (with {@code message_id} as
     * tie-breaker) before scanning. Costs one extra shuffle of the joined messages — off by default; see
     * {@code FeatureSetLayout}. Pure layout — no effect on results.
     */
    private boolean partitionByFeatureSet = false;

    /**
     * {@code max-tail-chars}: max characters a term ending in {@code .*} (e.g. a disclaimer) is extended by after its
     * matched prefix; the tail otherwise stops at the end of the line — see {@code CollapsingScanner}.
     */
    private int maxTailChars = CollapsingScanner.DEFAULT_MAX_TAIL_CHARS;

    /** {@code created-by}: the identity written to every output/audit row's {@code created_by} column. */
    private String createdBy = "SPECTRE-COMPOSER-SA";

    /**
     * {@code auto-size-bundle-cache}: raise {@code max-cached-databases-per-partition} and
     * {@code max-shared-idle-bundles-per-executor} to the run's largest per-message feature count when that is
     * larger, so a message's bundles never evict each other (see {@code BundleCacheSizing}).
     */
    private boolean autoSizeBundleCache = true;

    /** Target rows per written partition (one staged Avro file) for lexicon-hit-summary and feature-hit-summary. */
    private int bqSummaryRowsPerWritePartition = 50_000;

    /** Target rows per written partition for lexicon-hit-restricted/-unrestricted (larger rows: matched text). */
    private int bqDetailRowsPerWritePartition = 20_000;

    /** Target rows per written partition (one Storage Write API stream) for pipeline_record_audit. */
    private int bqAuditRowsPerWritePartition = 250_000;

    /**
     * Rows above which a message-scale table is written as several load jobs; 0 = always one load job (atomic per
     * table). See {@code BqWritePlan} for the partial-commit trade-off.
     */
    private long bqMaxRowsPerLoadJob = 0;

    public boolean isAutoSizeBundleCache() {
        return autoSizeBundleCache;
    }

    @JsonProperty("auto-size-bundle-cache")
    public void setAutoSizeBundleCache(boolean autoSizeBundleCache) {
        this.autoSizeBundleCache = autoSizeBundleCache;
    }

    public int getBqSummaryRowsPerWritePartition() {
        return bqSummaryRowsPerWritePartition;
    }

    @JsonProperty("bq-summary-rows-per-write-partition")
    public void setBqSummaryRowsPerWritePartition(int bqSummaryRowsPerWritePartition) {
        this.bqSummaryRowsPerWritePartition = bqSummaryRowsPerWritePartition;
    }

    public int getBqDetailRowsPerWritePartition() {
        return bqDetailRowsPerWritePartition;
    }

    @JsonProperty("bq-detail-rows-per-write-partition")
    public void setBqDetailRowsPerWritePartition(int bqDetailRowsPerWritePartition) {
        this.bqDetailRowsPerWritePartition = bqDetailRowsPerWritePartition;
    }

    public int getBqAuditRowsPerWritePartition() {
        return bqAuditRowsPerWritePartition;
    }

    @JsonProperty("bq-audit-rows-per-write-partition")
    public void setBqAuditRowsPerWritePartition(int bqAuditRowsPerWritePartition) {
        this.bqAuditRowsPerWritePartition = bqAuditRowsPerWritePartition;
    }

    public long getBqMaxRowsPerLoadJob() {
        return bqMaxRowsPerLoadJob;
    }

    @JsonProperty("bq-max-rows-per-load-job")
    public void setBqMaxRowsPerLoadJob(long bqMaxRowsPerLoadJob) {
        this.bqMaxRowsPerLoadJob = bqMaxRowsPerLoadJob;
    }

    public int getMaxCachedDatabasesPerPartition() {
        return maxCachedDatabasesPerPartition;
    }

    @JsonProperty("max-cached-databases-per-partition")
    public void setMaxCachedDatabasesPerPartition(int maxCachedDatabasesPerPartition) {
        this.maxCachedDatabasesPerPartition = maxCachedDatabasesPerPartition;
    }

    public boolean isSharedBundleCacheEnabled() {
        return sharedBundleCacheEnabled;
    }

    @JsonProperty("shared-bundle-cache-enabled")
    public void setSharedBundleCacheEnabled(boolean sharedBundleCacheEnabled) {
        this.sharedBundleCacheEnabled = sharedBundleCacheEnabled;
    }

    public int getMaxSharedIdleBundlesPerExecutor() {
        return maxSharedIdleBundlesPerExecutor;
    }

    @JsonProperty("max-shared-idle-bundles-per-executor")
    public void setMaxSharedIdleBundlesPerExecutor(int maxSharedIdleBundlesPerExecutor) {
        this.maxSharedIdleBundlesPerExecutor = maxSharedIdleBundlesPerExecutor;
    }

    public boolean isSortPartitionsByFeatureSet() {
        return sortPartitionsByFeatureSet;
    }

    @JsonProperty("sort-partitions-by-feature-set")
    public void setSortPartitionsByFeatureSet(boolean sortPartitionsByFeatureSet) {
        this.sortPartitionsByFeatureSet = sortPartitionsByFeatureSet;
    }

    public boolean isPartitionByFeatureSet() {
        return partitionByFeatureSet;
    }

    @JsonProperty("partition-by-feature-set")
    public void setPartitionByFeatureSet(boolean partitionByFeatureSet) {
        this.partitionByFeatureSet = partitionByFeatureSet;
    }

    public int getMaxTailChars() {
        return maxTailChars;
    }

    @JsonProperty("max-tail-chars")
    public void setMaxTailChars(int maxTailChars) {
        this.maxTailChars = maxTailChars;
    }

    public String getCreatedBy() {
        return createdBy;
    }

    @JsonProperty("created-by")
    public void setCreatedBy(String createdBy) {
        this.createdBy = createdBy;
    }

    /** Any key without a property above: fail the parse, naming it. */
    @JsonAnySetter
    void rejectUnknown(String key, Object value) {
        throw new IllegalArgumentException("Unknown spectre.engine.scan-engine property '" + key + "'");
    }

    @Override
    public boolean equals(Object obj) {
        return this == obj || (obj instanceof ScanEngineProperties o
                && maxCachedDatabasesPerPartition == o.maxCachedDatabasesPerPartition
                && sharedBundleCacheEnabled == o.sharedBundleCacheEnabled
                && maxSharedIdleBundlesPerExecutor == o.maxSharedIdleBundlesPerExecutor
                && sortPartitionsByFeatureSet == o.sortPartitionsByFeatureSet
                && partitionByFeatureSet == o.partitionByFeatureSet
                && maxTailChars == o.maxTailChars
                && java.util.Objects.equals(createdBy, o.createdBy)
                && autoSizeBundleCache == o.autoSizeBundleCache
                && bqSummaryRowsPerWritePartition == o.bqSummaryRowsPerWritePartition
                && bqDetailRowsPerWritePartition == o.bqDetailRowsPerWritePartition
                && bqAuditRowsPerWritePartition == o.bqAuditRowsPerWritePartition
                && bqMaxRowsPerLoadJob == o.bqMaxRowsPerLoadJob);
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(maxCachedDatabasesPerPartition, sharedBundleCacheEnabled,
                maxSharedIdleBundlesPerExecutor, sortPartitionsByFeatureSet, partitionByFeatureSet, maxTailChars,
                createdBy, autoSizeBundleCache, bqSummaryRowsPerWritePartition, bqDetailRowsPerWritePartition,
                bqAuditRowsPerWritePartition, bqMaxRowsPerLoadJob);
    }

    @Override
    public String toString() {
        return "ScanEngineProperties{maxCachedDatabasesPerPartition=" + maxCachedDatabasesPerPartition
                + ", sharedBundleCacheEnabled=" + sharedBundleCacheEnabled
                + ", maxSharedIdleBundlesPerExecutor=" + maxSharedIdleBundlesPerExecutor
                + ", sortPartitionsByFeatureSet=" + sortPartitionsByFeatureSet
                + ", partitionByFeatureSet=" + partitionByFeatureSet
                + ", maxTailChars=" + maxTailChars
                + ", createdBy='" + createdBy + "'"
                + ", autoSizeBundleCache=" + autoSizeBundleCache
                + ", bqSummaryRowsPerWritePartition=" + bqSummaryRowsPerWritePartition
                + ", bqDetailRowsPerWritePartition=" + bqDetailRowsPerWritePartition
                + ", bqAuditRowsPerWritePartition=" + bqAuditRowsPerWritePartition
                + ", bqMaxRowsPerLoadJob=" + bqMaxRowsPerLoadJob + "}";
    }
}
