package com.db.macs3.ecomms.spectre.config;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.InputStream;
import java.io.Serial;
import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

/**
 * The YAML file {@code --config_file_path} points to — one per Dataproc
 * workflow-template submission, written by Composer alongside the other 6
 * {@code --key=value} arguments {@link RuntimeArgs} carries directly (see
 * that class's Javadoc for the full argument list and a sample invocation).
 *
 * <p>Sample shape (values illustrative):
 * <pre>
 * project_id: db-dev-tugr-mp-spectre
 * region: europe-west4
 * cluster_name: spectre-dataproc-v3
 * workflow_timeout_seconds: 43200
 *
 * spring:
 *   config:
 *     activate:
 *       on-profile: dev
 *
 * spectre:
 *   engine:
 *     stage-name: spectre-lexicon-tagging
 *     hyperscan:
 *       hdb-gcs-bucket: db-dev-euwe3-gcs-109910-3-spectre-policy-config-dev
 *       hdb-gcs-prefix: policy_test
 *     messages:
 *       msg-gcs-bucket: db-dev-euwe3-gcs-109910-3-spectre-source-data-dev
 *       msg-gcs-prefix: coreapp-trans
 *       max-attachment-limit: 5242880
 *     info:
 *       composer-dag-path: dags/spectre_lexicon_dag.py
 *       dproc-script-path: gs://bucket/scripts/lexicon-scan-engine.jar
 *     csv:
 *       restricted-data-bkt: my-restricted-data-bucket
 *       write-toggle: true
 *     scan-engine:                          # optional; every key optional (see ScanEngineProperties)
 *       max-cached-databases-per-partition: 50
 *       shared-bundle-cache-enabled: true
 *       created-by: SPECTRE-COMPOSER-SA
 *       ...
 *     bigquery:
 *       bq-project: db-dev-tugr-mp-spectre
 *       bq-dataset: spectre_audit
 *       bq-view-name: vw_src_msg_lexicon_decision_mapping
 *       ... (see {@link BqTableConfig})
 * </pre>
 *
 * <p>This project reads only the {@code spectre.engine.*} subtree (via
 * {@link #hyperscan()}/{@link #messages()}/{@link #bigquery()}) plus
 * {@code project_id}/{@code region}/{@code cluster_name}/
 * {@code workflow_timeout_seconds} at the top level, carried here for
 * completeness though nothing in this engine currently reads them (they
 * describe the Dataproc CLUSTER this job already runs on, supplied
 * separately at {@code gcloud dataproc jobs submit} time — not something
 * this in-cluster job needs to look up about itself). The {@code spring:}
 * block is Composer/orchestrator-facing (a Spring profile marker for a
 * DIFFERENT component in this pipeline, not this job) and is deliberately
 * NOT modelled — the underlying {@link ObjectMapper} is configured to ignore
 * unrecognised properties rather than modelling every field an external,
 * ops-owned YAML file happens to carry.
 *
 * <p>{@code hdb-gcs-prefix} (e.g. {@code policy_test}) and {@code msg-gcs-prefix} (e.g.
 * {@code coreapp-trans}) are the environment-specific folder prefixes under the two buckets.
 *
 * <p>A plain class rather than a record, matching this project's other
 * model classes.
 */
public final class DataprocConfig implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String projectId;
    private final String region;
    private final String clusterName;
    private final Long workflowTimeoutSeconds;
    private final SpectreConfig spectre;

    @JsonCreator
    public DataprocConfig(@JsonProperty("project_id") String projectId,
                          @JsonProperty("region") String region,
                          @JsonProperty("cluster_name") String clusterName,
                          @JsonProperty("workflow_timeout_seconds") Long workflowTimeoutSeconds,
                          @JsonProperty("spectre") SpectreConfig spectre) {
        this.projectId = projectId;
        this.region = region;
        this.clusterName = clusterName;
        this.workflowTimeoutSeconds = workflowTimeoutSeconds;
        this.spectre = spectre;
    }

    public String projectId() {
        return projectId;
    }

    public String region() {
        return region;
    }

    public String clusterName() {
        return clusterName;
    }

    public Long workflowTimeoutSeconds() {
        return workflowTimeoutSeconds;
    }

    public SpectreConfig spectre() {
        return spectre;
    }

    public HyperscanGcsConfig hyperscan() {
        return spectre.engine().hyperscan();
    }

    public MessagesGcsConfig messages() {
        return spectre.engine().messages();
    }

    public BqTableConfig bigquery() {
        return spectre.engine().bigquery();
    }

    public String stageName() {
        return spectre.engine().stageName();
    }

    public CsvConfig csv() {
        return spectre.engine().csv();
    }

    /** Never null: an absent {@code scan-engine:} block yields {@link ScanEngineProperties}' defaults. */
    public ScanEngineProperties scanEngine() {
        ScanEngineProperties scanEngine = spectre.engine().scanEngine();
        return scanEngine != null ? scanEngine : new ScanEngineProperties();
    }

    /** Never null: an absent {@code info:} block yields an {@link InfoConfig} whose getters return {@code "N/A"}. */
    public InfoConfig info() {
        InfoConfig info = spectre.engine().info();
        return info != null ? info : new InfoConfig(null, null);
    }

    // SafeConstructor rather than SnakeYAML's default Constructor: this file is
    // externally-owned (written by the orchestrator, not this codebase), and SafeConstructor
    // restricts deserialization to plain scalars/maps/lists — never arbitrary Java types via
    // YAML's own "!!" tag syntax — the standard defensive-parsing choice for a YAML document
    // this process doesn't control the contents of.
    private static final Yaml SNAKE_YAML = new Yaml(new SafeConstructor(new LoaderOptions()));
    private static final ObjectMapper BINDING_MAPPER = new ObjectMapper()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    /**
     * Parses the YAML file's content — see class Javadoc for where this file
     * lives in production. Two steps, deliberately: SnakeYAML (via
     * {@link Yaml#load(InputStream)}) turns the raw YAML text into a plain
     * {@code Map<String, Object>} tree exactly like a JSON document would
     * parse into with a generic Jackson read, then the existing, already
     * version-pinned {@link ObjectMapper} binds that {@code Map} onto this
     * class's {@code @JsonCreator} constructors via {@code convertValue} —
     * see this class's {@code pom.xml} dependency comment for why this goes
     * through SnakeYAML directly rather than {@code jackson-dataformat-yaml}.
     */
    public static DataprocConfig parseYaml(InputStream yamlStream) {
        Map<String, Object> rawYaml = SNAKE_YAML.load(yamlStream);
        return BINDING_MAPPER.convertValue(rawYaml, DataprocConfig.class);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || this.getClass() != obj.getClass()) {
            return false;
        }
        DataprocConfig other = (DataprocConfig) obj;
        return Objects.equals(projectId, other.projectId) && Objects.equals(region, other.region)
                && Objects.equals(clusterName, other.clusterName)
                && Objects.equals(workflowTimeoutSeconds, other.workflowTimeoutSeconds)
                && Objects.equals(spectre, other.spectre);
    }

    @Override
    public int hashCode() {
        return Objects.hash(projectId, region, clusterName, workflowTimeoutSeconds, spectre);
    }

    @Override
    public String toString() {
        return "DataprocConfig[projectId=" + projectId + ", region=" + region + ", clusterName=" + clusterName
                + ", workflowTimeoutSeconds=" + workflowTimeoutSeconds + ", spectre=" + spectre + "]";
    }

    /**
     * {@code spectre:} — one level of nesting above {@code engine:}.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class SpectreConfig implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        private final EngineConfig engine;

        @JsonCreator
        public SpectreConfig(@JsonProperty("engine") EngineConfig engine) {
            this.engine = engine;
        }

        public EngineConfig engine() {
            return engine;
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj || (obj instanceof SpectreConfig other && Objects.equals(engine, other.engine));
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(engine);
        }

        @Override
        public String toString() {
            return "SpectreConfig[engine=" + engine + "]";
        }
    }

    /**
     * {@code spectre.engine:} — carries the three subsections this job actually reads, plus
     * {@link #stageName}, this job's {@code pipeline_stage_audit}/{@code pipeline_record_audit}
     * {@code stage_name} identity (replaces the previous {@code scan-engine.stage-name}
     * {@code application.yml} property — see {@code ScanEngineProperties}).
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class EngineConfig implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        private final String stageName;
        private final HyperscanGcsConfig hyperscan;
        private final MessagesGcsConfig messages;
        private final BqTableConfig bigquery;
        private final CsvConfig csv;
        private final InfoConfig info;
        private final ScanEngineProperties scanEngine;

        public EngineConfig(String stageName, HyperscanGcsConfig hyperscan, MessagesGcsConfig messages,
                            BqTableConfig bigquery, CsvConfig csv) {
            this(stageName, hyperscan, messages, bigquery, csv, null);
        }

        public EngineConfig(String stageName, HyperscanGcsConfig hyperscan, MessagesGcsConfig messages,
                            BqTableConfig bigquery, CsvConfig csv, InfoConfig info) {
            this(stageName, hyperscan, messages, bigquery, csv, info, null);
        }

        @JsonCreator
        public EngineConfig(@JsonProperty("stage-name") String stageName,
                            @JsonProperty("hyperscan") HyperscanGcsConfig hyperscan,
                            @JsonProperty("messages") MessagesGcsConfig messages,
                            @JsonProperty("bigquery") BqTableConfig bigquery,
                            @JsonProperty("csv") CsvConfig csv,
                            @JsonProperty("info") InfoConfig info,
                            @JsonProperty("scan-engine") ScanEngineProperties scanEngine) {
            this.scanEngine = scanEngine;
            this.stageName = stageName;
            this.hyperscan = hyperscan;
            this.messages = messages;
            this.bigquery = bigquery;
            this.csv = csv;
            this.info = info;
        }

        /** {@code null} when the {@code scan-engine:} block is absent — see {@link DataprocConfig#scanEngine()}. */
        public ScanEngineProperties scanEngine() {
            return scanEngine;
        }

        /** {@code null} when the {@code info:} block is absent. */
        public InfoConfig info() {
            return info;
        }

        /** {@code null} when the {@code csv:} block is absent — treated as CSV write disabled. */
        public CsvConfig csv() {
            return csv;
        }

        public String stageName() {
            return stageName;
        }

        public HyperscanGcsConfig hyperscan() {
            return hyperscan;
        }

        public MessagesGcsConfig messages() {
            return messages;
        }

        public BqTableConfig bigquery() {
            return bigquery;
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj || (obj instanceof EngineConfig other
                    && Objects.equals(stageName, other.stageName) && Objects.equals(hyperscan, other.hyperscan)
                    && Objects.equals(messages, other.messages) && Objects.equals(bigquery, other.bigquery)
                    && Objects.equals(csv, other.csv) && Objects.equals(info, other.info)
                    && Objects.equals(scanEngine, other.scanEngine));
        }

        @Override
        public int hashCode() {
            return Objects.hash(stageName, hyperscan, messages, bigquery, csv, info, scanEngine);
        }

        @Override
        public String toString() {
            return "EngineConfig[stageName=" + stageName + ", hyperscan=" + hyperscan + ", messages=" + messages
                    + ", bigquery=" + bigquery + ", csv=" + csv + ", info=" + info + ", scanEngine=" + scanEngine + "]";
        }
    }

    /**
     * {@code spectre.engine.info:} - descriptive values for {@code pipeline_stage_audit}.
     * {@code composer-dag-path} is written to {@code composer_dag_name} and {@code dproc-script-path} to
     * {@code dproc_script_name}. A missing or blank property reads as {@code "N/A"}.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class InfoConfig implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        public static final String DEFAULT = "N/A";

        private final String composerDagPath;
        private final String dprocScriptPath;

        @JsonCreator
        public InfoConfig(@JsonProperty("composer-dag-path") String composerDagPath,
                          @JsonProperty("dproc-script-path") String dprocScriptPath) {
            this.composerDagPath = composerDagPath;
            this.dprocScriptPath = dprocScriptPath;
        }

        public String composerDagPath() {
            return composerDagPath == null || composerDagPath.isBlank() ? DEFAULT : composerDagPath;
        }

        public String dprocScriptPath() {
            return dprocScriptPath == null || dprocScriptPath.isBlank() ? DEFAULT : dprocScriptPath;
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj || (obj instanceof InfoConfig other
                    && Objects.equals(composerDagPath, other.composerDagPath)
                    && Objects.equals(dprocScriptPath, other.dprocScriptPath));
        }

        @Override
        public int hashCode() {
            return Objects.hash(composerDagPath, dprocScriptPath);
        }

        @Override
        public String toString() {
            return "InfoConfig[composerDagPath=" + composerDagPath + ", dprocScriptPath=" + dprocScriptPath + "]";
        }
    }

    /**
     * {@code spectre.engine.csv:} — destination bucket and on/off toggle for the restricted-data CSV
     * file. {@code write-toggle} absent or {@code false} disables the CSV write.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class CsvConfig implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        private final String restrictedDataBkt;
        private final Boolean writeToggle;

        @JsonCreator
        public CsvConfig(@JsonProperty("restricted-data-bkt") String restrictedDataBkt,
                         @JsonProperty("write-toggle") Boolean writeToggle) {
            this.restrictedDataBkt = restrictedDataBkt;
            this.writeToggle = writeToggle;
        }

        public String restrictedDataBkt() {
            return restrictedDataBkt;
        }

        public boolean writeEnabled() {
            return Boolean.TRUE.equals(writeToggle);
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj || (obj instanceof CsvConfig other
                    && Objects.equals(restrictedDataBkt, other.restrictedDataBkt)
                    && Objects.equals(writeToggle, other.writeToggle));
        }

        @Override
        public int hashCode() {
            return Objects.hash(restrictedDataBkt, writeToggle);
        }

        @Override
        public String toString() {
            return "CsvConfig[restrictedDataBkt=" + restrictedDataBkt + ", writeToggle=" + writeToggle + "]";
        }
    }

    /**
     * {@code spectre.engine.hyperscan:} — the bucket/prefix
     * {@code HyperscanPathResolver.resolveBasePath} resolves feature zip
     * bundles under (replaces the previous {@code environment-bucket}
     * Spring property and the hardcoded {@code policy_test} constant).
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class HyperscanGcsConfig implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        private final String hdbGcsBucket;
        private final String hdbGcsPrefix;

        @JsonCreator
        public HyperscanGcsConfig(@JsonProperty("hdb-gcs-bucket") String hdbGcsBucket,
                                  @JsonProperty("hdb-gcs-prefix") String hdbGcsPrefix) {
            this.hdbGcsBucket = hdbGcsBucket;
            this.hdbGcsPrefix = hdbGcsPrefix;
        }

        public String hdbGcsBucket() {
            return hdbGcsBucket;
        }

        public String hdbGcsPrefix() {
            return hdbGcsPrefix;
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj || (obj instanceof HyperscanGcsConfig other
                    && Objects.equals(hdbGcsBucket, other.hdbGcsBucket) && Objects.equals(hdbGcsPrefix, other.hdbGcsPrefix));
        }

        @Override
        public int hashCode() {
            return Objects.hash(hdbGcsBucket, hdbGcsPrefix);
        }

        @Override
        public String toString() {
            return "HyperscanGcsConfig[hdbGcsBucket=" + hdbGcsBucket + ", hdbGcsPrefix=" + hdbGcsPrefix + "]";
        }
    }

    /**
     * {@code spectre.engine.messages:} — the bucket/prefix
     * {@code MessageAvroReader} reads AVRO message files under (replaces the
     * previous {@code live-message-bucket}/{@code test-message-bucket}
     * Spring properties and the hardcoded {@code coreapp-trans/} constant;
     * see {@code MessageAvroReader} Javadoc for why the live/test split is
     * gone — this YAML supplies exactly one bucket per run now), plus
     * {@link #maxAttachmentLimit}, the {@code maxAttachmentSizeBytes} value
     * {@code FeatureScanOrchestrator} enforces (replaces the previous
     * {@code SPECTRE_MAX_ATTACHMENT_SIZE_BYTES} environment variable — see
     * {@code ScanEngineProperties}). {@code null} (property absent) means no
     * limit — every attachment is scanned regardless of size, same as before.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class MessagesGcsConfig implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        private final String msgGcsBucket;
        private final String msgGcsPrefix;
        private final Long maxAttachmentLimit;

        @JsonCreator
        public MessagesGcsConfig(@JsonProperty("msg-gcs-bucket") String msgGcsBucket,
                                 @JsonProperty("msg-gcs-prefix") String msgGcsPrefix,
                                 @JsonProperty("max-attachment-limit") Long maxAttachmentLimit) {
            this.msgGcsBucket = msgGcsBucket;
            this.msgGcsPrefix = msgGcsPrefix;
            this.maxAttachmentLimit = maxAttachmentLimit;
        }

        public String msgGcsBucket() {
            return msgGcsBucket;
        }

        public String msgGcsPrefix() {
            return msgGcsPrefix;
        }

        public Long maxAttachmentLimit() {
            return maxAttachmentLimit;
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj || (obj instanceof MessagesGcsConfig other
                    && Objects.equals(msgGcsBucket, other.msgGcsBucket) && Objects.equals(msgGcsPrefix, other.msgGcsPrefix)
                    && Objects.equals(maxAttachmentLimit, other.maxAttachmentLimit));
        }

        @Override
        public int hashCode() {
            return Objects.hash(msgGcsBucket, msgGcsPrefix, maxAttachmentLimit);
        }

        @Override
        public String toString() {
            return "MessagesGcsConfig[msgGcsBucket=" + msgGcsBucket + ", msgGcsPrefix=" + msgGcsPrefix
                    + ", maxAttachmentLimit=" + maxAttachmentLimit + "]";
        }
    }
}
