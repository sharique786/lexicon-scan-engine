package com.db.macs3.ecomms.spectre.config;

import com.gliwka.hyperscan.wrapper.CollapsingScanner;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("ScanEngineProperties — the spectre.engine.scan-engine block of the config file")
class ScanEnginePropertiesTest {

    private static DataprocConfig parse(String yaml) {
        return DataprocConfig.parseYaml(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("non-default values for every key are all read (block at the same level as bigquery)")
    void everyKeyBinds() {
        ScanEngineProperties p = parse("""
                spectre:
                  engine:
                    stage-name: s
                    scan-engine:
                      max-cached-databases-per-partition: 7
                      shared-bundle-cache-enabled: false
                      max-shared-idle-bundles-per-executor: 5
                      sort-partitions-by-feature-set: true
                      partition-by-feature-set: true
                      max-tail-chars: 250
                      created-by: someone
                      auto-size-bundle-cache: false
                      bq-summary-rows-per-write-partition: 11
                      bq-detail-rows-per-write-partition: 12
                      bq-audit-rows-per-write-partition: 13
                      bq-max-rows-per-load-job: 14
                    bigquery:
                      bq-project: p
                """).scanEngine();

        assertThat(p.getMaxCachedDatabasesPerPartition()).isEqualTo(7);
        assertThat(p.isSharedBundleCacheEnabled()).isFalse();
        assertThat(p.getMaxSharedIdleBundlesPerExecutor()).isEqualTo(5);
        assertThat(p.isSortPartitionsByFeatureSet()).isTrue();
        assertThat(p.isPartitionByFeatureSet()).isTrue();
        assertThat(p.getMaxTailChars()).isEqualTo(250);
        assertThat(p.getCreatedBy()).isEqualTo("someone");
        assertThat(p.isAutoSizeBundleCache()).isFalse();
        assertThat(p.getBqSummaryRowsPerWritePartition()).isEqualTo(11);
        assertThat(p.getBqDetailRowsPerWritePartition()).isEqualTo(12);
        assertThat(p.getBqAuditRowsPerWritePartition()).isEqualTo(13);
        assertThat(p.getBqMaxRowsPerLoadJob()).isEqualTo(14L);
    }

    @Test
    @DisplayName("absent block: the defaults are the values the old application.yml carried")
    void defaults() {
        ScanEngineProperties p = parse("spectre:\n  engine:\n    stage-name: s\n").scanEngine();

        assertThat(p.getMaxCachedDatabasesPerPartition()).isEqualTo(50);
        assertThat(p.isSharedBundleCacheEnabled()).isTrue();
        assertThat(p.getMaxSharedIdleBundlesPerExecutor()).isEqualTo(32);
        assertThat(p.isSortPartitionsByFeatureSet()).isFalse();
        assertThat(p.isPartitionByFeatureSet()).isFalse();
        assertThat(p.getMaxTailChars()).isEqualTo(CollapsingScanner.DEFAULT_MAX_TAIL_CHARS);
        assertThat(p.getCreatedBy()).isEqualTo("SPECTRE-COMPOSER-SA");
        assertThat(p.isAutoSizeBundleCache()).isTrue();
        assertThat(p.getBqSummaryRowsPerWritePartition()).isEqualTo(50_000);
        assertThat(p.getBqDetailRowsPerWritePartition()).isEqualTo(20_000);
        assertThat(p.getBqAuditRowsPerWritePartition()).isEqualTo(250_000);
        assertThat(p.getBqMaxRowsPerLoadJob()).isZero();
    }

    @Test
    @DisplayName("a partial block keeps the defaults of the keys it omits")
    void partialBlock() {
        ScanEngineProperties p = parse("""
                spectre:
                  engine:
                    scan-engine:
                      created-by: other
                """).scanEngine();

        assertThat(p.getCreatedBy()).isEqualTo("other");
        assertThat(p.getMaxCachedDatabasesPerPartition()).isEqualTo(50);
    }

    @Test
    @DisplayName("an unknown (e.g. misspelt) key fails the parse instead of silently using a default")
    void unknownKeyFails() {
        assertThatThrownBy(() -> parse("""
                spectre:
                  engine:
                    scan-engine:
                      max-cached-database-per-partition: 7
                """))
                .hasMessageContaining("max-cached-database-per-partition");
    }

    @Test
    @DisplayName("application.yml no longer carries a scan-engine block")
    void notInApplicationYml() throws Exception {
        try (var in = getClass().getResourceAsStream("/application.yml")) {
            String yml = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(yml).doesNotContainPattern("(?m)^scan-engine:");
        }
    }
}
