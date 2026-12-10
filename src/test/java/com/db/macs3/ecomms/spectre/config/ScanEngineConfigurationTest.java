package com.db.macs3.ecomms.spectre.config;

import com.db.macs3.ecomms.spectre.gcs.GcsClient;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@DisplayName("ScanEngineConfiguration — config beans built before the runner")
class ScanEngineConfigurationTest {

    private static final String CONFIG_PATH = "gs://bucket/dataproc-config.yml";

    private static final String[] ARGS = {
            "--process_id=p-1",
            "--pipeline_exec_id=exec-1",
            "--trigger_type=policy-alert-test",
            "--policy_engine_id=101",
            "--dataset_details=[{\"dataset_id\":\"d1\",\"dataset_partition_value\":\"2026-06-18\"}]",
            "--feature_partition_value=2026-07-16",
            "--config_file_path=" + CONFIG_PATH};

    private static final String CONFIG_YAML = """
            spectre:
              engine:
                stage-name: spectre-lexicon-tagging
                scan-engine:
                  created-by: from-config-file
                bigquery:
                  bq-project: proj
                  bq-dataset: ds
                  bq-view-name: vw
            """;

    private static AnnotationConfigApplicationContext context(String[] args, String yaml) throws Exception {
        GcsClient gcsClient = mock(GcsClient.class);
        when(gcsClient.readTextFile(CONFIG_PATH)).thenReturn(yaml);
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(GcsClient.class, () -> gcsClient);
        context.registerBean(ApplicationArguments.class, () -> new DefaultApplicationArguments(args));
        context.register(ScanEngineConfiguration.class);
        context.refresh();
        return context;
    }

    @Test
    @DisplayName("RuntimeArgs, DataprocConfig, BqTableConfig and ScanEngineProperties are ready-made beans")
    void beansBuiltFromArgsAndConfigFile() throws Exception {
        try (AnnotationConfigApplicationContext context = context(ARGS, CONFIG_YAML)) {
            assertThat(context.getBean(RuntimeArgs.class).processId()).isEqualTo("p-1");
            assertThat(context.getBean(DataprocConfig.class).stageName()).isEqualTo("spectre-lexicon-tagging");
            assertThat(context.getBean(BqTableConfig.class).fullyQualifiedViewName()).isEqualTo("proj.ds.vw");
            assertThat(context.getBean(ScanEngineProperties.class).getCreatedBy()).isEqualTo("from-config-file");
        }
    }

    @Test
    @DisplayName("missing bigquery section fails context startup")
    void missingBigqueryFails() {
        assertThatThrownBy(() -> context(ARGS, "spectre:\n  engine:\n    stage-name: s\n").close())
                .isInstanceOf(BeanCreationException.class)
                .hasStackTraceContaining("spectre.engine.bigquery");
    }

    @Test
    @DisplayName("invalid arguments fail context startup")
    void invalidArgsFail() {
        assertThatThrownBy(() -> context(new String[] {"--process_id=p-1"}, CONFIG_YAML).close())
                .isInstanceOf(BeanCreationException.class)
                .hasStackTraceContaining("Missing required argument");
    }
}
