package com.db.macs3.ecomms.spectre.config;

import com.db.macs3.ecomms.spectre.gcs.GcsClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

/**
 * Builds this run's configuration as Spring beans, at context startup — before {@code ScanEngineJobRunner.run()} is
 * called — instead of the runner creating them itself:
 *
 * <ol>
 *   <li>{@link RuntimeArgs} from the 7 {@code --key=value} Dataproc arguments ({@link ApplicationArguments})</li>
 *   <li>{@link DataprocConfig}: the YAML file {@code --config_file_path} points to, read from GCS</li>
 *   <li>{@link BqTableConfig} ({@code spectre.engine.bigquery}) and {@link ScanEngineProperties}
 *       ({@code spectre.engine.scan-engine}) taken from it</li>
 * </ol>
 *
 * <p>Bean method parameters already order these; the {@code @DependsOn}s state the chain explicitly. The one that is
 * genuinely needed is on {@code SparkSessionConfig#sparkSession}: nothing injects the config into the SparkSession,
 * so without it Spring may start a SparkContext before finding out the arguments or config file are bad.
 *
 * <p>A failure here fails the application context, so the job exits non-zero WITHOUT a {@code pipeline_stage_audit}
 * row — unavoidable, since the audit table's name comes from the config being read. Same as before this class existed.
 */
@Configuration
public class ScanEngineConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ScanEngineConfiguration.class);

    @Bean
    public RuntimeArgs runtimeArgs(ApplicationArguments applicationArguments) {
        try {
            RuntimeArgs runtimeArgs = RuntimeArgs.parseCliArgs(applicationArguments.getSourceArgs());
            log.info("Parsed input runtime arguments: {}", runtimeArgs);
            return runtimeArgs;
        } catch (RuntimeException e) {
            log.error("Stage [parse arguments/config]: invalid runtime arguments: {}", e.getMessage(), e);
            throw e;
        }
    }

    @Bean
    @DependsOn("runtimeArgs")
    public DataprocConfig dataprocConfig(RuntimeArgs runtimeArgs, GcsClient gcsClient) {
        try {
            DataprocConfig config = DataprocConfig.parseYaml(new ByteArrayInputStream(
                    gcsClient.readTextFile(runtimeArgs.configFilePath()).getBytes(StandardCharsets.UTF_8)));
            if (config == null || config.spectre() == null || config.spectre().engine() == null) {
                throw new IllegalStateException("Config file " + runtimeArgs.configFilePath()
                        + " has no spectre.engine section");
            }
            log.info("Loaded Dataproc config from {}: {}", runtimeArgs.configFilePath(), config);
            return config;
        } catch (Exception e) {
            log.error("Stage [parse arguments/config]: failed to load config file {}: {}",
                    runtimeArgs.configFilePath(), e.getMessage(), e);
            throw e instanceof RuntimeException re ? re
                    : new IllegalStateException("Failed to load config file " + runtimeArgs.configFilePath(), e);
        }
    }

    @Bean
    @DependsOn("dataprocConfig")
    public BqTableConfig bqTableConfig(DataprocConfig dataprocConfig) {
        BqTableConfig tableConfig = dataprocConfig.bigquery();
        if (tableConfig == null) {
            throw new IllegalStateException("Config file has no spectre.engine.bigquery section");
        }
        return tableConfig;
    }

    /** {@code spectre.engine.scan-engine}; defaults when the block is absent. */
    @Bean
    @DependsOn("dataprocConfig")
    public ScanEngineProperties scanEngineProperties(DataprocConfig dataprocConfig) {
        ScanEngineProperties properties = dataprocConfig.scanEngine();
        log.info("scan-engine properties in effect: {}", properties);
        return properties;
    }
}
