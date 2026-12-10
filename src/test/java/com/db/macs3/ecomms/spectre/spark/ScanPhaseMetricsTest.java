package com.db.macs3.ecomms.spectre.spark;

import com.db.macs3.ecomms.spectre.decision.ScanPhaseTimings;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.VoidFunction;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Per-task timings reach the driver through the accumulators, and the report line lists every phase. */
class ScanPhaseMetricsTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder().master("local[2]").appName("scan-phase-metrics-test")
                .config("spark.ui.enabled", "false").getOrCreate();
    }

    /** Stopped so a later test class (e.g. SparkSessionConfigTest) can build its own session with its own conf. */
    @AfterAll
    static void stopSpark() {
        spark.stop();
        SparkSession.clearActiveSession();
        SparkSession.clearDefaultSession();
    }

    @Test
    void tasksAddTheirTimings_driverReportsTheSum() {
        ScanPhaseMetrics metrics = ScanPhaseMetrics.register(spark.sparkContext());
        JavaSparkContext jsc = JavaSparkContext.fromSparkContext(spark.sparkContext());

        // Two tasks, each adds one ScanPhaseTimings — as PartitionProcessor does once per task.
        jsc.parallelize(List.of(1, 2), 2).foreachPartition((VoidFunction<java.util.Iterator<Integer>>) rows -> {
            ScanPhaseTimings timings = new ScanPhaseTimings();
            while (rows.hasNext()) {
                rows.next();
                timings.addConvert(1_000_000);
                timings.addDecisionTree(3_000_000);
                timings.addOutput(1_000_000);
                timings.addMessage(false);
            }
            metrics.add(timings);
        });

        assertThat(metrics.messages()).isEqualTo(2);
        String report = metrics.report();
        assertThat(report).contains("2 message(s)", "0 failed", "convert+group", "html strip", "bundle load",
                "hs_scan", "term evaluation", "decision tree (other)", "output rows");
        // 2 x (1 + 3 + 1) ms = 10ms total; the decision tree's 6ms is all "other" (no strip/scan recorded).
        assertThat(report).contains("decision tree (other) 0.0s (60.0%, 3000us/msg)");
    }

    @Test
    void emptyRun_reportsZeroWithoutDividingByZero() {
        ScanPhaseMetrics metrics = ScanPhaseMetrics.register(spark.sparkContext());
        assertThat(metrics.messages()).isZero();
        assertThat(metrics.report()).contains("0 message(s)", "hs_scan 0.0s (0.0%, 0us/msg)");
    }
}
