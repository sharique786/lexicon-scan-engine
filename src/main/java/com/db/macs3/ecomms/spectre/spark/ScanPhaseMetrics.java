package com.db.macs3.ecomms.spectre.spark;

import com.db.macs3.ecomms.spectre.decision.ScanPhaseTimings;
import org.apache.spark.SparkContext;
import org.apache.spark.util.LongAccumulator;

import java.io.Serializable;
import java.util.Locale;

/**
 * Run-wide totals of where scan time goes, summed over every task through Spark accumulators: prefetch, row
 * conversion + grouping, HTML stripping, bundle loading, {@code hs_scan}, Java term evaluation, the rest of the
 * decision tree, and output-row building.
 *
 * <p>Registered on the driver ({@link #register}), shipped inside {@link PartitionProcessor} (accumulators are
 * serializable), and filled once per task from that task's {@link ScanPhaseTimings} ({@link #add}). Read on the
 * driver only after the action that ran the scan ({@link #report}). A retried or recomputed task adds its time
 * again, so the totals are an upper bound, not an exact figure.
 *
 * <p>Plain class, not a record: it is serialized with the task closure.
 */
public final class ScanPhaseMetrics implements Serializable {

    private static final long serialVersionUID = 1L;

    private final LongAccumulator prefetch;
    private final LongAccumulator convert;
    private final LongAccumulator strip;
    private final LongAccumulator bundleLoad;
    private final LongAccumulator hyperscan;
    private final LongAccumulator termEvaluation;
    private final LongAccumulator decisionTree;
    private final LongAccumulator output;
    private final LongAccumulator messages;
    private final LongAccumulator failedMessages;
    private final LongAccumulator featureScans;

    private ScanPhaseMetrics(SparkContext sc) {
        prefetch = sc.longAccumulator("scan.prefetchNanos");
        convert = sc.longAccumulator("scan.convertNanos");
        strip = sc.longAccumulator("scan.stripNanos");
        bundleLoad = sc.longAccumulator("scan.bundleLoadNanos");
        hyperscan = sc.longAccumulator("scan.hyperscanNanos");
        termEvaluation = sc.longAccumulator("scan.termEvaluationNanos");
        decisionTree = sc.longAccumulator("scan.decisionTreeNanos");
        output = sc.longAccumulator("scan.outputNanos");
        messages = sc.longAccumulator("scan.messages");
        failedMessages = sc.longAccumulator("scan.failedMessages");
        featureScans = sc.longAccumulator("scan.featureScans");
    }

    /** Creates and registers the accumulators — driver side, once per run. */
    public static ScanPhaseMetrics register(SparkContext sparkContext) {
        return new ScanPhaseMetrics(sparkContext);
    }

    /** Adds one task's totals — executor side, once per task. */
    void add(ScanPhaseTimings t) {
        prefetch.add(t.prefetchNanos());
        convert.add(t.convertNanos());
        strip.add(t.stripNanos());
        bundleLoad.add(t.bundleLoadNanos());
        hyperscan.add(t.hyperscanNanos());
        termEvaluation.add(t.termEvaluationNanos());
        decisionTree.add(t.decisionTreeNanos());
        output.add(t.outputNanos());
        messages.add(t.messages());
        failedMessages.add(t.failedMessages());
        featureScans.add(t.featureScans());
    }

    long messages() {
        return messages.value();
    }

    /**
     * One log line: per phase, total task-seconds, share of the whole and average microseconds per message.
     * "decision tree (other)" is the evaluate() time not spent stripping, loading, scanning or evaluating terms.
     */
    String report() {
        long stripNanos = strip.value();
        long loadNanos = bundleLoad.value();
        long scanNanos = hyperscan.value();
        long evalNanos = termEvaluation.value();
        long otherDecisionNanos = Math.max(0L,
                decisionTree.value() - stripNanos - loadNanos - scanNanos - evalNanos);
        long[] nanos = {prefetch.value(), convert.value(), stripNanos, loadNanos, scanNanos, evalNanos,
                otherDecisionNanos, output.value()};
        String[] names = {"prefetch", "convert+group", "html strip", "bundle load", "hs_scan", "term evaluation",
                "decision tree (other)", "output rows"};
        long total = 0;
        for (long n : nanos) {
            total += n;
        }
        long messageCount = messages.value();
        StringBuilder line = new StringBuilder(String.format(Locale.ROOT,
                "Scan phase breakdown (task time summed over all tasks; retried tasks count twice): %d message(s), "
                        + "%d failed, %d feature scan(s), %.1fs total",
                messageCount, failedMessages.value(), featureScans.value(), total / 1e9));
        for (int i = 0; i < names.length; i++) {
            line.append(String.format(Locale.ROOT, "; %s %.1fs (%.1f%%, %.0fus/msg)", names[i], nanos[i] / 1e9,
                    total == 0 ? 0.0 : 100.0 * nanos[i] / total,
                    messageCount == 0 ? 0.0 : nanos[i] / 1e3 / messageCount));
        }
        return line.toString();
    }
}
