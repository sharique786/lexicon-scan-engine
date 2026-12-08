package com.db.macs3.ecomms.spectre.bq;

import com.db.macs3.ecomms.spectre.constants.BqColumns;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("FeatureDecisionViewReader — required view columns")
class FeatureDecisionViewReaderTest {

    @Test
    @DisplayName("every read column present (extra columns allowed): no failure")
    void allColumnsPresent() {
        List<String> columns = new ArrayList<>(BqColumns.View.READ_COLUMNS);
        columns.add("some_other_column");

        assertThatCode(() -> FeatureDecisionViewReader.requireColumns(columns.toArray(String[]::new), "p.d.v"))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("missing columns fail the job on the driver, naming each one")
    void missingColumnsFail() {
        List<String> columns = new ArrayList<>(BqColumns.View.READ_COLUMNS);
        columns.remove(BqColumns.View.POLICY_ID);
        columns.remove(BqColumns.View.OPERATOR);

        assertThatThrownBy(() -> FeatureDecisionViewReader.requireColumns(columns.toArray(String[]::new), "p.d.v"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("p.d.v")
                .hasMessageContaining(BqColumns.View.POLICY_ID)
                .hasMessageContaining(BqColumns.View.OPERATOR);
    }
}
