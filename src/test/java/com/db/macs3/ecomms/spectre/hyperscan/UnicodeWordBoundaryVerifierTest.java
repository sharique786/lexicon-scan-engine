package com.db.macs3.ecomms.spectre.hyperscan;

import com.db.macs3.ecomms.spectre.html.HtmlStrippingService;
import com.db.macs3.ecomms.spectre.model.match.AreaMatch;
import com.db.macs3.ecomms.spectre.model.match.MatchArea;
import com.db.macs3.ecomms.spectre.model.match.RawExpressionMatch;
import com.gliwka.hyperscan.wrapper.CollapsingScanner;
import com.gliwka.hyperscan.wrapper.Database;
import com.gliwka.hyperscan.wrapper.Expression;
import com.gliwka.hyperscan.wrapper.ExpressionFlag;
import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real native Hyperscan: {@code \b} is ASCII-only there, so {@code \bber\b} matches inside "über". These hits must
 * be dropped by {@link HyperscanScanService}, while genuine whole-word hits and patterns without {@code \b} stay.
 */
class UnicodeWordBoundaryVerifierTest {

    /** The Compile Service's flags for a simple PASS term (UTF8 only when the term has non-ASCII text). */
    private static EnumSet<ExpressionFlag> simpleTermFlags(boolean utf8) {
        EnumSet<ExpressionFlag> flags = EnumSet.of(ExpressionFlag.CASELESS, ExpressionFlag.DOTALL,
                ExpressionFlag.SOM_LEFTMOST);
        if (utf8) {
            flags.add(ExpressionFlag.UTF8);
        }
        return flags;
    }

    private static List<String> hits(String pattern, boolean utf8, String text) throws Exception {
        try (Database db = Database.compile(new Expression(pattern, simpleTermFlags(utf8), 1));
             CollapsingScanner scanner = new CollapsingScanner()) {
            List<RawExpressionMatch> matches = HyperscanScanService.scan(
                    HtmlStrippingService.identity(text), db, MatchArea.MESSAGE_BODY, null, scanner);
            return matches.stream()
                    .flatMap(m -> m.getMatches().stream())
                    .map(AreaMatch::getSpan)
                    .map(span -> span.getMatchedText())
                    .toList();
        }
    }

    @Test
    void asciiWord_insideAccentedWord_isDropped() throws Exception {
        assertThat(hits("\\bber\\b", false, "das ist drüber")).isEmpty();
        assertThat(hits("\\bber\\b", false, "darüber")).isEmpty();
        assertThat(hits("\\brio\\b", false, "o usuário")).isEmpty();
        assertThat(hits("\\bwa\\b", true, "Wäre wa")).containsExactly("wa");
    }

    @Test
    void asciiWord_standingAlone_isKept() throws Exception {
        assertThat(hits("\\bber\\b", false, "aber ber, ok")).containsExactly("ber");
        assertThat(hits("\\bber\\b", false, "BER")).containsExactly("BER");
        assertThat(hits("\\brio\\b", false, "o rio é grande")).containsExactly("rio");
        assertThat(hits("\\bmsg\\b", false, "(msg)")).containsExactly("msg");
    }

    @Test
    void wildcardSuffix_stillRequiresALeadingBoundary() throws Exception {
        assertThat(hits("\\bber\\S*", false, "über")).isEmpty();
        assertThat(hits("\\bber\\S*", false, "bereit")).containsExactly("bereit");
    }

    @Test
    void compileServiceNonAsciiEdgeForm_isUnaffected() throws Exception {
        String nonWord = "[\\x00-\\x2F\\x3A-\\x40\\x5B-\\x5E\\x60\\x7B-\\x7F]";
        String ueber = "(?:^|" + nonWord + ")über\\b";
        assertThat(hits(ueber, true, "das über uns")).containsExactly(" über");
        assertThat(hits(ueber, true, "über alles")).containsExactly("über");
        assertThat(hits(ueber, true, "drüber")).isEmpty();
    }

    @Test
    void patternWithoutWordBoundary_isNeverFiltered() throws Exception {
        assertThat(hits("ber", false, "über")).containsExactly("ber");
    }

    @Test
    void asciiWord_gluedToCjkKanaHangul_isKept() throws Exception {
        assertThat(hits("(?:\\bWhatsApp\\b|微信)", true, "用WhatsApp聊")).containsExactly("WhatsApp");
        assertThat(hits("(?:株価|\\bstock\\b)", true, "stockが上昇")).containsExactly("stock");
        assertThat(hits("(?:주식|\\bstock\\b)", true, "stock을 샀다")).containsExactly("stock");
        assertThat(hits("\\bA股", true, "买A股票")).containsExactly("A股");
        assertThat(hits("\\bber\\b", false, "中ber文")).containsExactly("ber");
        assertThat(hits("(?:\\bprice\\b[\\s\\S]*操纵|操纵[\\s\\S]*\\bprice\\b)", true, "price被操纵"))
                .containsExactly("price被操纵");
    }

    @Test
    void asciiWord_nextToGreekOrCyrillicLetter_isDropped() throws Exception {
        assertThat(hits("\\bhello\\b", false, "helloпривет")).isEmpty();
        assertThat(hits("\\bprice\\b", false, "priceτιμή")).isEmpty();
    }

    @Test
    void javaIncompatiblePattern_failsOpen() {
        Expression expression = new Expression("\\bfoo[", simpleTermFlags(false), 1);
        assertThat(UnicodeWordBoundaryVerifier.confirms(expression, "xfoo[", 1, 5)).isTrue();
    }

    @Test
    void expressionWithoutSom_isNotChecked() {
        Expression expression = new Expression("\\bber\\b", EnumSet.of(ExpressionFlag.CASELESS), 1);
        assertThat(UnicodeWordBoundaryVerifier.confirms(expression, "über", 1, 4)).isTrue();
    }
}
