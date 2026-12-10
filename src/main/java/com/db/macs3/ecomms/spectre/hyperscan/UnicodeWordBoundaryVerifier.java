package com.db.macs3.ecomms.spectre.hyperscan;

import com.db.macs3.ecomms.spectre.util.WordBoundaries;
import com.gliwka.hyperscan.wrapper.Expression;
import com.gliwka.hyperscan.wrapper.ExpressionFlag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Drops Hyperscan hits that satisfied {@code \b} only because Hyperscan's {@code \b} is ASCII-only.
 *
 * <h2>The problem</h2>
 * Hyperscan rejects {@code \b} under UCP, so every pattern containing {@code \b} runs with an ASCII
 * notion of "word character": {@code ü}, {@code á}, {@code ж} count as separators. The Compile Service's
 * {@code \bber\b} therefore matches inside "über", and {@code \brio\b} inside "usuário". For a natively
 * resolved term (single expression, no {@code resolvedPatternTree}) that Hyperscan hit is final, so this
 * class re-checks it.
 *
 * <h2>The check</h2>
 * The expression is recompiled once in Java with every {@code \b} replaced by the platform word boundary
 * ({@link WordBoundaries}: a word is a run of Latin-family letters, digits and {@code _}; CJK, Kana, Hangul,
 * Thai, Arabic, Hebrew, Indic and emoji end it — so "用WhatsApp聊" and "stockが" still hit), then
 * {@link Matcher#lookingAt()} is run on exactly the span Hyperscan reported, with transparent bounds (so the
 * boundary sees the real neighbouring characters) and without anchoring bounds (so {@code ^}/{@code \z} still
 * mean the real text edges). The hit is kept iff Java also finds a match starting at that position. A shorter
 * match is accepted ({@code lookingAt}, not {@code matches}), because {@code CollapsingScanner} keeps only the
 * longest end per start.
 *
 * <h2>Scope — deliberately narrow</h2>
 * <ul>
 *   <li>Only expressions whose text contains {@code \b}; everything else is kept untouched, with no cost.</li>
 *   <li>Only {@code SOM_LEFTMOST} expressions: without it Hyperscan reports no real start offset. That covers
 *       every natively resolved term; AND NOT sides (no SOM) are evaluated in Java via the resolved tree.</li>
 *   <li>Fail-open: a pattern Java cannot compile (Hyperscan-only syntax in a Regex-type term) keeps every hit.</li>
 * </ul>
 */
public final class UnicodeWordBoundaryVerifier {

    private static final Logger log = LoggerFactory.getLogger(UnicodeWordBoundaryVerifier.class);

    /** Distinct (pattern, flags) seen; bounded by the lexicon terms loaded, cleared if it ever grows past this. */
    private static final int MAX_CACHE_ENTRIES = 100_000;

    private static final Map<String, Optional<Pattern>> CACHE = new ConcurrentHashMap<>();

    private UnicodeWordBoundaryVerifier() {
    }

    /**
     * @param expression        the expression Hyperscan matched
     * @param text              the exact text that was scanned (the stripped text)
     * @param start             match start, Java char index (inclusive)
     * @param endExclusive      match end, Java char index (exclusive)
     * @return false only when the hit is a {@code \b} false positive; true otherwise
     */
    public static boolean confirms(Expression expression, String text, int start, int endExclusive) {
        String pattern = expression.getExpression();
        if (pattern == null || !pattern.contains("\\b")) {
            return true;
        }
        Set<ExpressionFlag> flags = expression.getFlags();
        if (flags == null || !flags.contains(ExpressionFlag.SOM_LEFTMOST)) {
            return true;
        }
        if (start < 0 || endExclusive > text.length() || start > endExclusive) {
            return true;
        }
        Optional<Pattern> javaPattern = javaPatternFor(pattern, flags);
        if (javaPattern.isEmpty()) {
            return true;
        }
        Matcher matcher = javaPattern.get().matcher(text);
        matcher.region(start, endExclusive).useTransparentBounds(true).useAnchoringBounds(false);
        return matcher.lookingAt();
    }

    private static Optional<Pattern> javaPatternFor(String pattern, Set<ExpressionFlag> flags) {
        String key = flags.contains(ExpressionFlag.CASELESS) + "|" + flags.contains(ExpressionFlag.DOTALL) + "|"
                + flags.contains(ExpressionFlag.MULTILINE) + "|" + pattern;
        Optional<Pattern> cached = CACHE.get(key);
        if (cached != null) {
            return cached;
        }
        if (CACHE.size() >= MAX_CACHE_ENTRIES) {
            CACHE.clear();
        }
        return CACHE.computeIfAbsent(key, k -> compile(pattern, flags));
    }

    private static Optional<Pattern> compile(String pattern, Set<ExpressionFlag> flags) {
        int javaFlags = 0;
        if (flags.contains(ExpressionFlag.CASELESS)) {
            javaFlags |= Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;
        }
        if (flags.contains(ExpressionFlag.DOTALL)) {
            javaFlags |= Pattern.DOTALL;
        }
        if (flags.contains(ExpressionFlag.MULTILINE)) {
            javaFlags |= Pattern.MULTILINE;
        }
        try {
            return Optional.of(Pattern.compile(WordBoundaries.forJava(pattern), javaFlags));
        } catch (PatternSyntaxException e) {
            log.debug("Word-boundary re-check skipped, Java cannot compile '{}': {}", pattern, e.getDescription());
            return Optional.empty();
        }
    }
}
