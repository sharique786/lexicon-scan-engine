package com.db.macs3.ecomms.spectre.util;

import org.junit.jupiter.api.Test;

import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

class WordBoundariesTest {

    private static boolean finds(String pattern, String text) {
        return Pattern.compile(WordBoundaries.forJava(pattern),
                Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS).matcher(text).find();
    }

    @Test
    void rewrite_onlyTouchesBoundaryAssertions() {
        String wb = WordBoundaries.BOUNDARY;
        assertThat(WordBoundaries.forJava("\\bab\\b")).isEqualTo(wb + "ab" + wb);
        assertThat(WordBoundaries.forJava("plain")).isEqualTo("plain");
        assertThat(WordBoundaries.forJava("a\\\\b")).isEqualTo("a\\\\b");
        assertThat(WordBoundaries.forJava("[\\b]x")).isEqualTo("[\\b]x");
        assertThat(WordBoundaries.forJava("[]\\b]\\b")).isEqualTo("[]\\b]" + wb);
        assertThat(WordBoundaries.forJava("\\Q\\b\\E\\b")).isEqualTo("\\Q\\b\\E" + wb);
    }

    @Test
    void latinFamilyLettersAreWordCharacters() {
        assertThat(finds("\\bber\\b", "über")).isFalse();
        assertThat(finds("\\bhello\\b", "helloпривет")).isFalse();
        assertThat(finds("\\bprice\\b", "priceτιμή")).isFalse();
        assertThat(finds("\\bcafe\\b", "café")).isFalse(); // decomposed accent stays inside the word
        assertThat(finds("\\bwa\\b", "wa1")).isFalse();
        assertThat(finds("\\bwa\\b", "wa_x")).isFalse();
    }

    @Test
    void otherScriptsAndPunctuationEndAWord() {
        assertThat(finds("\\bWhatsApp\\b", "用WhatsApp聊")).isTrue();
        assertThat(finds("\\bstock\\b", "stockが")).isTrue();
        assertThat(finds("\\bstock\\b", "stock을")).isTrue();
        assertThat(finds("\\bmarket\\b", "سوقmarket")).isTrue();
        assertThat(finds("\\bprice\\b", "ราคาprice")).isTrue();
        assertThat(finds("\\bsmile\\b", "smile🙂")).isTrue();
        assertThat(finds("\\bber\\b", "«ber»")).isTrue();
        assertThat(finds("\\bber\\b", "ber x")).isTrue();
        assertThat(finds("\\bprice\\b", "ＸpriceＸ")).isTrue(); // fullwidth letters are not Latin-family words here
    }
}
