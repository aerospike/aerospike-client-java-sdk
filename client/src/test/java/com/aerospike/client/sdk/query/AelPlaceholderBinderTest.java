/*
 * Copyright 2012-2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.aerospike.client.sdk.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;

import com.aerospike.client.sdk.AerospikeComparator;

public class AelPlaceholderBinderTest {

    @Test
    void bindSubstitutesInOrder() {
        PreparedAel p = PreparedAel.prepare("$.name == ?0 and $.x > ?1");
        assertThat(p.formValue("ael", 5)).isEqualTo("$.name == 'ael' and $.x > 5");
    }

    @Test
    void bindSubstitutesOutOfOrder() {
        assertThat(AelPlaceholderBinder.bind("?1 > ?0", 5, 10)).isEqualTo("10 > 5");
    }

    @Test
    void missingPlaceholderThrows() {
        assertThatThrownBy(() -> PreparedAel.prepare("$.x > ?0").formValue())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing value for placeholder ?0");
    }

    @Test
    void nullParamThrows() {
        assertThatThrownBy(() -> PreparedAel.prepare("$.x > ?0").formValue((Object) null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing value for placeholder ?0");
    }

    @Test
    void bareQuestionMarkIsNotSubstituted() {
        assertThat(AelPlaceholderBinder.bind("$.x > ? and $.y > ?0", 5))
                .isEqualTo("$.x > ? and $.y > 5");
    }

    @Test
    void extraParamsAreIgnored() {
        assertThat(PreparedAel.prepare("$.x > ?0").formValue(5, 99)).isEqualTo("$.x > 5");
    }

    @Test
    void regexOptionalGroupIsNotAPlaceholder() {
        assertThat(AelPlaceholderBinder.bind("$.code =~ /012?3/")).isEqualTo("$.code =~ /012?3/");
        assertThat(AelPlaceholderBinder.bind("$.code =~ /012?3/ and $.x > ?0", "x"))
                .isEqualTo("$.code =~ /012?3/ and $.x > 'x'");
        assertThat(AelPlaceholderBinder.bind("$.code =~ /012?3/ and $.x > ?3", "a", "b", "c", "d"))
                .isEqualTo("$.code =~ /012?3/ and $.x > 'd'");
    }

    @Test
    void regexQuantifierIsKept() {
        assertThat(AelPlaceholderBinder.bind("$.s =~ /ab?1/i and $.n == ?1", 0, 7))
                .isEqualTo("$.s =~ /ab?1/i and $.n == 7");
    }

    @Test
    void regexWithEscapedSlashAndCharacterClass() {
        assertThat(AelPlaceholderBinder.bind("$.p =~ /a\\/b?1[/?2]c?3/ and $.n == ?0", 5))
                .isEqualTo("$.p =~ /a\\/b?1[/?2]c?3/ and $.n == 5");
    }

    @Test
    void regexReplacePatternArgument() {
        assertThat(AelPlaceholderBinder.bind("$.s.regexReplace(pattern: /x?0/g, replace: ?0) == ?1", "y", "z"))
                .isEqualTo("$.s.regexReplace(pattern: /x?0/g, replace: 'y') == 'z'");
    }

    @Test
    void regexInPathFilter() {
        assertThat(AelPlaceholderBinder.bind("$.store.book.*[?(@.title =~ /Lord?1/)].price > ?0", 10))
                .isEqualTo("$.store.book.*[?(@.title =~ /Lord?1/)].price > 10");
    }

    @Test
    void divisionIsNotARegex() {
        assertThat(AelPlaceholderBinder.bind("$.a / ?0 > ?1", 2, 3)).isEqualTo("$.a / 2 > 3");
        assertThat(AelPlaceholderBinder.bind("($.a + ?0) / ?1 / ?2 > 1", 1, 2, 3))
                .isEqualTo("($.a + 1) / 2 / 3 > 1");
        assertThat(AelPlaceholderBinder.bind("$.m.'k' / ?0 > 1", 4)).isEqualTo("$.m.'k' / 4 > 1");
        assertThat(AelPlaceholderBinder.bind("?0 / ?1 == ?2", 6, 3, 2)).isEqualTo("6 / 3 == 2");
    }

    @Test
    void divisionAfterLoopVariableIsNotARegex() {
        assertThat(AelPlaceholderBinder.bind("$.s.modify(@ / ?0)", 2)).isEqualTo("$.s.modify(@ / 2)");
        assertThat(AelPlaceholderBinder.bind("$.l.[?(@ / ?0 > ?1)]", 2, 3)).isEqualTo("$.l.[?(@ / 2 > 3)]");
    }

    @Test
    void stringLiteralsAreNotScanned() {
        assertThat(AelPlaceholderBinder.bind("$.q == 'what?0' and $.r == \"how?1\" and $.n == ?0", 5))
                .isEqualTo("$.q == 'what?0' and $.r == \"how?1\" and $.n == 5");
    }

    @Test
    void escapedQuoteDoesNotEndStringLiteral() {
        assertThat(AelPlaceholderBinder.bind("$.q == 'it\\'s ?0' and $.n == ?0", 5))
                .isEqualTo("$.q == 'it\\'s ?0' and $.n == 5");
    }

    @Test
    void blobLiteralIsNotScanned() {
        assertThat(AelPlaceholderBinder.bind("$.b == X'3f30' and $.n == ?0", 1))
                .isEqualTo("$.b == X'3f30' and $.n == 1");
    }

    @Test
    void blockCommentIsNotScanned() {
        assertThat(AelPlaceholderBinder.bind("/* ?9 */ $.n == ?0 /* ?1 */", 5))
                .isEqualTo("/* ?9 */ $.n == 5 /* ?1 */");
    }

    @Test
    void boundValueContainingPlaceholderIsNotRescanned() {
        assertThat(AelPlaceholderBinder.bind("$.q == ?0 and $.n == ?1", "a?5", 2))
                .isEqualTo("$.q == 'a?5' and $.n == 2");
        assertThat(AelPlaceholderBinder.bind("$.q == ?0", "?0")).isEqualTo("$.q == '?0'");
    }

    @Test
    void multiDigitPlaceholder() {
        Object[] params = new Object[12];
        java.util.Arrays.fill(params, 0);
        params[11] = 42;
        assertThat(AelPlaceholderBinder.bind("$.x == ?11", params)).isEqualTo("$.x == 42");
    }

    @Test
    void placeholderIndexTooLargeThrows() {
        assertThatThrownBy(() -> AelPlaceholderBinder.bind("$.x > ?99999999999", 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing value for placeholder ?99999999999");
    }

    @Test
    void placeholderOutsideLiteralsStillRequiresValue() {
        assertThatThrownBy(() -> AelPlaceholderBinder.bind("$.code =~ /012?3/ and $.x > ?3", 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing value for placeholder ?3");
    }

    @Test
    void unterminatedLiteralsAreCopied() {
        assertThat(AelPlaceholderBinder.bind("$.n == ?0 and $.q == 'abc?0", 1))
                .isEqualTo("$.n == 1 and $.q == 'abc?0");
        assertThat(AelPlaceholderBinder.bind("$.n == ?0 and $.q =~ /abc?0", 1))
                .isEqualTo("$.n == 1 and $.q =~ /abc?0");
    }

    @Test
    void formatStringSingleQuotes() {
        assertThat(AelPlaceholderBinder.formatLiteral("ael")).isEqualTo("'ael'");
    }

    @Test
    void formatStringDoubleQuotesWhenSingleQuotePresent() {
        assertThat(AelPlaceholderBinder.formatLiteral("it's")).isEqualTo("\"it's\"");
    }

    @Test
    void formatStringEscapesBackslash() {
        assertThat(AelPlaceholderBinder.formatLiteral("c:\\temp")).isEqualTo("'c:\\\\temp'");
        assertThat(AelPlaceholderBinder.formatLiteral("a\\d")).isEqualTo("'a\\\\d'");
        assertThat(AelPlaceholderBinder.formatLiteral("\\\\")).isEqualTo("'\\\\\\\\'");
    }

    @Test
    void formatStringTrailingBackslashCannotEscapeQuote() {
        assertThat(AelPlaceholderBinder.formatLiteral("abc\\")).isEqualTo("'abc\\\\'");
        assertThat(AelPlaceholderBinder.bind("$.q == ?0 or $.r == ?1", "abc\\", "x' or true or '"))
                .isEqualTo("$.q == 'abc\\\\' or $.r == \"x' or true or '\"");
    }

    @Test
    void formatStringWithBothQuotesEscapesSingleQuote() {
        assertThat(AelPlaceholderBinder.formatLiteral("it's \"x\"")).isEqualTo("'it\\'s \"x\"'");
        assertThat(AelPlaceholderBinder.formatLiteral("'\"\\")).isEqualTo("'\\'\"\\\\'");
    }

    @Test
    void formatStringDoubleQuotedEscapesBackslash() {
        assertThat(AelPlaceholderBinder.formatLiteral("it's c:\\temp")).isEqualTo("\"it's c:\\\\temp\"");
    }

    @Test
    void formatStringEscapesNewlineAndTab() {
        assertThat(AelPlaceholderBinder.formatLiteral("a\nb\tc")).isEqualTo("'a\\nb\\tc'");
    }

    @Test
    void formatStringEscapesCarriageReturnAndNul() {
        assertThat(AelPlaceholderBinder.formatLiteral("a\r\nb")).isEqualTo("'a\\r\\nb'");
        assertThat(AelPlaceholderBinder.formatLiteral("a\0b")).isEqualTo("'a\\0b'");
        assertThat(AelPlaceholderBinder.formatLiteral("\0")).isEqualTo("'\\0'");
    }

    @Test
    void formatStringNulBeforeDigitUsesHexEscape() {
        assertThat(AelPlaceholderBinder.formatLiteral("a\u00001")).isEqualTo("'a\\x001'");
    }

    @Test
    void formatStringEscapesOtherControlCharactersAsHex() {
        assertThat(AelPlaceholderBinder.formatLiteral("\u0001\u001b[0m\u007f"))
                .isEqualTo("'\\x01\\x1B[0m\\x7F'");
    }

    @Test
    void formatStringKeepsNonControlCharacters() {
        assertThat(AelPlaceholderBinder.formatLiteral("caf\u00e9 \u03a9 \ud83d\ude00"))
                .isEqualTo("'caf\u00e9 \u03a9 \ud83d\ude00'");
    }

    @Test
    void formatBooleanLowerCase() {
        assertThat(AelPlaceholderBinder.formatLiteral(true)).isEqualTo("true");
        assertThat(AelPlaceholderBinder.formatLiteral(false)).isEqualTo("false");
    }

    @Test
    void formatIntegerAndLong() {
        assertThat(AelPlaceholderBinder.formatLiteral(42)).isEqualTo("42");
        assertThat(AelPlaceholderBinder.formatLiteral(42L)).isEqualTo("42");
    }

    @Test
    void formatFloatWithoutExponent() {
        String bound = PreparedAel.prepare("$.x > ?0").formValue(1e10);
        assertThat(bound).isEqualTo("$.x > 10000000000.0");
        assertThat(bound.toLowerCase()).doesNotContain("e");
    }

    @Test
    void formatSmallFloatWithoutExponent() {
        String bound = PreparedAel.prepare("$.x > ?0").formValue(0.0000001);
        assertThat(bound.toLowerCase()).doesNotContain("e");
        assertThat(bound).contains(".");
    }

    @Test
    void formatFloatWithoutWideningToDouble() {
        assertThat(AelPlaceholderBinder.formatLiteral(0.1f)).isEqualTo("0.1");
        assertThat(AelPlaceholderBinder.formatLiteral(1.5f)).isEqualTo("1.5");
        assertThat(AelPlaceholderBinder.formatLiteral(-2.7f)).isEqualTo("-2.7");
        assertThat(AelPlaceholderBinder.formatLiteral(100f)).isEqualTo("100.0");
        assertThat(AelPlaceholderBinder.formatLiteral(1.0e-7f)).isEqualTo("0.0000001");
        assertThat(AelPlaceholderBinder.formatLiteral(1.0e10f)).isEqualTo("10000000000.0");
        assertThat(AelPlaceholderBinder.bind("$.x > ?0", 0.1f)).isEqualTo("$.x > 0.1");
    }

    @Test
    void nonFiniteFloatObjectThrows() {
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(Float.NaN))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(Float.POSITIVE_INFINITY))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void floatLiteralLongerThanServerLimitThrows() {
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(1.0e100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("longer than 64 characters");
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(1.0e-100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("longer than 64 characters");
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(Double.MAX_VALUE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(Double.MIN_VALUE))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void everyFloatFitsTheServerLimit() {
        assertThat(AelPlaceholderBinder.formatLiteral(Float.MAX_VALUE)).hasSize(41);
        assertThat(AelPlaceholderBinder.formatLiteral(-Float.MIN_VALUE)).hasSize(49);
    }

    @Test
    void floatLiteralAtServerLimitIsAccepted() {
        // 61 digits, a point and a zero: 63 characters.
        assertThat(AelPlaceholderBinder.formatLiteral(1.0e60)).hasSize(63).endsWith(".0");
        // A sign, 62 digits, a point and a zero: 65 characters.
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(-1.0e61))
                .isInstanceOf(IllegalArgumentException.class);
        // 0., 61 zeros and a 1: 64 characters.
        assertThat(AelPlaceholderBinder.formatLiteral(1.0e-62)).hasSize(64).startsWith("0.");
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(1.0e-63))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void formatShortAndByte() {
        assertThat(AelPlaceholderBinder.formatLiteral((short)7)).isEqualTo("7");
        assertThat(AelPlaceholderBinder.formatLiteral((short)-300)).isEqualTo("-300");
        assertThat(AelPlaceholderBinder.formatLiteral((byte)-3)).isEqualTo("-3");
        assertThat(AelPlaceholderBinder.bind("$.x == ?0 and $.y == ?1", (short)5, (byte)6))
                .isEqualTo("$.x == 5 and $.y == 6");
        assertThat(AelPlaceholderBinder.formatLiteral(java.util.Map.of((short)1, "a"))).isEqualTo("{1: 'a'}");
        assertThat(AelPlaceholderBinder.formatLiteral(java.util.Map.of((byte)2, "b"))).isEqualTo("{2: 'b'}");
    }

    @Test
    void formatDoubleAsPlainDecimal() {
        assertThat(AelPlaceholderBinder.formatLiteral(3.14)).isEqualTo("3.14");
        assertThat(AelPlaceholderBinder.formatLiteral(1.0e-7)).isEqualTo("0.0000001");
        assertThat(AelPlaceholderBinder.formatLiteral(100.0)).isEqualTo("100.0");
        assertThat(AelPlaceholderBinder.formatLiteral(0.0)).isEqualTo("0.0");
    }

    @Test
    void formatBlobAsHexLiteral() {
        byte[] data = new byte[] {1, 2, 3};
        assertThat(AelPlaceholderBinder.formatLiteral(data)).isEqualTo("X'010203'");
    }

    @Test
    void bindBlobInExpression() {
        PreparedAel blob = PreparedAel.prepare("$.b == ?0");
        assertThat(blob.formValue(new byte[] {(byte) 0xff, 0x00})).isEqualTo("$.b == X'ff00'");
    }

    @Test
    void formatList() {
        assertThat(AelPlaceholderBinder.formatLiteral(List.of(1, 2))).isEqualTo("[1, 2]");
    }

    @Test
    void formatMapWithSortedKeys() {
        Map<Object, Object> map = new LinkedHashMap<>();
        map.put("b", 2);
        map.put("a", 1);
        assertThat(AelPlaceholderBinder.formatLiteral(map)).isEqualTo("{'a': 1, 'b': 2}");
    }

    @Test
    void formatMapWithIntKey() {
        Map<Object, Object> map = new TreeMap<>(new AerospikeComparator());
        map.put(1, "one");
        assertThat(AelPlaceholderBinder.formatLiteral(map)).isEqualTo("{1: 'one'}");
    }

    @Test
    void prepareFactoryReturnsSameStatement() {
        PreparedAel p = PreparedAel.prepare("$.x > ?0");
        assertThat(p.getStatement()).isEqualTo("$.x > ?0");
    }

    @Test
    void preparedAelToStringReturnsStatement() {
        PreparedAel p = PreparedAel.prepare("$.x > ?0");
        assertThat(p.toString()).isEqualTo("$.x > ?0");
    }

    @Test
    void nonFiniteFloatThrows() {
        assertThatThrownBy(() -> AelPlaceholderBinder.formatLiteral(Double.NaN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-finite");
    }
}
