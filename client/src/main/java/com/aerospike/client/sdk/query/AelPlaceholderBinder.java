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

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

import com.aerospike.client.sdk.AerospikeComparator;
import com.aerospike.client.sdk.command.Buffer;

/**
 * Client-side substitution of {@code ?0}, {@code ?1}, ... placeholders in AEL templates.
 * Bound values are formatted as valid AEL literals before the expression is sent to the server.
 * <p>
 * The template is scanned once. A {@code ?} followed by digits is a placeholder only outside
 * string literals ({@code '...'}, {@code "..."}), regex literals ({@code /.../}) and block
 * comments (<code>/* ... *&#47;</code>), which are copied unchanged. So {@code 'what?0'} and
 * {@code /012?3/} keep their {@code ?}. Bound values are not scanned again, so a string value
 * that contains {@code ?5} is sent as it is.
 */
public final class AelPlaceholderBinder {

    /**
     * Maximum length in characters of a number literal the server accepts.
     */
    static final int MAX_NUMBER_LENGTH = 64;

    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private AelPlaceholderBinder() {
    }

    /**
     * Replace {@code ?N} placeholders (zero-based) with formatted AEL literals.
     *
     * @param template AEL template containing {@code ?0}, {@code ?1}, ...
     * @param params   bound parameter values
     * @return AEL string with all placeholders substituted
     */
    public static String bind(String template, Object... params) {
        if (template == null) {
            throw new IllegalArgumentException("AEL template must not be null");
        }
        Object[] values = params != null ? params : new Object[0];

        StringBuilder sb = new StringBuilder(template.length() + 16);
        int length = template.length();
        int i = 0;

        // Last character outside whitespace and comments, to tell a regex literal from division.
        char previous = 0;

        while (i < length) {
            char c = template.charAt(i);

            if (c == '\'' || c == '"') {
                int end = endOfQuoted(template, i, c);
                sb.append(template, i, end);
                previous = c;
                i = end;
            }
            else if (c == '/' && i + 1 < length && template.charAt(i + 1) == '*') {
                int end = template.indexOf("*/", i + 2);
                end = (end < 0) ? length : end + 2;
                sb.append(template, i, end);
                i = end;
            }
            else if (c == '/' && ! endsOperand(previous)) {
                int end = endOfRegex(template, i);
                sb.append(template, i, end);
                previous = '/';
                i = end;
            }
            else if (c == '?' && i + 1 < length && isDigit(template.charAt(i + 1))) {
                int end = i + 1;

                while (end < length && isDigit(template.charAt(end))) {
                    end++;
                }
                sb.append(formatLiteral(value(values, template.substring(i + 1, end))));
                previous = '0';
                i = end;
            }
            else {
                sb.append(c);

                if (! Character.isWhitespace(c)) {
                    previous = c;
                }
                i++;
            }
        }
        return sb.toString();
    }

    private static Object value(Object[] values, String digits) {
        int index;

        try {
            index = Integer.parseInt(digits);
        }
        catch (NumberFormatException nfe) {
            index = -1;
        }

        if (index < 0 || index >= values.length || values[index] == null) {
            throw new IllegalArgumentException("Missing value for placeholder ?" + digits);
        }
        return values[index];
    }

    /**
     * Return the index after the string literal that starts with the quote at {@code start}. A
     * backslash escapes the next character. An unterminated literal ends at the end of the
     * template; the server reports it.
     */
    private static int endOfQuoted(String template, int start, char quote) {
        int length = template.length();
        int i = start + 1;

        while (i < length) {
            char c = template.charAt(i);

            if (c == '\\') {
                i += 2;
            }
            else if (c == quote) {
                return i + 1;
            }
            else {
                i++;
            }
        }
        return length;
    }

    /**
     * Return the index after the regex literal that starts with the slash at {@code start},
     * before any flags. A backslash escapes the next character, and a slash inside a character
     * class does not end the literal. An unterminated literal ends at the end of the template.
     */
    private static int endOfRegex(String template, int start) {
        int length = template.length();
        int i = start + 1;
        boolean inClass = false;

        while (i < length) {
            char c = template.charAt(i);

            if (c == '\\') {
                i += 2;
                continue;
            }

            if (c == '[') {
                inClass = true;
            }
            else if (c == ']') {
                inClass = false;
            }
            else if (c == '/' && ! inClass) {
                return i + 1;
            }
            i++;
        }
        return length;
    }

    /**
     * Return true when {@code c} can end an operand, so a following {@code /} is division and
     * does not start a regex literal. A regex literal follows an operator or punctuation, such
     * as {@code =~} or {@code pattern:}.
     */
    private static boolean endsOperand(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '@' || c == ')' || c == ']' ||
            c == '}' || c == '\'' || c == '"';
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    /**
     * Format a Java value as an AEL literal suitable for substitution into an expression.
     */
    public static String formatLiteral(Object value) {
        if (value == null) {
            throw new IllegalArgumentException("Cannot format null as AEL literal");
        }
        if (value instanceof String s) {
            return formatString(s);
        }
        if (value instanceof Boolean b) {
            return b ? "true" : "false";
        }
        if (value instanceof Integer || value instanceof Long || value instanceof Short ||
            value instanceof Byte) {
            return value.toString();
        }
        if (value instanceof Float f) {
            // Float.toString gives the shortest decimal that reads back as the same float, so 0.1f
            // is 0.1 and not the 0.10000000149011612 of the value widened to a double.
            return formatFloat(f, Float.toString(f));
        }
        if (value instanceof Double d) {
            return formatFloat(d, Double.toString(d));
        }
        if (value instanceof byte[] bytes) {
            return "X'" + Buffer.bytesToHexString(bytes) + "'";
        }
        if (value instanceof List<?> list) {
            return formatList(list);
        }
        if (value instanceof Map<?, ?> map) {
            return formatMap(map);
        }
        throw new UnsupportedOperationException(
                "Cannot format value of type " + value.getClass().getSimpleName() + " as AEL literal");
    }

    /**
     * Quote a string as an AEL string literal. The value is single quoted, or double quoted when it
     * contains a single quote and no double quote. A backslash and the quote character are escaped,
     * so the server reads back exactly the value: {@code c:\temp} keeps its backslash instead of
     * becoming a tab, and a trailing backslash cannot escape the closing quote. Control characters
     * are escaped as {@code \n}, {@code \t}, {@code \r}, {@code \0} or {@code \xHH}.
     */
    private static String formatString(String value) {
        char quote = (value.indexOf('\'') >= 0 && value.indexOf('"') < 0) ? '"' : '\'';
        StringBuilder sb = new StringBuilder(value.length() + 2);
        sb.append(quote);

        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);

            switch (c) {
            case '\\':
                sb.append("\\\\");
                break;

            case '\n':
                sb.append("\\n");
                break;

            case '\t':
                sb.append("\\t");
                break;

            case '\r':
                sb.append("\\r");
                break;

            case '\0':
                // \x00 when a digit follows, so the digit is not read as part of the escape.
                boolean digitNext = i + 1 < value.length() && isDigit(value.charAt(i + 1));
                sb.append(digitNext ? "\\x00" : "\\0");
                break;

            default:
                if (c == quote) {
                    sb.append('\\').append(c);
                }
                else if (c < 0x20 || c == 0x7F) {
                    sb.append("\\x").append(HEX[c >> 4]).append(HEX[c & 0xF]);
                }
                else {
                    sb.append(c);
                }
                break;
            }
        }
        sb.append(quote);
        return sb.toString();
    }

    /**
     * Format a float or double as a plain decimal, which never has an exponent. {@code text} is the
     * shortest decimal that reads back as the same value: Float.toString or Double.toString.
     *
     * @throws IllegalArgumentException if the value is not finite, or its plain decimal is longer
     *     than the server accepts for a number ({@link #MAX_NUMBER_LENGTH} characters), as for very
     *     large or very small magnitudes such as 1e100 or 1e-100
     */
    private static String formatFloat(double value, String text) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            throw new IllegalArgumentException("Cannot format non-finite float value: " + value);
        }

        String plain = new BigDecimal(text).stripTrailingZeros().toPlainString();

        if (plain.indexOf('.') < 0) {
            plain = plain + ".0";
        }

        if (plain.length() > MAX_NUMBER_LENGTH) {
            throw new IllegalArgumentException("Float value " + text + " is longer than " + MAX_NUMBER_LENGTH +
                " characters as an AEL literal: " + plain);
        }
        return plain;
    }

    private static String formatList(List<?> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(formatLiteral(list.get(i)));
        }
        sb.append(']');
        return sb.toString();
    }

    private static String formatMap(Map<?, ?> map) {
        SortedMap<Object, Object> sorted = toSortedMap(map);
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<Object, Object> entry : sorted.entrySet()) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(formatMapKey(entry.getKey())).append(": ").append(formatLiteral(entry.getValue()));
        }
        sb.append('}');
        return sb.toString();
    }

    private static SortedMap<Object, Object> toSortedMap(Map<?, ?> map) {
        if (map instanceof SortedMap<?, ?> sortedMap) {
            @SuppressWarnings("unchecked")
            SortedMap<Object, Object> objectMap = (SortedMap<Object, Object>) sortedMap;
            return objectMap;
        }
        SortedMap<Object, Object> sorted = new TreeMap<>(new AerospikeComparator());
        @SuppressWarnings("unchecked")
        Map<Object, Object> objectMap = (Map<Object, Object>) map;
        sorted.putAll(objectMap);
        return sorted;
    }

    private static String formatMapKey(Object key) {
        if (key instanceof String || key instanceof Integer || key instanceof Long || key instanceof Short ||
            key instanceof Byte || key instanceof byte[]) {
            return formatLiteral(key);
        }
        throw new UnsupportedOperationException(
                "Map key type not supported for AEL literal: " + key.getClass().getSimpleName());
    }
}
