package org.embulk.output.bigquery_java.converter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.Test;

// RubyNumber and RubyDecimal against the ruby plugin's own runtime: every case of
// ruby_number/expected.tsv, with
// the value JRuby 9.1 gives it (generated there by ruby_number/generate.rb, see it for the format
// of a line and how to add one).
public class TestRubyNumber {
  private static final Pattern ESCAPE = Pattern.compile("\\\\u\\{([0-9a-fA-F]+)\\}|\\\\(.)");

  // Where RubyNumber is not JRuby, on purpose: the value expected here instead of JRuby's.
  private static final Map<String, String> KNOWN_DIFFERENCES = new HashMap<>();

  static {
    // JRuby keeps 30 digits of a number and drops the rest, which makes this one the Float
    // below the nearest one. The nearest one here.
    KNOWN_DIFFERENCES.put("float\t9007199254740993.000000000000001", "9007199254740994.0");
    // JRuby makes an Integer past 64 bits that is halfway between two Floats the larger one.
    // The even one here, as for any other number.
    KNOWN_DIFFERENCES.put("integer_to_float\t18446744073709553664", "1.8446744073709552e+19");
    // The same Integer written as a text for a Float, which is read as an Integer first.
    KNOWN_DIFFERENCES.put("float\t0x10000000000000800", "1.8446744073709552e+19");
  }

  @Test
  public void testEveryCaseReadsAsRubyReadsIt() throws IOException {
    List<String> mismatches = new ArrayList<>();
    int count = 0;
    try (BufferedReader in =
        new BufferedReader(
            new InputStreamReader(
                getClass().getResourceAsStream("/ruby_number/expected.tsv"),
                StandardCharsets.UTF_8))) {
      String line;
      while ((line = in.readLine()) != null) {
        String[] fields = line.split("\t", -1);
        String kind = fields[0];
        String text = fields[1];
        String expected = KNOWN_DIFFERENCES.getOrDefault(kind + "\t" + text, fields[2]);
        String actual;
        try {
          actual = convert(kind, unescape(text));
        } catch (NumberFormatException e) {
          actual = "ERR";
        }
        count++;
        if (!same(kind, expected, actual)) {
          mismatches.add(String.format("%s %s: ruby %s, java %s", kind, text, expected, actual));
        }
      }
    }
    assertTrue(count > 100);
    assertEquals(String.join("\n", mismatches), 0, mismatches.size());
  }

  // However long the text is: nothing here goes deeper for a longer one.
  @Test
  public void testReadsAVeryLongNumber() {
    StringBuilder digits = new StringBuilder("1");
    for (int i = 0; i < 100_000; i++) {
      digits.append("_1");
    }
    assertEquals(100_001, RubyNumber.integer(digits.toString()).toString().length());
    assertEquals(Double.POSITIVE_INFINITY, RubyNumber.toFloat(digits.toString()), 0);
    assertEquals(1.1111111111111112, RubyNumber.toFloat("1." + digits), 0);
    assertEquals(1.0, RubyNumber.toFloat("1e-" + digits.toString().replace('1', '0')), 0);
  }

  private static String convert(String kind, String text) {
    switch (kind) {
      case "integer":
        return RubyNumber.integer(text).toString();
      case "float":
        return Double.toString(RubyNumber.toFloat(text));
      case "float_to_integer":
        return RubyNumber.integer(RubyNumber.toFloat(text)).toString();
      case "integer_to_float":
        return Double.toString(RubyNumber.toFloat(RubyNumber.integer(text)));
      case "decimal":
        return RubyDecimal.parse(text).roundCeiling(9).toString();
      case "float_to_s":
        return RubyNumber.text(RubyNumber.toFloat(text));
      case "float_to_decimal":
        return RubyDecimal.of(RubyNumber.toFloat(text)).roundCeiling(9).toString();
      default:
        throw new IllegalArgumentException(kind);
    }
  }

  // A Float is not written the same by the two, "1.0e+20" and "1.0E20": compared as the value
  // each of the two texts stands for, the sign of a zero included.
  private static boolean same(String kind, String expected, String actual) {
    if (kind.equals("decimal") || kind.equals("float_to_decimal")) {
      return sameDecimal(expected, actual);
    }
    boolean isFloat = kind.equals("float") || kind.equals("integer_to_float");
    if (!isFloat || expected.equals("ERR") || actual.equals("ERR")) {
      return expected.equals(actual);
    }
    return Double.compare(Double.parseDouble(expected), Double.parseDouble(actual)) == 0;
  }

  // A BigDecimal is not written the same by the two either, "1000.0" and "1E+3": compared as
  // numbers, and a NaN or an infinity as its name.
  private static boolean sameDecimal(String expected, String actual) {
    if (!Character.isDigit(expected.charAt(expected.length() - 1))
        || !Character.isDigit(actual.charAt(actual.length() - 1))) {
      return expected.equals(actual);
    }
    return new BigDecimal(expected).compareTo(new BigDecimal(actual)) == 0;
  }

  private static String unescape(String text) {
    Matcher matcher = ESCAPE.matcher(text);
    StringBuffer buffer = new StringBuffer();
    while (matcher.find()) {
      String replacement;
      if (matcher.group(1) != null) {
        replacement = new String(Character.toChars(Integer.parseInt(matcher.group(1), 16)));
      } else {
        replacement = unescaped(matcher.group(2).charAt(0));
      }
      matcher.appendReplacement(buffer, Matcher.quoteReplacement(replacement));
    }
    matcher.appendTail(buffer);
    return buffer.toString();
  }

  private static String unescaped(char c) {
    switch (c) {
      case 't':
        return "\t";
      case 'n':
        return "\n";
      case 'v':
        return "\u000B";
      case 'f':
        return "\f";
      case 'r':
        return "\r";
      case '0':
        return "\0";
      case 's':
        return " ";
      case '\\':
        return "\\";
      default:
        throw new IllegalArgumentException("\\" + c);
    }
  }
}
