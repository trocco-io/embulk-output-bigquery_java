package org.embulk.output.bigquery_java.converter;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;

// Ruby's BigDecimal(), which the ruby plugin reads a string into a NUMERIC with, as its runtime
// (embulk 0.9's JRuby 9.1, Ruby 2.3) answers. Written from what that runtime accepts and returns,
// and checked against it case by case (TestRubyNumber, with the values generated there by
// src/test/resources/ruby_number/generate.rb).
//
// That runtime refuses no text: it reads the number a text begins with and drops the rest, and
// a text that begins with none is 0. "1,000" is 1, and "abc" and "" are 0. The same here, for a
// text to give here what it gives with the ruby plugin.
public final class RubyDecimal {
  private static final RubyDecimal NAN = new RubyDecimal(null, "NaN");
  private static final RubyDecimal INFINITY = new RubyDecimal(null, "Infinity");
  private static final RubyDecimal NEGATIVE_INFINITY = new RubyDecimal(null, "-Infinity");
  private static final RubyDecimal ZERO = new RubyDecimal(BigDecimal.ZERO, null);

  private static final String LINE_BREAKS = "\n\r\u0085\u2028\u2029";

  private static final BigInteger LARGEST_EXPONENT = BigInteger.valueOf(Integer.MAX_VALUE);
  private static final BigInteger SMALLEST_EXPONENT = BigInteger.valueOf(-Integer.MAX_VALUE);

  // Null for a NaN or an infinity, which `special` then names as ruby writes it.
  private final BigDecimal value;
  private final String special;

  private RubyDecimal(BigDecimal value, String special) {
    this.value = value;
    this.special = special;
  }

  // BigDecimal(text): what the text begins with, after the spaces and control characters at
  // both ends, of
  //
  //   a sign, digits, a point and digits, then "e" or "d" (in either case), a sign and digits
  //
  // each part optional, and underscores anywhere but in front, as if they were not there. An
  // exponent with no digit is none. "NaN", "Infinity", "+Infinity" and "-Infinity"
  // are those, written exactly so and alone. An exponent that 32 bits can't hold makes an
  // infinity, whatever the digits before it. And one oddity: a text with an exponent letter right
  // after its digits and a line break anywhere after that letter is 0 ("7e1" then a new line and
  // more), unless its exponent makes an infinity.
  public static RubyDecimal parse(String text) {
    String trimmed = text.trim();
    switch (trimmed) {
      case "NaN":
        return NAN;
      case "Infinity":
      case "+Infinity":
        return INFINITY;
      case "-Infinity":
        return NEGATIVE_INFINITY;
      default:
        break;
    }
    // Underscores are no part of the text, wherever they are, except the one it begins with.
    if (trimmed.length() > 1) {
      trimmed = trimmed.charAt(0) + trimmed.substring(1).replace("_", "");
    }
    int length = trimmed.length();
    int at = 0;
    boolean negative = at < length && trimmed.charAt(at) == '-';
    if (negative || (at < length && trimmed.charAt(at) == '+')) {
      at++;
    }
    StringBuilder digits = new StringBuilder();
    at = digits(trimmed, at, digits);
    int fractionDigits = 0;
    if (at < length && trimmed.charAt(at) == '.') {
      int integerDigits = digits.length();
      at = digits(trimmed, at + 1, digits);
      fractionDigits = digits.length() - integerDigits;
    }
    BigInteger exponent = BigInteger.ZERO;
    boolean lineBreakAfterExponent = false;
    if (at < length && "eEdD".indexOf(trimmed.charAt(at)) >= 0) {
      at++;
      lineBreakAfterExponent = hasLineBreak(trimmed, at);
      boolean negativeExponent = at < length && trimmed.charAt(at) == '-';
      if (negativeExponent || (at < length && trimmed.charAt(at) == '+')) {
        at++;
      }
      StringBuilder exponentDigits = new StringBuilder();
      digits(trimmed, at, exponentDigits);
      if (exponentDigits.length() > 0) {
        exponent = new BigInteger(exponentDigits.toString());
        if (negativeExponent) {
          exponent = exponent.negate();
        }
      }
    }
    if (exponent.compareTo(LARGEST_EXPONENT) > 0 || exponent.compareTo(SMALLEST_EXPONENT) < 0) {
      return negative ? NEGATIVE_INFINITY : INFINITY;
    }
    if (lineBreakAfterExponent || digits.length() == 0) {
      return ZERO;
    }
    BigInteger unscaled = new BigInteger(digits.toString());
    long scale = (long) fractionDigits - exponent.intValue();
    // Too small for a BigDecimal to hold: 0, as in JRuby.
    if (scale > Integer.MAX_VALUE) {
      return ZERO;
    }
    return new RubyDecimal(
        new BigDecimal(negative ? unscaled.negate() : unscaled, (int) scale), null);
  }

  // The value of a number that is one already.
  public static RubyDecimal of(BigDecimal value) {
    return new RubyDecimal(value, null);
  }

  // BigDecimal(value.to_s) of a Float, which is how ruby reads a number in a RECORD's JSON: the
  // digits Float#to_s writes.
  public static RubyDecimal of(double value) {
    if (Double.isNaN(value)) {
      return NAN;
    }
    if (Double.isInfinite(value)) {
      return value > 0 ? INFINITY : NEGATIVE_INFINITY;
    }
    // JRuby's Float#to_s writes the digits java writes, except from 1e19 to 1e20: 15 of them
    // there, a 5 after them dropped. Java is Java 8 here, which this is built for: from Java 19
    // on Double.toString() writes fewer digits for some numbers (1e23), not what JRuby 9.1 wrote,
    // and the golden cases fail there.
    double size = Math.abs(value);
    if (size >= 1e19 && size < 1e20) {
      return of(BigDecimal.valueOf(value).round(new MathContext(15, RoundingMode.HALF_DOWN)));
    }
    return of(BigDecimal.valueOf(value));
  }

  // round(scale, BigDecimal::ROUND_CEILING): no more than `scale` digits after the point, the
  // rest dropped toward the larger number. A NaN and an infinity stay what they are.
  public RubyDecimal roundCeiling(int scale) {
    if (value == null || value.scale() <= scale) {
      return this;
    }
    // Smaller than the last digit kept: the result without the division, which would be by a
    // power of ten as long as the exponent is small.
    if ((long) value.precision() - value.scale() <= -(long) scale) {
      return value.signum() > 0 ? of(BigDecimal.valueOf(1, scale)) : ZERO;
    }
    return of(value.setScale(scale, RoundingMode.CEILING));
  }

  // False for a NaN and an infinity.
  public boolean isFinite() {
    return value != null;
  }

  // The number, null for a NaN and an infinity.
  public BigDecimal value() {
    return value;
  }

  // As ruby writes a NaN and an infinity, "NaN", "Infinity" and "-Infinity"; the number
  // otherwise.
  @Override
  public String toString() {
    return value == null ? special : value.toString();
  }

  private static boolean hasLineBreak(String text, int start) {
    for (int at = start; at < text.length(); at++) {
      if (LINE_BREAKS.indexOf(text.charAt(at)) >= 0) {
        return true;
      }
    }
    return false;
  }

  private static boolean isDigit(String text, int at) {
    return at < text.length() && text.charAt(at) >= '0' && text.charAt(at) <= '9';
  }

  // Appends the digits at `start` and returns where they end.
  private static int digits(String text, int start, StringBuilder digits) {
    int at = start;
    while (isDigit(text, at)) {
      digits.append(text.charAt(at++));
    }
    return at;
  }
}
