package org.embulk.output.bigquery_java.converter;

import java.math.BigDecimal;
import java.math.BigInteger;

// Ruby's Integer() and Float(), which the ruby plugin reads a string into an INTEGER or a FLOAT
// with, as its runtime (embulk 0.9's JRuby 9.1, Ruby 2.3) answers. Written from what that runtime
// accepts and returns, and checked against it case by case (TestRubyNumber, with the values
// generated there by src/test/resources/ruby_number/generate.rb).
//
// That runtime reads a few texts that are not numbers, and CRuby refuses: they are read here
// too, each said where it is, for a text to give here what it gives with the ruby plugin.
//
// A text that ruby doesn't read is a NumberFormatException.
public final class RubyNumber {
  // What Integer() skips at both ends, and what Float() does: no vertical tab for the latter.
  private static final String INTEGER_SPACES = " \t\n\u000B\f\r";
  private static final String FLOAT_SPACES = " \t\n\f\r";

  // From this many digits in its exponent on (zeros in front aside), a Float is an infinity or
  // a zero whatever else the text has.
  private static final int EXPONENT_DIGITS_OUT_OF_RANGE = 4;

  private RubyNumber() {}

  // Integer(text): spaces around, a sign, then the digits, with single underscores between them
  // allowed. "0x", "0b", "0o" and "0d" (in either case) make them hexadecimal, binary, octal and
  // decimal, and a leading zero alone makes them octal: "010" is 8, and "08" is not read. Of any
  // size.
  //
  // What JRuby reads beyond that: one ASCII character after the digits, whatever it is, is
  // dropped when the number has an underscore in it or is a long one (see isLong()): "1_0a" is
  // 10, "1_a" is 1 and "1234567890123456L" is 1234567890123456.
  public static BigInteger integer(String text) {
    int length = text.length();
    int at = skip(text, 0, INTEGER_SPACES);
    boolean negative = at < length && text.charAt(at) == '-';
    if (negative || (at < length && text.charAt(at) == '+')) {
      at++;
    }
    int radix = 10;
    if (at < length && text.charAt(at) == '0') {
      switch (at + 1 < length ? text.charAt(at + 1) : ' ') {
        case 'x':
        case 'X':
          radix = 16;
          at += 2;
          break;
        case 'b':
        case 'B':
          radix = 2;
          at += 2;
          break;
        case 'o':
        case 'O':
          radix = 8;
          at += 2;
          break;
        case 'd':
        case 'D':
          at += 2;
          break;
        default:
          radix = 8;
          break;
      }
    }
    at = skipLeadingZeros(text, at);
    if (!isDigit(text, at, radix)) {
      throw notAnInteger(text);
    }

    StringBuilder digits = new StringBuilder();
    int end = at;
    while (isDigit(text, end, radix)) {
      digits.append(text.charAt(end++));
    }
    boolean underscored = end < length && text.charAt(end) == '_';
    if (underscored || isLong(text, at, radix)) {
      boolean afterUnderscore = false;
      while (end < length) {
        if (isDigit(text, end, radix)) {
          digits.append(text.charAt(end));
          afterUnderscore = false;
        } else if (text.charAt(end) == '_' && !afterUnderscore) {
          afterUnderscore = true;
        } else {
          break;
        }
        end++;
      }
      if (end == length) {
        if (afterUnderscore) {
          throw notAnInteger(text);
        }
      } else if (text.charAt(end) == '_' || text.charAt(end) >= 0x80) {
        throw notAnInteger(text);
      } else {
        // The character JRuby drops.
        end++;
      }
    }
    if (skip(text, end, INTEGER_SPACES) != length) {
      throw notAnInteger(text);
    }
    BigInteger value = new BigInteger(digits.toString(), radix);
    return negative ? value.negate() : value;
  }

  // The zeros in front, with one underscore among or after them at most ("0_7", "00_7", not
  // "0_0_7"): where the digits to read begin. The last zero is one of them when nothing else
  // follows, "0" and "00".
  private static int skipLeadingZeros(String text, int start) {
    if (start >= text.length() || text.charAt(start) != '0') {
      return start;
    }
    int at = start + 1;
    boolean underscored = false;
    while (at < text.length() && (text.charAt(at) == '0' || text.charAt(at) == '_')) {
      if (text.charAt(at) == '_') {
        if (underscored) {
          break;
        }
        underscored = true;
      }
      at++;
    }
    return at == text.length() || INTEGER_SPACES.indexOf(text.charAt(at)) >= 0 ? at - 1 : at;
  }

  // Whether JRuby takes the number at `start` for one that may not fit 64 bits, by its length
  // rather than its value: 16 digits in decimal, 21 in octal and 63 in binary, counting any of 0
  // to 9 ("8" in an octal number too), and 16 characters to the end of the text in hexadecimal,
  // whatever they are.
  private static boolean isLong(String text, int start, int radix) {
    int count;
    if (radix == 16) {
      count = text.length() - start;
    } else {
      int end = start;
      while (isDigit(text, end, 10)) {
        end++;
      }
      count = end - start;
    }
    int bitsPerDigit = radix == 2 ? 1 : radix == 8 ? 3 : 4;
    return count * bitsPerDigit >= Long.SIZE - 1;
  }

  // Integer(value) of a Float: the fraction dropped, of any size. Not of an infinity or a NaN.
  public static BigInteger integer(double value) {
    if (Double.isNaN(value) || Double.isInfinite(value)) {
      throw new NumberFormatException(value + " is not an integer");
    }
    return new BigDecimal(value).toBigInteger();
  }

  // value.to_s of a Float, as JRuby 9.1 writes it: the digits and a point from 0.0001 up to 1e19
  // ("3000000000.0"), and with an exponent of two digits or more outside of that ("1.0e+19",
  // "1.0e-05"). The digits are RubyDecimal.of(double)'s, so 15 of them from 1e19 to 1e20.
  // They are JRuby 9.1's on Java 8, which this is built for: a later Java writes fewer digits for
  // some numbers (see there), the same number in another text.
  public static String text(double value) {
    if (Double.isNaN(value)) {
      return "NaN";
    }
    if (Double.isInfinite(value)) {
      return value > 0 ? "Infinity" : "-Infinity";
    }
    String sign = value < 0 || 1 / value < 0 ? "-" : "";
    if (value == 0) {
      return sign + "0.0";
    }
    BigDecimal number = RubyDecimal.of(value).value().abs().stripTrailingZeros();
    int exponent = number.precision() - number.scale() - 1;
    if (exponent >= -4 && exponent < 19) {
      String plain = number.toPlainString();
      return sign + (plain.indexOf('.') < 0 ? plain + ".0" : plain);
    }
    // No String.format(): it writes the digits of the default locale, which are not always 0-9.
    String digits = number.unscaledValue().toString();
    String power = Integer.toString(Math.abs(exponent));
    return sign
        + digits.charAt(0)
        + "."
        + (digits.length() > 1 ? digits.substring(1) : "0")
        + (exponent < 0 ? "e-" : "e+")
        + (power.length() < 2 ? "0" + power : power);
  }

  // Float(text): spaces around, a sign, digits with an optional fraction and an optional
  // exponent, with single underscores between digits allowed. Always decimal, "010" is 10.0.
  // No digit is needed before the point, ".5", but one is after it: "5." is not a Float. No
  // "NaN", no "Infinity", no hexadecimal fraction or exponent. A value too large is an infinity,
  // as in ruby: for the caller to refuse.
  //
  // A text that begins with "0x", exactly so (no space, no sign, no "0X"), is read as Integer()
  // reads it and then made a Float: "0x1e3" is 483.0.
  //
  // What JRuby reads beyond that:
  // - an "e" with no digit after it is no exponent, when a sign or a space follows it: "1e+" and
  //   "1e " are 1.0, and "1e" is not read;
  // - an underscore may come between the exponent's sign and its digits: "1e-_1" is 0.1;
  // - at the fourth digit of the exponent, zeros in front aside, the reading stops there: the
  //   value is an infinity, or a zero for a negative exponent, whatever the digits before the
  //   "e" are and whatever comes next. "0e1000" is an infinity and "1e-1000x" is 0.0.
  //
  // Not as JRuby: it keeps 30 digits of a number and drops the rest, so a number written with
  // more can be the Float next to the nearest one there. It is the nearest one here. And a
  // number of more than a thousand digits can be an infinity or a zero there by its exponent's
  // sign alone: read as any other here.
  public static double toFloat(String text) {
    if (text.startsWith("0x")) {
      return toFloat(integer(text));
    }
    int length = text.length();
    int at = skip(text, 0, FLOAT_SPACES);
    StringBuilder number = new StringBuilder();
    boolean negative = at < length && text.charAt(at) == '-';
    if (negative || (at < length && text.charAt(at) == '+')) {
      at++;
    }
    if (negative) {
      number.append('-');
    }
    int afterInteger = digits(text, at, number);
    boolean hasInteger = afterInteger > at;
    at = afterInteger;
    if (at < length && text.charAt(at) == '.') {
      number.append('.');
      int afterFraction = digits(text, at + 1, number);
      if (afterFraction == at + 1) {
        throw notAFloat(text);
      }
      at = afterFraction;
    } else if (!hasInteger) {
      throw notAFloat(text);
    }

    if (at < length && (text.charAt(at) == 'e' || text.charAt(at) == 'E')) {
      at++;
      if (at == length) {
        throw notAFloat(text);
      }
      boolean negativeExponent = text.charAt(at) == '-';
      boolean signed = negativeExponent || text.charAt(at) == '+';
      if (signed) {
        at++;
      }
      boolean none = at == length || FLOAT_SPACES.indexOf(text.charAt(at)) >= 0;
      if (!none) {
        if (signed && text.charAt(at) == '_') {
          at++;
        }
        StringBuilder exponent = new StringBuilder();
        int afterExponent = exponentDigits(text, at, exponent);
        if (afterExponent < 0) {
          double outOfRange = negativeExponent ? 0.0 : Double.POSITIVE_INFINITY;
          return negative ? -outOfRange : outOfRange;
        }
        if (afterExponent == at) {
          throw notAFloat(text);
        }
        at = afterExponent;
        number.append('e').append(negativeExponent ? '-' : '+').append(exponent);
      }
    }
    if (skip(text, at, FLOAT_SPACES) != length) {
      throw notAFloat(text);
    }
    return Double.parseDouble(number.toString());
  }

  // Float(value) of an Integer: the nearest Float, an infinity past the largest one. Not as
  // JRuby for an Integer past 64 bits that is halfway between two Floats: it takes the larger
  // one there, and the even one here. That goes for a text with "0x" too, read through this.
  public static double toFloat(BigInteger value) {
    return value.doubleValue();
  }

  private static int skip(String text, int start, String spaces) {
    int at = start;
    while (at < text.length() && spaces.indexOf(text.charAt(at)) >= 0) {
      at++;
    }
    return at;
  }

  // An ASCII digit of the radix, as no other is one to ruby.
  private static boolean isDigit(String text, int at, int radix) {
    return at < text.length()
        && text.charAt(at) < 0x80
        && Character.digit(text.charAt(at), radix) >= 0;
  }

  // Appends the digits at `start`, with single underscores between two of them skipped, and
  // returns where they end: `start` when there is none.
  private static int digits(String text, int start, StringBuilder digits) {
    int at = start;
    while (isDigit(text, at, 10)) {
      digits.append(text.charAt(at++));
      if (at < text.length() && text.charAt(at) == '_' && isDigit(text, at + 1, 10)) {
        at++;
      }
    }
    return at;
  }

  // The same for an exponent, which is given up at its fourth digit: -1 then.
  private static int exponentDigits(String text, int start, StringBuilder digits) {
    int at = start;
    int significant = 0;
    while (isDigit(text, at, 10)) {
      if (significant > 0 || text.charAt(at) != '0') {
        significant++;
        if (significant == EXPONENT_DIGITS_OUT_OF_RANGE) {
          return -1;
        }
      }
      digits.append(text.charAt(at++));
      if (at < text.length() && text.charAt(at) == '_' && isDigit(text, at + 1, 10)) {
        at++;
      }
    }
    return at;
  }

  private static NumberFormatException notAnInteger(String text) {
    return new NumberFormatException(text + " is not an integer");
  }

  private static NumberFormatException notAFloat(String text) {
    return new NumberFormatException(text + " is not a float");
  }
}
