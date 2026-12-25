package org.embulk.output.bigquery_java.converter.time;

import java.math.BigInteger;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// Ruby's Date._parse, as the ruby plugin's runtime has it: a port, regexp for regexp, of
// lib/ruby/stdlib/date/format.rb of JRuby 9.1.15.0 (Ruby 2.3's date library; its 2-clause BSD
// notice is LICENSE-ruby.txt at the root of this repository). The order of the sub-parsers,
// the leftmost match each takes off the text, and s3e's reordering of three numbers are what
// decide a reading, so they are kept as they are. Only what Time.parse then uses (make_time,
// see RubyTime) is kept of what is read: the year, the month, the day, the time of day and the
// zone; a shape that reads nothing else (a week date, a day of the year) still takes its text.
//
// Where ruby's regexps say [[:alpha:]], \p{IsAlphabetic} stands in, and where they say
// [[:alnum:]], \p{IsAlphabetic} and \p{Nd}: the classes ruby's regexps use (a letter number such
// as Ⅻ is alphabetic; a number such as ① or ² is neither). Ruby's \b is written out as well (see
// BOUNDARY). A number ruby would hold as a bignum is a value error here, where ruby fails later,
// in Time.
final class RubyDateParse {
  private RubyDateParse() {}

  // What Date._parse returns of the hash, null where ruby has nil.
  static final class Bag {
    Long year;
    Integer mon;
    Integer mday;
    Integer hour;
    Integer min;
    Integer sec;
    // sec_fraction, as nanoseconds (ruby keeps a Rational; a seventh digit and beyond are kept
    // down to the nanosecond, as Time keeps them).
    Long secFraction;
    String zone;
    // _comp: whether a two-digit year is completed (see _parse's last step).
    boolean comp;
  }

  private static final String MONTHS = "jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec";
  private static final String ERA =
      "(c(?:e|\\.e\\.)|b(?:ce|\\.c\\.e\\.)|a(?:d|\\.d\\.)|b(?:c|\\.c\\.))";

  // Ruby's \b: a boundary of its word characters, which are the alphabetic ones, the marks, the
  // decimal digits and the connector punctuation. Java 8's \b takes a letter number (Ⅻ) for a
  // boundary, so every regexp here has ruby's written out in its place.
  private static final String WORD = "[\\p{IsAlphabetic}\\p{M}\\p{Nd}\\p{Pc}]";
  private static final String BOUNDARY =
      "(?:(?<=" + WORD + ")(?!" + WORD + ")|(?<!" + WORD + ")(?=" + WORD + "))";

  private static Pattern re(String regex) {
    return re(regex, 0);
  }

  private static Pattern ci(String regex) {
    return re(regex, Pattern.CASE_INSENSITIVE);
  }

  private static Pattern re(String regex, int flags) {
    return Pattern.compile(regex.replace("\\b", BOUNDARY), flags);
  }

  // _parse_time: the time of day, with its am/pm and the zone after it.
  private static final Pattern TIME =
      ci(
          "((?:\\d+\\s*:\\s*\\d+(?:\\s*:\\s*\\d+(?:[,.]\\d*)?)?"
              + "|\\d+\\s*h(?:\\s*\\d+m?(?:\\s*\\d+s?)?)?)"
              + "(?:\\s*[ap](?:m\\b|\\.m\\.))?"
              + "|\\d+\\s*[ap](?:m\\b|\\.m\\.))"
              + "(?:\\s*((?:gmt|utc?)?[-+]\\d+(?:[,.:]\\d+(?::\\d+)?)?"
              + "|[\\p{IsAlphabetic}.\\s]+(?:standard|daylight)\\stime\\b"
              + "|\\p{IsAlphabetic}+(?:\\sdst)?\\b))?");
  private static final Pattern TIME_FIELDS =
      ci(
          "(\\d+)h?(?:\\s*:?\\s*(\\d+)m?(?:\\s*:?\\s*(\\d+)(?:[,.](\\d+))?s?)?)?"
              + "(?:\\s*([ap])(?:m\\b|\\.m\\.))?");
  // _parse_day
  private static final Pattern DAY = ci("\\b(sun|mon|tue|wed|thu|fri|sat)[^-\\d\\s]*");

  // The last steps of _parse.
  private static final Pattern NOT_KEPT = re("[^-+',./:@\\p{IsAlphabetic}\\p{Nd}\\[\\]]+");
  private static final Pattern BC = ci("\\b(bc\\b|bce\\b|b\\.c\\.|b\\.c\\.e\\.)");
  private static final Pattern LEFT_NUMBER = re("\\s*(\\d{1,2})\\s*");

  // s3e's regexps.
  private static final Pattern DIGITS_AND_REST = re("(\\d+)(.+)?");
  private static final Pattern SIGNED_DIGITS = re("([-+])?(\\d+)");
  private static final Pattern DIGITS = re("\\d+");

  // The text being parsed: ruby's sub! takes the leftmost match off it, leaving a space.
  private static final class Text {
    String str;
    Matcher match;

    Text(String str) {
      this.str = str;
    }

    boolean sub(Pattern pattern) {
      Matcher m = pattern.matcher(str);
      if (!m.find()) {
        return false;
      }
      match = m;
      str = str.substring(0, m.start()) + " " + str.substring(m.end());
      return true;
    }

    boolean has(Pattern pattern) {
      return pattern.matcher(str).find();
    }

    String group(int i) {
      return match.group(i);
    }
  }

  private interface Reader {
    void read(Text text, Bag e);
  }

  // One of _parse's sub-parsers: the first of them in the list whose regexp matches reads the
  // text, and the rest are not tried (ruby: _parse_eu(str, e) || _parse_us(str, e) || ...). An
  // alternative of _parse_iso2 is tried only when its `unless` regexp doesn't match (ruby:
  // /.../ !~ str && str.sub!(...)).
  private static final class Shape {
    final Pattern unless;
    final Pattern pattern;
    final Reader reader;

    Shape(Pattern unless, Pattern pattern, Reader reader) {
      this.unless = unless;
      this.pattern = pattern;
      this.reader = reader;
    }
  }

  private static Shape shape(Pattern pattern, Reader reader) {
    return new Shape(null, pattern, reader);
  }

  private static Shape shape(Pattern unless, Pattern pattern, Reader reader) {
    return new Shape(unless, pattern, reader);
  }

  private static final Shape[] SHAPES = {
    // _parse_eu: a day (or a year) before a month name.
    shape(
        ci(
            "'?(\\d+)[^-\\d\\s]*\\s*("
                + MONTHS
                + ")[^-\\d\\s']*(?:\\s*"
                + ERA
                + "?\\s*('?-?\\d+(?:(?:st|nd|rd|th)\\b)?))?"),
        (t, e) -> s3e(e, t.group(4), month(t.group(2)), t.group(1), isBc(t.group(3)))),
    // _parse_us: a month name first.
    shape(
        ci(
            "\\b("
                + MONTHS
                + ")[^-\\d\\s']*\\s*('?\\d+)[^-\\d\\s']*(?:\\s*"
                + ERA
                + "?\\s*('?-?\\d+))?"),
        (t, e) -> s3e(e, t.group(4), month(t.group(1)), t.group(2), isBc(t.group(3)))),
    // _parse_iso
    shape(
        re("('?[-+]?\\d+)-(\\d+)-('?-?\\d+)"),
        (t, e) -> s3e(e, t.group(1), t.group(2), t.group(3), false)),
    // _parse_jis
    shape(ci("\\b([mtsh])(\\d+)\\.(\\d+)\\.(\\d+)"), RubyDateParse::readJis),
    // _parse_vms
    shape(
        ci("('?-?\\d+)-(" + MONTHS + ")[^-]*-('?-?\\d+)"),
        (t, e) -> s3e(e, t.group(3), month(t.group(2)), t.group(1), false)),
    shape(
        ci("\\b(" + MONTHS + ")[^-]*-('?-?\\d+)(?:-('?-?\\d+))?"),
        (t, e) -> s3e(e, t.group(3), month(t.group(1)), t.group(2), false)),
    // _parse_sla
    shape(
        re("('?-?\\d+)/\\s*('?\\d+)(?:\\D\\s*('?-?\\d+))?"),
        (t, e) -> s3e(e, t.group(1), t.group(2), t.group(3), false)),
    // _parse_dot
    shape(
        re("('?-?\\d+)\\.\\s*('?\\d+)\\.\\s*('?-?\\d+)"),
        (t, e) -> s3e(e, t.group(1), t.group(2), t.group(3), false)),
    // _parse_iso2: a week date (nothing Time takes), a month and a day, a day of the year
    // (dropped, the year kept).
    shape(ci("\\b(\\d{2}|\\d{4})?-?w(\\d{2})(?:-?(\\d))?\\b"), (t, e) -> {}),
    shape(ci("-w-(\\d)\\b"), (t, e) -> {}),
    shape(
        re("--(\\d{2})?-(\\d{2})\\b"),
        (t, e) -> {
          if (t.group(1) != null) {
            e.mon = toInt(t.group(1));
          }
          e.mday = toInt(t.group(2));
        }),
    shape(
        re("--(\\d{2})(\\d{2})?\\b"),
        (t, e) -> {
          e.mon = toInt(t.group(1));
          if (t.group(2) != null) {
            e.mday = toInt(t.group(2));
          }
        }),
    shape(
        re("[,.](\\d{2}|\\d{4})-\\d{3}\\b"),
        re("\\b(\\d{2}|\\d{4})-(\\d{3})\\b"),
        (t, e) -> e.year = toLong(t.group(1))),
    shape(re("\\d-\\d{3}\\b"), re("\\b-(\\d{3})\\b"), (t, e) -> {}),
    // _parse_year
    shape(re("'(\\d+)\\b"), (t, e) -> e.year = toLong(t.group(1))),
    // _parse_mon
    shape(ci("\\b(" + MONTHS + ")\\S*"), (t, e) -> e.mon = toInt(month(t.group(1)))),
    // _parse_mday
    shape(ci("(\\d+)(st|nd|rd|th)\\b"), (t, e) -> e.mday = toInt(t.group(1))),
    // _parse_ddd
    shape(
        ci(
            "([-+]?)(\\d{2,14})(?:\\s*t?\\s*(\\d{2,6})?(?:[,.](\\d*))?)?"
                + "(?:\\s*(z\\b|[-+]\\d{1,4}\\b|\\[[-+]?\\d[^\\]]*\\]))?"),
        RubyDateParse::readDdd),
  };

  // Date._parse(str, comp)
  static Bag parse(String str, boolean comp) {
    Bag e = new Bag();
    e.comp = comp;
    Text text = new Text(NOT_KEPT.matcher(str).replaceAll(" "));

    readTime(text, e);
    text.sub(DAY);
    for (Shape shape : SHAPES) {
      if (shape.unless != null && text.has(shape.unless)) {
        continue;
      }
      if (text.sub(shape.pattern)) {
        shape.reader.read(text, e);
        break;
      }
    }

    if (text.sub(BC) && e.year != null) {
      e.year = -e.year + 1;
    }

    // A number of one or two digits left over is the day after a time, the hour after a date.
    Matcher left = LEFT_NUMBER.matcher(text.str);
    if (left.matches()) {
      int v = toInt(left.group(1));
      if (e.hour != null && e.mday == null && 1 <= v && v <= 31) {
        e.mday = v;
      }
      if (e.mday != null && e.hour == null && 0 <= v && v <= 24) {
        e.hour = v;
      }
    }

    if (e.comp && e.year != null && e.year >= 0 && e.year <= 99) {
      e.year += e.year >= 69 ? 1900 : 2000;
    }
    return e;
  }

  // _parse_time
  private static void readTime(Text text, Bag e) {
    if (!text.sub(TIME)) {
      return;
    }
    String t = text.group(1);
    if (text.group(2) != null) {
      e.zone = text.group(2);
    }
    Matcher m = TIME_FIELDS.matcher(t);
    m.lookingAt();
    // An hour with am/pm is taken modulo 12 whatever its size, as ruby's integer has none.
    e.hour =
        m.group(5) != null
            ? new BigInteger(m.group(1)).mod(BigInteger.valueOf(12)).intValue()
            : toInt(m.group(1));
    if (m.group(2) != null) {
      e.min = toInt(m.group(2));
    }
    if (m.group(3) != null) {
      e.sec = toInt(m.group(3));
    }
    if (m.group(4) != null) {
      e.secFraction = fraction(m.group(4));
    }
    if (m.group(5) != null && m.group(5).equalsIgnoreCase("p")) {
      e.hour += 12;
    }
  }

  // _parse_jis: an era letter and three numbers with dots.
  private static void readJis(Text t, Bag e) {
    int era;
    switch (Character.toLowerCase(t.group(1).charAt(0))) {
      case 'm':
        era = 1867;
        break;
      case 't':
        era = 1911;
        break;
      case 's':
        era = 1925;
        break;
      default:
        era = 1988;
    }
    e.year = toLong(t.group(2)) + era;
    e.mon = toInt(t.group(3));
    e.mday = toInt(t.group(4));
  }

  // _parse_ddd: a run of digits, taken by its length as a date (from the left) or, with a
  // fraction right after it and no time, as a time (from the right); a second run after it as
  // the time, the same way. The fields each length holds, in ruby's case table, as the letters
  // of a spec (Y, M, D, h, m, s; j a day of the year, dropped), with whether a four-digit year
  // keeps a two-digit one from being completed.
  private static final String[] DATE_SPECS = new String[15];
  private static final String[] TIME_SPECS = new String[15];

  static {
    DATE_SPECS[2] = "DD";
    DATE_SPECS[3] = "jjj";
    DATE_SPECS[4] = "MMDD";
    DATE_SPECS[5] = "YYjjj";
    DATE_SPECS[6] = "YYMMDD";
    DATE_SPECS[7] = "YYYYjjj";
    DATE_SPECS[8] = "YYYYMMDD";
    DATE_SPECS[10] = "YYYYMMDDhh";
    DATE_SPECS[12] = "YYYYMMDDhhmm";
    DATE_SPECS[14] = "YYYYMMDDhhmmss";
    TIME_SPECS[2] = "ss";
    TIME_SPECS[3] = "mss";
    TIME_SPECS[4] = "mmss";
    TIME_SPECS[5] = "hmmss";
    TIME_SPECS[6] = "hhmmss";
    TIME_SPECS[7] = "Dhhmmss";
    TIME_SPECS[8] = "DDhhmmss";
    TIME_SPECS[10] = "MMDDhhmmss";
    TIME_SPECS[12] = "YYMMDDhhmmss";
    TIME_SPECS[14] = "YYYYMMDDhhmmss";
  }

  private static void readDdd(Text t, Bag e) {
    String sign = t.group(1);
    String d = t.group(2);
    String after = t.group(3);
    String fraction = t.group(4);
    boolean timeOnly = after == null && fraction != null;
    String spec = (timeOnly ? TIME_SPECS : DATE_SPECS)[d.length()];
    if (spec != null) {
      read(e, d, sign, spec);
      if (d.length() >= 8 && (!timeOnly || d.length() == 14)) {
        e.comp = false;
      }
    }
    if (after != null && after.length() % 2 == 0) {
      int n = after.length();
      read(e, after, "", fraction != null ? "hhmmss".substring(6 - n) : "hhmmss".substring(0, n));
    }
    if (fraction != null) {
      e.secFraction = fraction(fraction);
    }
    if (t.group(5) != null) {
      e.zone = t.group(5);
      if (e.zone.charAt(0) == '[') {
        // [offset:name] or [offset]: the name when there is one, the offset otherwise. A trailing
        // empty part is dropped, as ruby's split drops it ([+09:] is the offset).
        String[] parts = e.zone.substring(1, e.zone.length() - 1).split(":");
        e.zone = parts.length > 1 ? parts[1] : parts[0];
      }
    }
  }

  // The digits as the spec's fields, each run of a letter one field; `sign` goes on the year.
  private static void read(Bag e, String digits, String sign, String spec) {
    int i = 0;
    while (i < spec.length() && i < digits.length()) {
      int j = i;
      while (j < spec.length() && spec.charAt(j) == spec.charAt(i)) {
        j++;
      }
      String run = digits.substring(i, Math.min(j, digits.length()));
      switch (spec.charAt(i)) {
        case 'Y':
          e.year = toLong(sign + run);
          break;
        case 'M':
          e.mon = toInt(run);
          break;
        case 'D':
          e.mday = toInt(run);
          break;
        case 'h':
          e.hour = toInt(run);
          break;
        case 'm':
          e.min = toInt(run);
          break;
        case 's':
          e.sec = toInt(run);
          break;
        default:
          break;
      }
      i = j;
    }
  }

  // s3e(e, y, m, d, bc): the three numbers of a shape, in the order the shape found them, told
  // apart as year, month and day by their sizes and apostrophes.
  private static void s3e(Bag e, String y, String m, String d, boolean bc) {
    Boolean c = null;

    if (y != null && m != null && d == null) {
      String y0 = y;
      y = d;
      d = m;
      m = y0;
    }

    if (y == null) {
      if (d != null && d.length() > 2) {
        y = d;
        d = null;
      }
      if (d != null && d.charAt(0) == '\'') {
        y = d;
        d = null;
      }
    }

    if (y != null) {
      // y.scan(/(\d+)(.+)?/): the last match's groups are what $1 and $2 hold after it.
      Matcher scan = DIGITS_AND_REST.matcher(y);
      String last1 = null;
      String last2 = null;
      while (scan.find()) {
        last1 = scan.group(1);
        last2 = scan.group(2);
      }
      if (last2 != null) {
        y = d;
        d = last1;
      }
    }

    if (m != null && (m.charAt(0) == '\'' || m.length() > 2)) {
      String y0 = y;
      y = m;
      m = d;
      d = y0;
    }

    if (d != null && (d.charAt(0) == '\'' || d.length() > 2)) {
      String y0 = y;
      y = d;
      d = y0;
    }

    if (y != null) {
      Matcher sy = SIGNED_DIGITS.matcher(y);
      if (sy.find()) {
        if (sy.group(1) != null || sy.group(2).length() > 2) {
          c = false;
        }
        long iy = toLong(sy.group());
        e.year = bc ? -iy + 1 : iy;
      }
    }

    if (m != null) {
      Matcher sm = DIGITS.matcher(m);
      if (sm.find()) {
        e.mon = toInt(sm.group());
      }
    }

    if (d != null) {
      Matcher sd = DIGITS.matcher(d);
      if (sd.find()) {
        e.mday = toInt(sd.group());
      }
    }

    if (c != null) {
      e.comp = c;
    }
  }

  // Format::ABBR_MONTHS[name.downcase], as the string s3e is given.
  private static String month(String name) {
    return String.valueOf(MONTHS.indexOf(name.substring(0, 3).toLowerCase(Locale.ROOT)) / 4 + 1);
  }

  private static boolean isBc(String era) {
    return era != null && Character.toLowerCase(era.charAt(0)) == 'b';
  }

  // Rational(f.to_i, 10**f.size), to the nanosecond.
  private static long fraction(String f) {
    String digits = f.length() > 9 ? f.substring(0, 9) : f;
    long value = digits.isEmpty() ? 0 : Long.parseLong(digits);
    for (int i = digits.length(); i < 9; i++) {
      value *= 10;
    }
    return value;
  }

  // String#to_i of a number a field holds: the leading sign and digits (a bignum, which ruby
  // would hold and fail on in Time, is a value error here).
  static long toLong(String s) {
    Matcher m = SIGNED_DIGITS.matcher(s);
    if (!m.find()) {
      return 0;
    }
    try {
      return Long.parseLong(m.group());
    } catch (NumberFormatException e) {
      throw new DateTimeParseException("number out of range: " + s, s, 0, e);
    }
  }

  static int toInt(String s) {
    long value = toLong(s);
    if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
      throw new DateTimeParseException("number out of range: " + s, s, 0);
    }
    return (int) value;
  }
}
