package org.embulk.output.bigquery_java.converter.time;

import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATE;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATETIME;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.TIMESTAMP;
import static org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser.formatDatetime;
import static org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser.formatTimestamp;
import static org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser.hasZoneDirective;
import static org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser.zoneOffset;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Locale;
import java.util.Optional;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.TimeFormatOption;
import org.junit.Test;

// The ruby reading of a string as a time, apart from any converter: what ruby's Time.strptime,
// Time.parse and TimeWithZone give for the same input.
public class TestRubyCompatibleTimeParser {
  private static final String TOKYO = "Asia/Tokyo";
  private static final Instant STARTED_AT = Instant.parse("2020-05-01T00:00:00Z");
  private static final LocalDateTime MAY_1_23H = LocalDateTime.of(2020, 5, 1, 23, 0, 0);

  // A java: pattern is read by embulk's JavaTimestampFormatter, the zone re-read case-insensitive
  // as it reads it; a ruby: pattern is ruby's own kind, read as a plain one is (its zone name by
  // Time.zone_offset: PDT is one of ruby's table; JST is the local zone's own name or one ruby
  // doesn't know, local time either way).
  @Test
  public void testStrptimeReadsAJavaPatternAndARubyPrefix() {
    assertEquals(
        MAY_1_23H, strptime("2020/05/01 23:00:00 +0000", "java:yyyy/MM/dd HH:mm:ss xx", TOKYO));
    assertEquals(
        MAY_1_23H,
        strptime("2020/05/01 11:00:00 pm +0000", "java:yyyy/MM/dd hh:mm:ss a xx", TOKYO));
    assertEquals(
        MAY_1_23H, strptime("2020/05/01 23:00:00 +0000", "ruby:%Y/%m/%d %H:%M:%S %z", TOKYO));
    assertEquals(
        MAY_1_23H, strptime("2020/05/01 23:00:00 PDT", "ruby:%Y/%m/%d %H:%M:%S %Z", TOKYO));
    assertEquals(
        MAY_1_23H, strptime("2020/05/01 23:00:00 JST", "ruby:%Y/%m/%d %H:%M:%S %Z", TOKYO));
  }

  // A time inside the timezone's daylight-saving gap is not moved by `timezone`: the input is
  // read in the local zone (ruby: local time), so it is as written unless that zone has the gap
  // too, in which case it is moved forward out of it there, as ruby's Time.new does.
  @Test
  public void testStrptimeKeepsATimeInTheTimezonesDaylightSavingGap() {
    String pattern = "%Y-%m-%d %H:%M:%S";
    assertEquals(
        LocalDateTime.of(2020, 3, 8, 2, 30, 0),
        strptimeIn("2020-03-08 02:30:00", pattern, "America/New_York", ZoneId.of(TOKYO)));
    assertEquals(
        LocalDateTime.of(2020, 3, 8, 3, 30, 0),
        strptimeIn("2020-03-08 02:30:00", pattern, TOKYO, ZoneId.of("America/New_York")));
  }

  // A pattern with no wall clock of its own gets the local one, as ruby's Time.strptime reads
  // local time: 1588374000 is 2020-05-02 08:00 in Asia/Tokyo, 2020-05-01 19:00 in New York.
  @Test
  public void testStrptimeReadsAnInputWithNoWallClockInTheLocalZone() {
    ZoneId newYork = ZoneId.of("America/New_York");
    assertEquals(
        LocalDateTime.of(2020, 5, 2, 8, 0, 0),
        strptimeIn("1588374000", "%s", TOKYO, ZoneId.of(TOKYO)));
    assertEquals(
        LocalDateTime.of(2020, 5, 1, 19, 0, 0), strptimeIn("1588374000", "%s", TOKYO, newYork));
    assertEquals(
        LocalDateTime.of(2020, 5, 1, 19, 0, 0), strptimeIn("1588374000", "%s", "UTC", newYork));
  }

  // Time.strptime(src, pattern) in the run started at STARTED_AT, with `timezone`.
  private static LocalDateTime strptime(String src, String pattern, String timezone) {
    return RubyCompatibleTimeParser.of(pattern, timezone, STARTED_AT).strptime(src);
  }

  // The same, with the local zone given rather than the JVM's.
  private static LocalDateTime strptimeIn(
      String src, String pattern, String timezone, ZoneId local) {
    return RubyCompatibleTimeParser.of(pattern, timezone, STARTED_AT, local).strptime(src);
  }

  // The string_converter of `pattern` in the run started at STARTED_AT, with Asia/Tokyo.
  private static String convert(String pattern, String src, BigqueryColumnOptionType type) {
    return RubyCompatibleTimeParser.of(pattern, TOKYO, STARTED_AT).convert(src, type);
  }

  private static LocalDate parseDate(String src) {
    return RubyCompatibleTimeParser.of(null, TOKYO, STARTED_AT).parseDate(src);
  }

  // A shape ruby's Time.parse doesn't read is an error whatever timestamp_format says: ruby's
  // DATE converter never looks at it.
  @Test
  public void testParseDateIgnoresTheTimestampFormatAsRubyDoes() {
    assertThrows(
        DateTimeParseException.class,
        () -> RubyCompatibleTimeParser.of("%Y_%m_%d", TOKYO, STARTED_AT).parseDate("2020_05_01"));
    assertThrows(
        DateTimeParseException.class,
        () -> RubyCompatibleTimeParser.of("%Y/%m/%d", TOKYO, STARTED_AT).parseDate("not a date"));
    assertThrows(DateTimeParseException.class, () -> parseDate("2020_05_01"));
  }

  // What a value leaves unread comes from the clock as the value is read (ruby: Time.now for each
  // value), not from the run's start: a run that goes past midnight fills in the next day.
  @Test
  public void testFillsInFromTheClockAsEachValueIsRead() {
    Iterator<Instant> clock =
        Arrays.asList(Instant.parse("2020-05-01T10:00:00Z"), Instant.parse("2020-05-02T10:00:00Z"))
            .iterator();
    RubyCompatibleTimeParser parser =
        RubyCompatibleTimeParser.of("%H:%M", "UTC", STARTED_AT, clock::next, ZoneOffset.UTC);
    assertEquals(LocalDateTime.of(2020, 5, 1, 12, 30), parser.strptime("12:30"));
    assertEquals(LocalDateTime.of(2020, 5, 2, 12, 30), parser.strptime("12:30"));
  }

  // A timezone embulk doesn't know is a configuration error, told as such rather than as a
  // NullPointerException or a value that can't be read.
  @Test
  public void testRejectsAnUnknownTimezone() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> strptime("2020/05/01 23:00:00", "%Y/%m/%d %H:%M:%S", "Asia/Tokyoo"));
    assertTrue(e.getMessage(), e.getMessage().contains("Asia/Tokyoo"));
    assertThrows(IllegalArgumentException.class, () -> zoneOffset("Asia/Tokyoo", STARTED_AT));
  }

  // What convert() makes of `src` as a DATE and what the reading alone makes of it (parseDate(),
  // which convert() skips for a date written as ruby writes it), "ERR" for a value not read.
  private static String[] dateAndItsReading(String src, String localZone) {
    RubyCompatibleTimeParser parser =
        RubyCompatibleTimeParser.of(null, "UTC", STARTED_AT, ZoneId.of(localZone));
    String[] results = new String[2];
    try {
      results[0] = parser.convert(src, DATE);
    } catch (DateTimeException e) {
      results[0] = "ERR";
    }
    try {
      LocalDate read = parser.parseDate(src);
      results[1] =
          String.format(
              Locale.ROOT,
              "%04d-%02d-%02d",
              read.getYear(),
              read.getMonthValue(),
              read.getDayOfMonth());
    } catch (DateTimeException e) {
      results[1] = "ERR";
    }
    return results;
  }

  // A date written as ruby writes it is given back without being read, and that is what the
  // reading would give: every day of these years, in zones with a midnight that daylight saving
  // time skips (America/Sao_Paulo) and with a whole day skipped (the others but the first two).
  @Test
  public void testConvertGivesBackADateWrittenAsRubyWritesItAsTheReadingWould() {
    String[] zones = {
      TOKYO, "UTC", "America/Sao_Paulo", "Pacific/Apia", "Pacific/Kiritimati", "Asia/Manila"
    };
    int[] years = {1, 1582, 1844, 1845, 1900, 1994, 1995, 2000, 2011, 2018, 2020, 2021, 9999};
    int givenBack = 0;
    int read = 0;
    for (String zone : zones) {
      for (int year : years) {
        for (LocalDate date = LocalDate.of(year, 1, 1);
            date.getYear() == year;
            date = date.plusDays(1)) {
          String src =
              String.format(
                  Locale.ROOT,
                  "%04d-%02d-%02d",
                  date.getYear(),
                  date.getMonthValue(),
                  date.getDayOfMonth());
          String[] results = dateAndItsReading(src, zone);
          assertEquals(zone + " " + src, results[1], results[0]);
          if (results[0] == src) {
            givenBack++;
          } else {
            read++;
          }
        }
      }
    }
    // The days read are the ones these zones skipped, which are the next day to ruby.
    assertEquals(3, read);
    assertTrue(givenBack > 0);
    assertEquals("2011-12-31", dateAndItsReading("2011-12-30", "Pacific/Apia")[0]);
    assertEquals("1995-01-01", dateAndItsReading("1994-12-31", "Pacific/Kiritimati")[0]);
    assertEquals("1845-01-01", dateAndItsReading("1844-12-31", "Asia/Manila")[0]);
  }

  // Anything else is read as before: a day there is not, other shapes, other digits.
  @Test
  public void testConvertReadsADateNotWrittenAsRubyWritesIt() {
    assertEquals("2020-03-01", convert(null, "2020-02-30", DATE));
    assertEquals("2021-03-01", convert(null, "2021-02-29", DATE));
    assertEquals("2020-02-29", convert(null, "2020-02-29", DATE));
    assertEquals("2020-05-01", convert(null, "2020-5-1", DATE));
    assertEquals("2020-05-01", convert(null, " 2020-05-01", DATE));
    assertEquals("2020-05-01", convert(null, "2020-05-01 ", DATE));
    assertEquals("2020-05-01", convert(null, "2020/05/01", DATE));
    for (String src :
        new String[] {
          "2020-02-30", "2020-04-31", "2020-00-10", "2020-13-01", "2020-05-00", "2020-05-32",
          "0000-01-01", "1900-02-29", "2020-05-1x", "2020-05-01x", "x020-05-01", "2020_05_01",
          "2020-05-0\u0661", "\uff12\uff10\uff12\uff10-05-01", "+020-05-01", "",
        }) {
      String[] results = dateAndItsReading(src, TOKYO);
      assertEquals(src, results[1], results[0]);
    }
  }

  // The string_converter as a whole: the text for each type, null for a TIMESTAMP or DATETIME
  // with no timestamp_format, and an exception for a value the pattern doesn't read.
  @Test
  public void testConvert() {
    // The year as ruby's %Y writes it: as many digits as it has, no sign (BigQuery refuses it).
    assertEquals("12020-05-01", convert(null, "12020-05-01", DATE));
    String pattern = "%Y/%m/%d %H:%M:%S %z";
    String src = "2020/05/01 23:00:00 +0000";
    assertEquals("2020-05-01 23:00:00.000000 +09:00", convert(pattern, src, TIMESTAMP));
    assertEquals("2020-05-01 23:00:00.000000", convert(pattern, src, DATETIME));
    assertEquals("2020-05-01", convert(pattern, src, DATE));

    assertNull(convert(null, src, TIMESTAMP));
    assertNull(convert(null, src, DATETIME));
    assertEquals("2020-05-01", convert(null, src, DATE));

    assertThrows(DateTimeException.class, () -> convert(pattern, "not a time", TIMESTAMP));

    // The offset is the run's, not the value's: a winter value in a summer run gets summer's.
    assertEquals(
        "2020-01-15 23:00:00.000000 -04:00",
        RubyCompatibleTimeParser.of(
                pattern, "America/New_York", Instant.parse("2020-07-15T12:00:00Z"))
            .convert("2020/01/15 23:00:00 +0000", BigqueryColumnOptionType.TIMESTAMP));
  }

  // TimeWithZone.set_zone_offset(time, zone_offset).strftime("%Y-%m-%d %H:%M:%S.%6N %:z")
  @Test
  public void testFormatTimestamp() {
    LocalDateTime wallClock = LocalDateTime.of(2020, 5, 1, 23, 0, 0, 123456000);
    assertEquals(
        "2020-05-01 23:00:00.123456 +09:00", formatTimestamp(wallClock, ZoneOffset.ofHours(9)));
    assertEquals("2020-05-01 23:00:00.123456 +00:00", formatTimestamp(wallClock, ZoneOffset.UTC));
    assertEquals(
        "2020-05-01 23:00:00.123456 -03:30",
        formatTimestamp(wallClock, ZoneOffset.ofHoursMinutes(-3, -30)));
    assertEquals(
        "2020-05-01 23:00:00.000000 +09:00", formatTimestamp(MAY_1_23H, ZoneOffset.ofHours(9)));
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N")
  @Test
  public void testFormatDatetime() {
    assertEquals(
        "2020-05-01 23:00:00.123456",
        formatDatetime(LocalDateTime.of(2020, 5, 1, 23, 0, 0, 123456000)));
    assertEquals("2020-05-01 23:00:00.000000", formatDatetime(MAY_1_23H));
  }

  // The factory of a task: one per option, built on first use and kept; default_timezone for an
  // option with no timezone of its own.
  @Test
  public void testParsersAreBuiltOncePerOption() {
    RubyCompatibleTimeParserFactory factory =
        new RubyCompatibleTimeParserFactory(STARTED_AT, TOKYO, "%Y-%m-%d %H:%M:%S.%6N");
    TimeFormatOption withFormat = option("%Y/%m/%d %H:%M:%S", null);
    TimeFormatOption withoutFormat = option(null, "UTC");
    assertSame(factory.parserFor(withFormat, TIMESTAMP), factory.parserFor(withFormat, TIMESTAMP));
    // Options alike share one: the key is what the parser is made of, not the option object.
    assertSame(
        factory.parserFor(withFormat, TIMESTAMP),
        factory.parserFor(option("%Y/%m/%d %H:%M:%S", null), TIMESTAMP));
    assertNotSame(factory.parserFor(withFormat, TIMESTAMP), factory.parserFor(withoutFormat, DATE));
    assertEquals(
        "2020-05-01 23:00:00.000000 +09:00",
        factory.parserFor(withFormat, TIMESTAMP).convert("2020/05/01 23:00:00", TIMESTAMP));
    assertEquals("2020-05-01", factory.parserFor(withoutFormat, DATE).convert("2020/05/01", DATE));

    // A DATE's timestamp_format is never looked at, as in ruby: not built, not checked (this
    // one the parser would refuse), the value read with Time.parse.
    TimeFormatOption dateWithFormat = option("java:uuuu-MM-dd VV", null);
    assertEquals("2020-05-01", factory.parserFor(dateWithFormat, DATE).convert("2020/05/01", DATE));
    assertThrows(TimeOptionException.class, () -> factory.parserFor(dateWithFormat, TIMESTAMP));

    // No pattern is told apart from a pattern that is the string "null".
    TimeFormatOption nullString = option("null", null);
    assertEquals(
        "2020-05-01", factory.parserFor(option(null, null), DATE).convert("2020/05/01", DATE));
    assertThrows(TimeOptionException.class, () -> factory.parserFor(nullString, TIMESTAMP));
  }

  // The writer of an option is one per type it is asked for.
  @Test
  public void testWritersAreBuiltOncePerOptionAndType() {
    RubyCompatibleTimeParserFactory factory =
        new RubyCompatibleTimeParserFactory(STARTED_AT, TOKYO, "%Y-%m-%d %H:%M:%S.%6N");
    TimeFormatOption option = option(null, null);
    assertSame(factory.writerFor(option, DATE), factory.writerFor(option, DATE));
    assertNotSame(factory.writerFor(option, DATE), factory.writerFor(option, DATETIME));
    assertEquals("2020-05-01", factory.writerFor(option, DATE).format(STARTED_AT));
    assertEquals(
        "2020-05-01 09:00:00.000000", factory.writerFor(option, DATETIME).format(STARTED_AT));
  }

  private static TimeFormatOption option(String format, String timezone) {
    return new TimeFormatOption() {
      @Override
      public Optional<String> getTimestampFormat() {
        return Optional.ofNullable(format);
      }

      @Override
      public Optional<String> getTimezone() {
        return Optional.ofNullable(timezone);
      }
    };
  }

  // TimeWithZone.zone_offset(timezone): the offset of the zone's period at the start of the run.
  @Test
  public void testZoneOffset() {
    assertEquals(ZoneOffset.ofHours(9), zoneOffset(TOKYO, STARTED_AT));
    assertEquals(ZoneOffset.ofHours(9), zoneOffset("+09:00", STARTED_AT));
    assertEquals(ZoneOffset.UTC, zoneOffset("UTC", STARTED_AT));
    assertEquals(ZoneOffset.ofHoursMinutes(-3, -30), zoneOffset("-03:30", STARTED_AT));

    Instant january = Instant.parse("2020-01-15T12:00:00Z");
    Instant july = Instant.parse("2020-07-15T12:00:00Z");
    assertEquals(ZoneOffset.ofHours(-5), zoneOffset("America/New_York", january));
    assertEquals(ZoneOffset.ofHours(-4), zoneOffset("America/New_York", july));
  }

  // The second look at the text, for the zone written in it, is only taken when the pattern
  // reads one.
  @Test
  public void testHasZoneDirective() {
    assertTrue(hasZoneDirective("java:yyyy-MM-dd'T'HH:mm:ssXXX"));
    assertTrue(hasZoneDirective("java:yyyy/MM/dd HH:mm:ss VV"));
    assertTrue(hasZoneDirective("java:yyyy/MM/dd HH:mm:ss z"));
    assertFalse(hasZoneDirective("java:yyyy/MM/dd HH:mm:ss"));
    assertFalse(hasZoneDirective("java:yyyy/MM/dd 'z' HH:mm:ss"));
  }
}
