package org.embulk.output.bigquery_java.converter.time;

import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATE;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATETIME;
import static org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser.formatTimestamp;
import static org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser.zoneOffset;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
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
import org.embulk.output.bigquery_java.config.TimeFormatOption;
import org.junit.Test;

// The ruby reading of a string as a DATE, apart from any converter: what ruby's Time.parse gives
// for the same input; and what an embulk timestamp is written out with.
public class TestRubyCompatibleTimeParser {
  private static final String TOKYO = "Asia/Tokyo";
  private static final Instant STARTED_AT = Instant.parse("2020-05-01T00:00:00Z");

  // The parser with the clock stopped at STARTED_AT, in this local zone.
  private static RubyCompatibleTimeParser parserIn(String localZone) {
    return new RubyCompatibleTimeParser(() -> STARTED_AT, ZoneId.of(localZone));
  }

  // The string_converter of a DATE, in Asia/Tokyo.
  private static String convertDate(String src) {
    return parserIn(TOKYO).convertDate(src);
  }

  // A shape ruby's Time.parse doesn't read is an error.
  @Test
  public void testParseDateRefusesWhatTimeParseDoesNotRead() {
    assertThrows(DateTimeParseException.class, () -> parserIn(TOKYO).parseDate("2020_05_01"));
    assertThrows(DateTimeParseException.class, () -> parserIn(TOKYO).parseDate("not a date"));
    assertThrows(DateTimeException.class, () -> convertDate("not a date"));
  }

  // What a value leaves unread comes from the clock as the value is read (ruby: Time.now for each
  // value), not from the run's start: a run that goes past midnight fills in the next day.
  @Test
  public void testFillsInFromTheClockAsEachValueIsRead() {
    Iterator<Instant> clock =
        Arrays.asList(Instant.parse("2020-05-01T10:00:00Z"), Instant.parse("2020-05-02T10:00:00Z"))
            .iterator();
    RubyCompatibleTimeParser parser = new RubyCompatibleTimeParser(clock::next, ZoneOffset.UTC);
    assertEquals(LocalDate.of(2020, 5, 1), parser.parseDate("12:30"));
    assertEquals(LocalDate.of(2020, 5, 2), parser.parseDate("12:30"));
  }

  // A timezone that is not taken is a configuration error, told as such.
  @Test
  public void testRejectsAnUnknownTimezone() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> zoneOffset("Asia/Tokyoo", STARTED_AT));
    assertTrue(e.getMessage(), e.getMessage().contains("Asia/Tokyoo"));
  }

  // What convertDate() makes of `src` and what the reading alone makes of it (parseDate(), which
  // convertDate() skips for a date written as ruby writes it), "ERR" for a value not read.
  private static String[] dateAndItsReading(String src, String localZone) {
    RubyCompatibleTimeParser parser = parserIn(localZone);
    String[] results = new String[2];
    try {
      results[0] = parser.convertDate(src);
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
    assertEquals("2020-03-01", convertDate("2020-02-30"));
    assertEquals("2021-03-01", convertDate("2021-02-29"));
    assertEquals("2020-02-29", convertDate("2020-02-29"));
    assertEquals("2020-05-01", convertDate("2020-5-1"));
    assertEquals("2020-05-01", convertDate(" 2020-05-01"));
    assertEquals("2020-05-01", convertDate("2020-05-01 "));
    assertEquals("2020-05-01", convertDate("2020/05/01"));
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

  // The string_converter of a DATE as a whole: the date, whatever else the value holds.
  @Test
  public void testConvertDate() {
    // The year as ruby's %Y writes it: as many digits as it has, no sign (BigQuery refuses it).
    assertEquals("12020-05-01", convertDate("12020-05-01"));
    // The date as written: an offset in the value is not applied.
    assertEquals("2020-05-01", convertDate("2020/05/01 23:00:00 +0000"));
    assertEquals("2020-05-01", convertDate("20200501"));
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N %:z")
  @Test
  public void testFormatTimestamp() {
    LocalDateTime wallClock = LocalDateTime.of(2020, 5, 1, 23, 0, 0, 123456000);
    assertEquals(
        "2020-05-01 23:00:00.123456 +09:00",
        formatTimestamp(wallClock.atOffset(ZoneOffset.ofHours(9))));
    assertEquals(
        "2020-05-01 23:00:00.123456 +00:00", formatTimestamp(wallClock.atOffset(ZoneOffset.UTC)));
    assertEquals(
        "2020-05-01 23:00:00.123456 -03:30",
        formatTimestamp(wallClock.atOffset(ZoneOffset.ofHoursMinutes(-3, -30))));
  }

  // The factory of a task has one reader of a DATE.
  @Test
  public void testTheDateParserIsBuiltOnce() {
    RubyCompatibleTimeParserFactory factory =
        new RubyCompatibleTimeParserFactory(STARTED_AT, TOKYO, "%Y-%m-%d %H:%M:%S.%6N");
    assertSame(factory.dateParser(), factory.dateParser());
    assertEquals("2020-05-01", factory.dateParser().convertDate("2020/05/01"));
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
}
