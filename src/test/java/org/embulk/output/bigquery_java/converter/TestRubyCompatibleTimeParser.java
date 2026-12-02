package org.embulk.output.bigquery_java.converter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.junit.Test;

// The ruby reading of a string as a time, apart from any converter: what ruby's Time.strptime,
// Time.parse and TimeWithZone give for the same input.
public class TestRubyCompatibleTimeParser {
  private static final String TOKYO = "Asia/Tokyo";
  private static final LocalDateTime MAY_1_23H = LocalDateTime.of(2020, 5, 1, 23, 0, 0);

  // Time.strptime without a zone in the input: the wall clock as written, whatever the zone.
  @Test
  public void testStrptimeReadsTheWallClockAsWrittenWithoutAnOffsetInTheInput() {
    String pattern = "%Y/%m/%d %H:%M:%S";
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00", pattern, TOKYO));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00", pattern, "UTC"));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00", pattern, "-05:00"));
  }

  // An offset in the input is what the fields were written in, so the wall clock is still as
  // written: ruby does not convert it into the zone (that is TimeWithZone.set_zone_offset's
  // job, which only swaps the offset).
  @Test
  public void testStrptimeKeepsTheWallClockOfAnInputWithAnOffset() {
    String pattern = "%Y/%m/%d %H:%M:%S %z";
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 +0000", pattern, TOKYO));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 +0900", pattern, "UTC"));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 -0800", pattern, TOKYO));
    assertEquals(
        MAY_1_23H,
        RubyCompatibleTimeParser.strptime(
            "2020/05/01 23:00:00 +09:00", "%Y/%m/%d %H:%M:%S %:z", "UTC"));
  }

  // Whatever offset embulk's parser gives a name (its legacy table has PDT as -08:00, ruby's
  // as -07:00), the wall clock comes back as written, since the same table undoes it.
  @Test
  public void testStrptimeReadsAZoneNameInTheInput() {
    String pattern = "%Y/%m/%d %H:%M:%S %Z";
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 UTC", pattern, TOKYO));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 JST", pattern, "UTC"));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 PST", pattern, TOKYO));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 PDT", pattern, TOKYO));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 EDT", pattern, "UTC"));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 CDT", pattern, TOKYO));
    assertEquals(
        MAY_1_23H, RubyCompatibleTimeParser.strptime("2020/05/01 23:00:00 MDT", pattern, TOKYO));
  }

  // A pattern with a java: or ruby: prefix only takes a fixed-offset timezone (embulk's
  // TimestampFormatter resolves a prefixed pattern with a ZoneOffset), as before this change.
  @Test
  public void testStrptimeReadsAJavaPatternAndARubyPrefix() {
    assertEquals(
        MAY_1_23H,
        RubyCompatibleTimeParser.strptime(
            "2020/05/01 23:00:00 +0000", "java:yyyy/MM/dd HH:mm:ss xx", "+09:00"));
    assertEquals(
        MAY_1_23H,
        RubyCompatibleTimeParser.strptime(
            "2020/05/01 23:00:00 +0000", "ruby:%Y/%m/%d %H:%M:%S %z", "+09:00"));
  }

  @Test
  public void testStrptimeKeepsFractionalSeconds() {
    assertEquals(
        LocalDateTime.of(2020, 5, 1, 23, 0, 0, 123456000),
        RubyCompatibleTimeParser.strptime(
            "2020/05/01 23:00:00.123456", "%Y/%m/%d %H:%M:%S.%N", TOKYO));
  }

  @Test
  public void testStrptimeRejectsAnInputThePatternDoesNotRead() {
    assertThrows(
        DateTimeException.class,
        () -> RubyCompatibleTimeParser.strptime("not a time", "%Y/%m/%d %H:%M:%S", TOKYO));
  }

  // Time.parse(val) for the date shapes seen in practice, with whatever follows the date (a
  // time, an offset) ignored. 01/05/2020 is the 1st of May to ruby, not January the 5th.
  @Test
  public void testParseDateReadsTheDateShapesOfTimeParse() {
    LocalDate may1 = LocalDate.of(2020, 5, 1);
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("2020-05-01", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("2020/05/01", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("2020-5-1", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("20200501", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("01/05/2020", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("01-05-2020", null, TOKYO));
    assertEquals(
        LocalDate.of(2020, 12, 25), RubyCompatibleTimeParser.parseDate("25/12/2020", null, TOKYO));

    assertEquals(
        may1, RubyCompatibleTimeParser.parseDate("2020-05-01 23:00:00 +0000", null, TOKYO));
    assertEquals(
        may1, RubyCompatibleTimeParser.parseDate("2020-05-01T23:00:00+09:00", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("2020/05/01 23:00:00", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate("20200501T230000Z", null, TOKYO));
    assertEquals(may1, RubyCompatibleTimeParser.parseDate(" 2020-05-01 ", null, TOKYO));
  }

  // A shape ruby's Time.parse reads that this port doesn't is read with timestamp_format, as
  // the wall clock's date; without one it is an error, as a shape ruby can't read is.
  @Test
  public void testParseDateFallsBackToTheTimestampFormat() {
    assertEquals(
        LocalDate.of(2020, 5, 1),
        RubyCompatibleTimeParser.parseDate("01.05.2020", "%d.%m.%Y", TOKYO));
    assertEquals(
        LocalDate.of(2020, 5, 1),
        RubyCompatibleTimeParser.parseDate("01.05.2020 23:00 +0000", "%d.%m.%Y %H:%M %z", TOKYO));
    assertThrows(
        DateTimeParseException.class,
        () -> RubyCompatibleTimeParser.parseDate("01.05.2020", null, TOKYO));
    assertThrows(
        DateTimeException.class,
        () -> RubyCompatibleTimeParser.parseDate("not a date", "%Y/%m/%d", TOKYO));
  }

  // 12/25/2020 is an ArgumentError to ruby (no 25th month), not December the 25th. A value
  // error, so the same DateTimeParseException as a shape that can't be read at all.
  @Test
  public void testParseDateRejectsAnImpossibleDate() {
    assertThrows(
        DateTimeParseException.class,
        () -> RubyCompatibleTimeParser.parseDate("12/25/2020", null, TOKYO));
    assertThrows(
        DateTimeParseException.class,
        () -> RubyCompatibleTimeParser.parseDate("2020-02-30", null, TOKYO));
  }

  // A timezone embulk doesn't know is a configuration error, told as such rather than as a
  // NullPointerException or a value that can't be read.
  @Test
  public void testRejectsAnUnknownTimezone() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                RubyCompatibleTimeParser.strptime(
                    "2020/05/01 23:00:00", "%Y/%m/%d %H:%M:%S", "Asia/Tokyoo"));
    assertTrue(e.getMessage(), e.getMessage().contains("Asia/Tokyoo"));
    assertThrows(
        IllegalArgumentException.class,
        () -> RubyCompatibleTimeParser.zoneOffsetNow("Asia/Tokyoo"));
  }

  // The string_converter as a whole: the text for each type, null for a TIMESTAMP or DATETIME
  // with no timestamp_format, and an exception for a value the pattern doesn't read.
  @Test
  public void testConvert() {
    String pattern = "%Y/%m/%d %H:%M:%S %z";
    String src = "2020/05/01 23:00:00 +0000";
    assertEquals(
        "2020-05-01 23:00:00.000000 +09:00",
        RubyCompatibleTimeParser.convert(src, BigqueryColumnOptionType.TIMESTAMP, pattern, TOKYO));
    assertEquals(
        "2020-05-01 23:00:00.000000",
        RubyCompatibleTimeParser.convert(src, BigqueryColumnOptionType.DATETIME, pattern, TOKYO));
    assertEquals(
        "2020-05-01",
        RubyCompatibleTimeParser.convert(src, BigqueryColumnOptionType.DATE, pattern, TOKYO));

    assertNull(
        RubyCompatibleTimeParser.convert(src, BigqueryColumnOptionType.TIMESTAMP, null, TOKYO));
    assertNull(
        RubyCompatibleTimeParser.convert(src, BigqueryColumnOptionType.DATETIME, null, TOKYO));
    assertEquals(
        "2020-05-01",
        RubyCompatibleTimeParser.convert(src, BigqueryColumnOptionType.DATE, null, TOKYO));

    assertThrows(
        DateTimeException.class,
        () ->
            RubyCompatibleTimeParser.convert(
                "not a time", BigqueryColumnOptionType.TIMESTAMP, pattern, TOKYO));
  }

  // TimeWithZone.set_zone_offset(time, zone_offset).strftime("%Y-%m-%d %H:%M:%S.%6N %:z")
  @Test
  public void testFormatTimestamp() {
    LocalDateTime wallClock = LocalDateTime.of(2020, 5, 1, 23, 0, 0, 123456000);
    assertEquals(
        "2020-05-01 23:00:00.123456 +09:00",
        RubyCompatibleTimeParser.formatTimestamp(wallClock, ZoneOffset.ofHours(9)));
    assertEquals(
        "2020-05-01 23:00:00.123456 +00:00",
        RubyCompatibleTimeParser.formatTimestamp(wallClock, ZoneOffset.UTC));
    assertEquals(
        "2020-05-01 23:00:00.123456 -03:30",
        RubyCompatibleTimeParser.formatTimestamp(wallClock, ZoneOffset.ofHoursMinutes(-3, -30)));
    assertEquals(
        "2020-05-01 23:00:00.000000 +09:00",
        RubyCompatibleTimeParser.formatTimestamp(MAY_1_23H, ZoneOffset.ofHours(9)));
  }

  // time.strftime("%Y-%m-%d %H:%M:%S.%6N")
  @Test
  public void testFormatDatetime() {
    assertEquals(
        "2020-05-01 23:00:00.123456",
        RubyCompatibleTimeParser.formatDatetime(LocalDateTime.of(2020, 5, 1, 23, 0, 0, 123456000)));
    assertEquals("2020-05-01 23:00:00.000000", RubyCompatibleTimeParser.formatDatetime(MAY_1_23H));
  }

  // TimeWithZone.zone_offset(timezone), for zones without daylight saving time so that "now"
  // doesn't matter.
  @Test
  public void testZoneOffsetNow() {
    assertEquals(ZoneOffset.ofHours(9), RubyCompatibleTimeParser.zoneOffsetNow(TOKYO));
    assertEquals(ZoneOffset.ofHours(9), RubyCompatibleTimeParser.zoneOffsetNow("+09:00"));
    assertEquals(ZoneOffset.UTC, RubyCompatibleTimeParser.zoneOffsetNow("UTC"));
    assertEquals(
        ZoneOffset.ofHoursMinutes(-3, -30), RubyCompatibleTimeParser.zoneOffsetNow("-03:30"));
  }
}
