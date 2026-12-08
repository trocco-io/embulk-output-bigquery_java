package org.embulk.output.bigquery_java.converter.time;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.Test;

// What ruby's TimeWithZone.zone_offset takes as a timezone, and what it refuses.
public class TestTimezones {
  @Test
  public void testTakesAnOffsetARegionNameAndRubysAbbreviations() {
    assertEquals(ZoneOffset.ofHours(9), Timezones.zoneId("+09:00"));
    assertEquals(ZoneOffset.ofHours(9), Timezones.zoneId("+0900"));
    assertEquals(ZoneOffset.ofHours(9), Timezones.zoneId("+09"));
    assertEquals(ZoneOffset.ofHoursMinutes(-3, -30), Timezones.zoneId("-03:30"));
    assertEquals(ZoneId.of("Asia/Tokyo"), Timezones.zoneId("Asia/Tokyo"));
    assertEquals(ZoneId.of("America/New_York"), Timezones.zoneId("America/New_York"));
    assertEquals(ZoneId.of("Etc/GMT+9"), Timezones.zoneId("Etc/GMT+9"));
    assertEquals(ZoneOffset.UTC, Timezones.zoneId("UTC"));
    assertEquals(ZoneOffset.UTC, Timezones.zoneId("Z"));
    assertEquals(ZoneOffset.UTC, Timezones.zoneId("GMT"));
    // Daylight names are the daylight offsets, as in ruby (embulk's own table has PDT -08:00).
    assertEquals(ZoneOffset.ofHours(-7), Timezones.zoneId("PDT"));
    assertEquals(ZoneOffset.ofHours(-8), Timezones.zoneId("PST"));
    assertEquals(ZoneOffset.ofHours(-5), Timezones.zoneId("EST"));
    assertEquals(ZoneOffset.ofHours(1), Timezones.zoneId("A"));
    assertEquals(ZoneOffset.ofHours(-12), Timezones.zoneId("Y"));
  }

  // A name ruby refuses is what embulk's own zone table makes of it, as this plugin always had
  // it (a difference from ruby on purpose); ruby's own rules come first, so PDT stays -07:00.
  @Test
  public void testTakesWhatEmbulksOwnTableKnowsWhereRubyRefuses() {
    assertEquals(ZoneOffset.ofHours(9), offsetOf("JST"));
    assertEquals(ZoneOffset.ofHours(9), offsetOf("jst"));
    assertEquals(ZoneOffset.UTC, offsetOf("utc"));
    assertEquals(ZoneOffset.ofHours(9), offsetOf("+9"));
    assertEquals(ZoneOffset.ofHours(9), offsetOf("UTC+9"));
    assertEquals(ZoneOffset.ofHours(-7), offsetOf("PDT"));
    assertEquals(ZoneOffset.ofHours(-7), offsetOf("pdt"));
  }

  private static ZoneOffset offsetOf(String timezone) {
    return Timezones.zoneId(timezone).getRules().getOffset(Instant.EPOCH);
  }

  @Test
  public void testRefusesWhatNeitherRubyNorEmbulkTakes() {
    for (String timezone : new String[] {"Asia/Tokyoo", "XYZ", ""}) {
      IllegalArgumentException e =
          assertThrows(timezone, IllegalArgumentException.class, () -> Timezones.zoneId(timezone));
      assertEquals("timezone format is invalid: " + timezone, e.getMessage());
    }
  }

  // Ruby takes +19:00; java.time can't hold it, and says so rather than calling it a format error.
  @Test
  public void testTellsAnOffsetBeyondWhatJavaHoldsAsOutOfRange() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> Timezones.zoneId("+19:00"));
    assertEquals("timezone offset is out of range: +19:00", e.getMessage());
  }
}
