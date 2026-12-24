package org.embulk.output.bigquery_java.converter.time;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.Test;

// What is taken as a timezone, and what is refused.
public class TestTimezones {
  @Test
  public void testTakesAnOffsetARegionNameAndUtc() {
    assertEquals(ZoneOffset.ofHours(9), Timezones.zoneId("+09:00"));
    assertEquals(ZoneOffset.ofHours(9), Timezones.zoneId("+0900"));
    assertEquals(ZoneOffset.ofHours(9), Timezones.zoneId("+09"));
    assertEquals(ZoneOffset.ofHoursMinutes(-3, -30), Timezones.zoneId("-03:30"));
    assertEquals(ZoneId.of("Asia/Tokyo"), Timezones.zoneId("Asia/Tokyo"));
    assertEquals(ZoneId.of("America/New_York"), Timezones.zoneId("America/New_York"));
    assertEquals(ZoneId.of("Etc/GMT+9"), Timezones.zoneId("Etc/GMT+9"));
    assertEquals(ZoneOffset.UTC, Timezones.zoneId("UTC"));
  }

  // An abbreviation other than UTC is refused, one of ruby's table (PDT, Z, GMT) and one of
  // embulk's own (JST) alike; so is a region there is not.
  @Test
  public void testRefusesAnAbbreviationAndAnUnknownName() {
    for (String timezone :
        new String[] {
          "PDT",
          "PST",
          "EST",
          "Z",
          "GMT",
          "A",
          "JST",
          "jst",
          "utc",
          "+9",
          "UTC+9",
          "Asia/Tokyoo",
          "XYZ",
          ""
        }) {
      IllegalArgumentException e =
          assertThrows(timezone, IllegalArgumentException.class, () -> Timezones.zoneId(timezone));
      assertTrue(
          e.getMessage(), e.getMessage().startsWith("timezone format is invalid: " + timezone));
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
