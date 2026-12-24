package org.embulk.output.bigquery_java.converter.time;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.Test;

// The port of Time.parse against the ruby plugin's own runtime: every case of
// ruby_time/expected.tsv, with the value JRuby 9.1 gives it (generated there by
// ruby_time/generate.rb, see it for how). The current time and the local zone are the generator's.
public class TestRubyTimePort {
  private static final Instant NOW = Instant.parse("2020-05-01T00:00:00Z");
  private static final ZoneId LOCAL = ZoneId.of("Asia/Tokyo");
  // "%Y-%m-%d %H:%M:%S.%6N %:z", the year as ruby writes it (no sign for a positive one).
  private static final DateTimeFormatter FORMAT =
      new DateTimeFormatterBuilder()
          .appendValue(ChronoField.YEAR, 4, 9, SignStyle.NORMAL)
          .appendPattern("-MM-dd HH:mm:ss.SSSSSS xxx")
          .toFormatter();

  // Where this port is not ruby, on purpose: the value expected here instead of JRuby's.
  private static final Map<String, String> KNOWN_DIFFERENCES = new HashMap<>();

  static {
    // JRuby's Time adds a millisecond to a time before 1970 that has digits below the
    // millisecond; the time is kept as written here.
    KNOWN_DIFFERENCES.put(
        "parse\t1969-12-31 23:59:59.999999\t", "1969-12-31 23:59:59.999999 +09:00");
  }

  @Test
  public void testEveryCaseReadsAsRubyReadsIt() throws IOException {
    List<String> mismatches = new ArrayList<>();
    int count = 0;
    try (BufferedReader in =
        new BufferedReader(
            new InputStreamReader(
                getClass().getResourceAsStream("/ruby_time/expected.tsv"),
                StandardCharsets.UTF_8))) {
      String line;
      while ((line = in.readLine()) != null) {
        String[] fields = line.split("\t", -1);
        String kind = fields[0];
        String text = fields[1];
        String format = fields[2];
        String expected =
            KNOWN_DIFFERENCES.getOrDefault(kind + "\t" + text + "\t" + format, fields[3]);
        String actual;
        try {
          assertEquals("parse", kind);
          OffsetDateTime t = RubyTime.parse(text, NOW, LOCAL);
          actual = t.format(FORMAT);
        } catch (DateTimeParseException e) {
          actual = "ERR";
        }
        count++;
        if (!actual.equals(expected)) {
          mismatches.add(
              String.format(
                  "%s %s%s: ruby %s, java %s",
                  kind, text, format.isEmpty() ? "" : " [" + format + "]", expected, actual));
        }
      }
    }
    assertTrue(count > 100);
    assertEquals(String.join("\n", mismatches), 0, mismatches.size());
  }
}
