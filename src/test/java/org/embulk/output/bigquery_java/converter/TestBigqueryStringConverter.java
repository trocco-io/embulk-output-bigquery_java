package org.embulk.output.bigquery_java.converter;

import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATE;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATETIME;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.FLOAT;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.INTEGER;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.NUMERIC;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.RECORD;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.STRING;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.TIMESTAMP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.embulk.config.ConfigSource;
import org.embulk.output.bigquery_java.BigqueryJavaOutputPlugin;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;
import org.embulk.spi.OutputPlugin;
import org.embulk.test.TestingEmbulk;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.junit.Rule;
import org.junit.Test;

public class TestBigqueryStringConverter {
  protected static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();

  protected static final ConfigMapper CONFIG_MAPPER = CONFIG_MAPPER_FACTORY.createConfigMapper();

  private ConfigSource config;
  private static final String BASIC_RESOURCE_PATH = "/java/org/embulk/output/bigquery_java/";
  private static final Instant STARTED_AT = Instant.parse("2020-05-01T00:00:00Z");
  private static final RubyCompatibleTimeParserFactory TIME_PARSER_FACTORY =
      new RubyCompatibleTimeParserFactory(STARTED_AT, "UTC", "%Y-%m-%d %H:%M:%S.%6N");

  // The parsers of a task whose default_timezone matters to the test.
  private static RubyCompatibleTimeParserFactory factoryOf(PluginTask task) {
    return new RubyCompatibleTimeParserFactory(
        STARTED_AT, task.getDefaultTimezone(), task.getDefaultTimestampFormat());
  }

  private static ConfigSource loadYamlResource(TestingEmbulk embulk, String fileName) {
    return embulk.loadYamlResource(BASIC_RESOURCE_PATH + fileName);
  }

  @Rule
  public TestingEmbulk embulk =
      TestingEmbulk.builder()
          .registerPlugin(OutputPlugin.class, "bigquery_java", BigqueryJavaOutputPlugin.class)
          .build();

  @Test
  public void testConvertStringToString() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "data", STRING, columnOption);

    assertEquals("data", node.get("key").asText());
  }

  @Test
  public void testConvertStringToInt() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "INTEGER");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "1", INTEGER, columnOption);

    assertEquals(1, node.get("key").asInt());
  }

  @Test
  public void testConvertStringToFloat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "FLOAT");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "1.0", FLOAT, columnOption);

    assertEquals(1.0, node.get("key").asDouble(), 0);
  }

  // As ruby compares the value with 'true' and 'false': in lower case only.
  @Test
  public void testConvertStringToBoolean_takesTrueAndFalseExactly() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, "true", BigqueryColumnOptionType.BOOLEAN, null);
    assertEquals("{\"key\":true}", node.toString());
    convert(node, "false", BigqueryColumnOptionType.BOOLEAN, null);
    assertEquals("{\"key\":false}", node.toString());
    convert(node, null, BigqueryColumnOptionType.BOOLEAN, null);
    assertEquals("{\"key\":null}", node.toString());

    for (String src : new String[] {"TRUE", "True", "False", " true", "1", ""}) {
      BigqueryTypeCastException e =
          assertThrows(
              src,
              BigqueryTypeCastException.class,
              () -> convert(node, src, BigqueryColumnOptionType.BOOLEAN, null));
      assertEquals(src + " cannot be converted to BOOLEAN", e.getMessage());
    }
  }

  // The reading itself is TestRubyNumber's. Here: that INTEGER and FLOAT go through it, and what
  // becomes of null, of a value it can't read and of one too large.
  @Test
  public void testConvertStringToInt_readsAsRubyInteger() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, " 1_000\n", INTEGER, null);
    assertEquals("{\"key\":1000}", node.toString());

    convert(node, "0x1A", INTEGER, null);
    assertEquals("{\"key\":26}", node.toString());

    convert(node, "010", INTEGER, null);
    assertEquals("{\"key\":8}", node.toString());
  }

  @Test
  public void testConvertStringToInt_keepsAValueLargerThanAnInt() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, "9223372036854775807", INTEGER, null);
    assertEquals("{\"key\":9223372036854775807}", node.toString());

    // Past an INTEGER's range: written as it is, for BigQuery to refuse.
    convert(node, "9223372036854775808", INTEGER, null);
    assertEquals("{\"key\":9223372036854775808}", node.toString());
  }

  @Test
  public void testConvertStringToInt_null() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, null, INTEGER, null);

    assertTrue(node.get("key").isNull());
  }

  @Test
  public void testConvertStringToInt_notAnInteger() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    for (String src : new String[] {"", "1.0", "1e3", "08", "abc", "1 2"}) {
      BigqueryTypeCastException e =
          assertThrows(
              src, BigqueryTypeCastException.class, () -> convert(node, src, INTEGER, null));
      assertEquals(src + " cannot be converted to INTEGER", e.getMessage());
    }
  }

  @Test
  public void testConvertStringToFloat_readsAsRubyFloat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    // A double, not a float: every digit that ruby keeps.
    convert(node, "0.30000000000000004", FLOAT, null);
    assertEquals("{\"key\":0.30000000000000004}", node.toString());

    convert(node, " 1_000.5 ", FLOAT, null);
    assertEquals("{\"key\":1000.5}", node.toString());

    convert(node, "1e3", FLOAT, null);
    assertEquals("{\"key\":1000.0}", node.toString());

    convert(node, "10", FLOAT, null);
    assertEquals("{\"key\":10.0}", node.toString());
  }

  @Test
  public void testConvertStringToFloat_null() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, null, FLOAT, null);

    assertTrue(node.get("key").isNull());
  }

  @Test
  public void testConvertStringToFloat_notAFloat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    // The last two: an infinity, which ruby reads and then can't write as JSON.
    for (String src : new String[] {"", "1.", "NaN", "Infinity", "1f", "abc", "1e400", "-1e400"}) {
      BigqueryTypeCastException e =
          assertThrows(src, BigqueryTypeCastException.class, () -> convert(node, src, FLOAT, null));
      assertEquals(src + " cannot be converted to FLOAT", e.getMessage());
    }
  }

  // The reading itself (offsets, zone names, the shapes of a date) is
  // TestRubyCompatibleTimeParser's.
  // Here: that each type goes through it, and what becomes of null and of a value it can't read.
  @Test
  public void testConvertStringToDate() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATE");
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "2020/05/01", DATE, columnOption);
    assertEquals("2020-05-01", node.get("key").asText());

    // As ruby, which reads a DATE with Time.parse and never looks at timestamp_format.
    convert(node, "20200501", DATE, columnOption);
    assertEquals("2020-05-01", node.get("key").asText());

    assertThrows(
        BigqueryTypeCastException.class, () -> convert(node, "2020_05_01", DATE, columnOption));
  }

  @Test
  public void testConvertStringToDate_withoutTimeFormat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATE");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    // As ruby, a DATE is read with Time.parse even without timestamp_format, so it comes out as
    // %Y-%m-%d whatever the input's shape was.
    convert(node, "2020/05/01", DATE, columnOption);
    assertEquals("2020-05-01", node.get("key").asText());

    assertThrows(
        BigqueryTypeCastException.class, () -> convert(node, "not a date", DATE, columnOption));
  }

  // ruby keeps the wall clock of an input that carries its own offset and only swaps the offset
  // for `timezone`; DATETIME and DATE drop the offset, so they are the wall clock as written.
  @Test
  public void testConvertStringToTimeTypes_keepTheWallClockOfAnInputWithAnOffset() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryColumnOption columnOption = optionWithFormat("%Y/%m/%d %H:%M:%S %z");
    RubyCompatibleTimeParserFactory tokyo = factoryOf(taskIn("Asia/Tokyo"));
    String src = "2020/05/01 23:00:00 +0000";

    convert(node, src, TIMESTAMP, columnOption, tokyo);
    assertEquals("2020-05-01 23:00:00.000000 +09:00", node.get("key").asText());
    convert(node, src, DATETIME, columnOption, tokyo);
    assertEquals("2020-05-01 23:00:00.000000", node.get("key").asText());
    convert(node, src, DATE, columnOption, tokyo);
    assertEquals("2020-05-01", node.get("key").asText());
  }

  // A timezone embulk doesn't know is a configuration error, not a value that can't be read:
  // it goes up as it is rather than as a BigqueryTypeCastException per row.
  @Test
  public void testConvertStringToTimeTypes_failOnAnUnknownTimezoneAsAConfigurationError() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryColumnOption columnOption = optionWithFormat("%Y/%m/%d %H:%M:%S");
    RubyCompatibleTimeParserFactory unknown = factoryOf(taskIn("Asia/Tokyoo"));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> convert(node, "2020/05/01 23:00:00", TIMESTAMP, columnOption, unknown));
    assertTrue(e.getMessage(), e.getMessage().contains("Asia/Tokyoo"));
  }

  // A nested time value the pattern doesn't read fails the whole RECORD, naming the record as
  // ruby's RECORD converter does, with the field's own message after it.
  @Test
  public void testConvertStringToRecord_rejectsANestedTimeValueThePatternDoesNotRead() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryColumnOption columnOption =
        recordOf(timestampField().set("timestamp_format", "%Y/%m/%d %H:%M:%S"));
    String src = "{\"ts\":\"not a time\"}";

    BigqueryTypeCastException e =
        assertThrows(
            BigqueryTypeCastException.class, () -> convert(node, src, RECORD, columnOption));
    assertTrue(e.getMessage(), e.getMessage().startsWith(src + " cannot be converted to RECORD"));
    assertTrue(
        e.getMessage(), e.getMessage().contains("not a time cannot be converted to TIMESTAMP"));
  }

  // A nested field's parser that can't be built is a configuration error, as a column's is,
  // not a type-cast error of every record (the transaction checks it first; this is for a
  // caller that didn't).
  @Test
  public void testConvertStringToRecord_letsANestedConfigurationErrorThrough() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryColumnOption columnOption = recordOf(timestampField().set("timezone", "Asia/Tokyoo"));
    String src = "{\"ts\":\"2020-05-01 00:00:00\"}";

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> convert(node, src, RECORD, columnOption));
    assertTrue(e.getMessage(), e.getMessage().contains("Asia/Tokyoo"));
  }

  // ruby: with_typecast_error, for each of the three types.
  @Test
  public void testConvertStringToTimeTypes_rejectAValueThePatternDoesNotRead() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryColumnOption columnOption = optionWithFormat("%Y/%m/%d %H:%M:%S");

    for (BigqueryColumnOptionType type : TIME_TYPES) {
      BigqueryTypeCastException e =
          assertThrows(
              BigqueryTypeCastException.class,
              () -> convert(node, "not a time", type, columnOption));
      assertTrue(
          e.getMessage(), e.getMessage().startsWith("not a time cannot be converted to " + type));
    }
  }

  // ruby: `next nil if val.nil?`, with or without timestamp_format.
  @Test
  public void testConvertStringToTimeTypes_null() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryColumnOption columnOption = optionWithFormat("%Y/%m/%d %H:%M:%S");

    for (BigqueryColumnOptionType type : TIME_TYPES) {
      convert(node, null, type, columnOption);
      assertTrue(type.toString(), node.get("key").isNull());
    }
  }

  private static final BigqueryColumnOptionType[] TIME_TYPES = {TIMESTAMP, DATETIME, DATE};

  // BigqueryStringConverter.convertAndSet(node, "key", ...), with the parsers of a UTC run.
  private static void convert(
      ObjectNode node, String src, BigqueryColumnOptionType type, BigqueryColumnOption option) {
    convert(node, src, type, option, TIME_PARSER_FACTORY);
  }

  private static void convert(
      ObjectNode node,
      String src,
      BigqueryColumnOptionType type,
      BigqueryColumnOption option,
      RubyCompatibleTimeParserFactory factory) {
    BigqueryStringConverter.convertAndSet(node, "key", src, type, option, factory);
  }

  // The task of base.yml with this default_timezone.
  private PluginTask taskIn(String defaultTimezone) {
    ConfigSource base = loadYamlResource(embulk, "base.yml");
    return CONFIG_MAPPER.map(base.set("default_timezone", defaultTimezone), PluginTask.class);
  }

  // The option of column "key" with this timestamp_format.
  private BigqueryColumnOption optionWithFormat(String format) {
    ConfigSource option = embulk.newConfig().set("name", "key").set("timestamp_format", format);
    return CONFIG_MAPPER.map(option, BigqueryColumnOption.class);
  }

  // A TIMESTAMP field "ts" of a RECORD.
  private ConfigSource timestampField() {
    return embulk.newConfig().set("name", "ts").set("type", "TIMESTAMP");
  }

  // The option of a RECORD column "key" with this one field.
  private BigqueryColumnOption recordOf(ConfigSource field) {
    ConfigSource option =
        embulk
            .newConfig()
            .set("name", "key")
            .set("type", "RECORD")
            .set("fields", Arrays.asList(field));
    return CONFIG_MAPPER.map(option, BigqueryColumnOption.class);
  }

  @Test
  public void testConvertStringToDatetime() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATETIME");
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "2020/05/01 00:00:00", DATETIME, columnOption);

    assertEquals("2020-05-01 00:00:00.000000", node.get("key").asText());
  }

  @Test
  public void testConvertStringToDatetime_withoutTimeFormat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATETIME");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "2020-05-01 00:00:00.000000", DATETIME, columnOption);
    assertEquals("2020-05-01 00:00:00.000000", node.get("key").asText());

    convert(node, "2020/05/01 00:00:00.000000", DATETIME, columnOption);
    assertEquals("2020/05/01 00:00:00.000000", node.get("key").asText());
  }

  @Test
  public void testConvertStringToTimestamp() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "TIMESTAMP");
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "2020/05/01 00:00:00", TIMESTAMP, columnOption);

    assertEquals("2020-05-01 00:00:00.000000 +00:00", node.get("key").asText());
  }

  @Test
  public void testConvertStringToTimestamp_withoutTimeFormat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "TIMESTAMP");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);

    convert(node, "2020-05-01 00:00:00.000000 +09:00", TIMESTAMP, columnOption);
    assertEquals("2020-05-01 00:00:00.000000 +09:00", node.get("key").asText());

    convert(node, "2020/05/01 00:00:00.000000 +09:00", TIMESTAMP, columnOption);
    assertEquals("2020/05/01 00:00:00.000000 +09:00", node.get("key").asText());
  }

  // The reading itself is TestRubyNumber's. Here: that a NUMERIC goes through it and is rounded
  // up to the scale, and what becomes of null, of a text that is no number and of a NaN.
  @Test
  public void testConvertStringToNumeric_readsAsRubyBigDecimal() {
    assertNumeric(new BigDecimal("1000.5"), " 1_000.5 ", 9);
    assertNumeric(new BigDecimal("1000"), "1d3", 9);
    assertNumeric(new BigDecimal("0.12345679"), "0.1234567891", 9);
    assertNumeric(new BigDecimal("-0.123456789"), "-0.1234567899", 9);
    assertNumeric(new BigDecimal("1.56"), "1.551", 2);
    assertNumeric(new BigDecimal("-1.55"), "-1.559", 2);
    assertNumeric(new BigDecimal("2"), "1.5", 0);
  }

  // Ruby's BigDecimal() refuses no text: the number it begins with, and 0 with none.
  @Test
  public void testConvertStringToNumeric_readsWhatATextBeginsWith() {
    assertNumeric(new BigDecimal("1"), "1,000", 9);
    assertNumeric(new BigDecimal("1.5"), "1.5abc", 9);
    assertNumeric(BigDecimal.ZERO, "abc", 9);
    assertNumeric(BigDecimal.ZERO, "", 9);
    assertNumeric(BigDecimal.ZERO, "0x1A", 9);
  }

  // Whichever Jackson writes it: the one this ships with strips the zeros itself, a later one
  // keeps them.
  @Test
  public void testConvertStringToNumeric_writesNoZeroAtTheEnd() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, "1.50", NUMERIC, numericOption(9));
    assertEquals("{\"key\":1.5}", node.toString());
    convert(node, "100", NUMERIC, numericOption(9));
    assertEquals("{\"key\":1E+2}", node.toString());
    convert(node, "0.000", NUMERIC, numericOption(9));
    assertEquals("{\"key\":0}", node.toString());
    convert(node, "abc", NUMERIC, numericOption(9));
    assertEquals("{\"key\":0}", node.toString());
    convert(node, "1.5e-2147483647", NUMERIC, numericOption(9));
    assertEquals("{\"key\":0}", node.toString());
  }

  // A number far too small to round by dividing it: read at once, where JRuby fails to round it.
  @Test(timeout = 10000)
  public void testConvertStringToNumeric_roundsANumberWithAnExponentInTheBillions() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, "1e-1000000000", NUMERIC, numericOption(9));
    assertEquals("{\"key\":1E-9}", node.toString());
    convert(node, "-1e-1000000000", NUMERIC, numericOption(9));
    assertEquals("{\"key\":0}", node.toString());
  }

  // BigDecimal can't strip the zeros of this one, at the end of its exponent's range.
  @Test
  public void testConvertStringToNumeric_keepsTheZerosItCannotStrip() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, "100e2147483647", NUMERIC, numericOption(9));
    assertEquals("{\"key\":1.00E+2147483649}", node.toString());
    convert(node, "10e2147483647", NUMERIC, numericOption(9));
    assertEquals("{\"key\":1E+2147483648}", node.toString());
  }

  // A NUMERIC nested in a RECORD is rounded to the scale of the column.
  @Test
  public void testConvertStringToRecord_roundsANestedNumericToTheColumnScale() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    ConfigSource option =
        embulk
            .newConfig()
            .set("name", "key")
            .set("type", "RECORD")
            .set("scale", 2)
            .set(
                "fields",
                Arrays.asList(embulk.newConfig().set("name", "n").set("type", "NUMERIC")));

    convert(
        node, "{\"n\":\"1.231\"}", RECORD, CONFIG_MAPPER.map(option, BigqueryColumnOption.class));
    assertEquals("{\"key\":{\"n\":1.24}}", node.toString());
  }

  @Test
  public void testConvertStringToNumeric_nullAndNotANumber() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();

    convert(node, null, NUMERIC, numericOption(9));
    assertEquals("{\"key\":null}", node.toString());

    // As ruby writes them, for BigQuery to refuse.
    convert(node, "NaN", NUMERIC, numericOption(9));
    assertEquals("{\"key\":\"NaN\"}", node.toString());
    convert(node, "-Infinity", NUMERIC, numericOption(9));
    assertEquals("{\"key\":\"-Infinity\"}", node.toString());
    convert(node, "1e99999999999", NUMERIC, numericOption(9));
    assertEquals("{\"key\":\"Infinity\"}", node.toString());
  }

  private void assertNumeric(BigDecimal expected, String src, int scale) {
    assertEquals(src, 0, expected.compareTo(numeric(src, scale)));
  }

  // The value a text is read into.
  private BigDecimal numeric(String src, int scale) {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, src, NUMERIC, numericOption(scale));
    return node.get("key").decimalValue();
  }

  private BigqueryColumnOption numericOption(int scale) {
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "NUMERIC");
    configSource.set("name", "key");
    configSource.set("scale", scale);
    return CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
  }

  @Test
  public void testConvertStringToNumeric() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "NUMERIC");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    convert(node, "123.456", NUMERIC, columnOption);

    assertTrue(node.get("key").isBigDecimal());
    assertEquals(123.456, node.get("key").asDouble(), 0);
  }

  @Test
  public void testConvertStringToTimestamp_usesDefaultTimezone() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "TIMESTAMP");
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    convert(node, "2020/05/01 00:00:00", TIMESTAMP, columnOption, factoryOf(task));

    assertEquals("2020-05-01 00:00:00.000000 +09:00", node.get("key").asText());
  }
  // The option of a RECORD column "key" with no fields.
  private BigqueryColumnOption recordOfNoFields() {
    ConfigSource option = embulk.newConfig().set("name", "key").set("type", "RECORD");
    return CONFIG_MAPPER.map(option, BigqueryColumnOption.class);
  }

  private static void assertNotARecord(String src, BigqueryColumnOption option) {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryTypeCastException e =
        assertThrows(
            src, BigqueryTypeCastException.class, () -> convert(node, src, RECORD, option));
    assertTrue(e.getMessage(), e.getMessage().startsWith(src + " cannot be converted to RECORD"));
  }

  // ruby's JSON.parse reads one object or one array and nothing else.
  @Test
  public void testConvertStringToRecord_readsOneObjectOrArrayAndNothingElse() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, " {\"a\":1} \n", RECORD, recordOfNoFields());
    assertEquals("{\"key\":{\"a\":1}}", node.toString());
    convert(node, "[1,{\"a\":2}]", RECORD, recordOfNoFields());
    assertEquals("{\"key\":[1,{\"a\":2}]}", node.toString());

    for (String src :
        new String[] {
          "5", "1.5", "\"a\"", "true", "null", "", " ", "{\"a\":1}{\"b\":2}", "{\"a\":1} x", "[1]1"
        }) {
      assertNotARecord(src, recordOfNoFields());
      assertNotARecord(src, recordOf(timestampField()));
    }
  }

  // A comment is a blank to ruby's parser, when it ends.
  @Test
  public void testConvertStringToRecord_readsOverAComment() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, "/* c */ {\"v\": /* d */ 1} // e\n", RECORD, recordOfNoFields());
    assertEquals("{\"key\":{\"v\":1}}", node.toString());
    convert(node, "{ // c\r \"v\":1\n}", RECORD, recordOfNoFields());
    assertEquals("{\"key\":{}}", node.toString());
    convert(node, "{\"v\":\"a // b /* c \\\" */\"}", RECORD, recordOfNoFields());
    assertEquals("{\"key\":{\"v\":\"a // b /* c \\\" */\"}}", node.toString());

    assertNotARecord("{\"v\":1} // c", recordOfNoFields());
    assertNotARecord("{\"v\":1} // c\r", recordOfNoFields());
    assertNotARecord("{\"v\":1} /* c", recordOfNoFields());
    assertNotARecord("{\"v\":1} /*/", recordOfNoFields());
    assertNotARecord("# c\n{\"v\":1}", recordOfNoFields());
    assertNotARecord("{\"v\":1/**/2}", recordOfNoFields());
  }

  @Test
  public void testConvertStringToRecord_refusesHalfOfASurrogatePair() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, "{\"v\":\"\\ud83d\\ude04\"}", RECORD, recordOfNoFields());
    assertEquals(new String(Character.toChars(0x1F604)), node.get("key").get("v").textValue());

    assertNotARecord("{\"v\":\"\\ud83d\"}", recordOfNoFields());
    assertNotARecord("{\"v\":\"\\ude04\\ud83d\"}", recordOfNoFields());
    assertNotARecord("{\"\\ud83d\":1}", recordOfNoFields());
    assertNotARecord("{\"w\":[{\"x\":\"a\\ude04z\"}]}", recordOfNoFields());
  }

  // A number too large for a double is an infinity to ruby too, which then fails to write it.
  @Test
  public void testConvertStringToRecord_refusesANumberTooLargeToWrite() {
    BigqueryColumnOption ofAString =
        recordOf(embulk.newConfig().set("name", "v").set("type", "STRING"));
    BigqueryColumnOption ofAnInteger =
        recordOf(embulk.newConfig().set("name", "v").set("type", "INTEGER"));
    for (String src :
        new String[] {"{\"v\":1e400}", "{\"v\":-1e400}", "{\"w\":[{\"x\":1e400}]}", "[1e400]"}) {
      assertNotARecord(src, recordOfNoFields());
      assertNotARecord(src, ofAString);
    }
    assertNotARecord("{\"v\":1e400}", ofAnInteger);

    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, "{\"v\":1e-400}", RECORD, recordOfNoFields());
    assertEquals("{\"key\":{\"v\":0.0}}", node.toString());

    // A NUMERIC field makes a text of it, as ruby does, for BigQuery to refuse.
    BigqueryColumnOption ofANumeric =
        recordOf(embulk.newConfig().set("name", "v").set("type", "NUMERIC"));
    convert(node, "{\"v\":1e400}", RECORD, ofANumeric);
    assertEquals("{\"key\":{\"v\":\"Infinity\"}}", node.toString());
  }
  // ruby's parser drops a backslash before a character that makes no escape with it.
  @Test
  public void testConvertStringToRecord_dropsABackslashThatEscapesNothing() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, "{\"v\":\"it\\'s C:\\Users \\q\\0\"}", RECORD, recordOfNoFields());
    assertEquals("it's C:Users q0", node.get("key").get("v").textValue());
    convert(node, "{\"a\\qb\":\"\\\\\\/\\n\"}", RECORD, recordOfNoFields());
    assertEquals("\\/\n", node.get("key").get("aqb").textValue());

    assertNotARecord("{\"v\":\"\\\t\"}", recordOfNoFields());
    assertNotARecord("{\"v\":\"\\\n\"}", recordOfNoFields());
    assertNotARecord("{\"v\":\"\\uZZZZ\"}", recordOfNoFields());
    assertNotARecord("{\"v\":\"\\u12\"}", recordOfNoFields());
    assertNotARecord("{\"v\":\"a\\\"}", recordOfNoFields());
  }

  private static String arrays(int depth) {
    StringBuilder text = new StringBuilder();
    for (int i = 0; i < depth; i++) {
      text.append('[');
    }
    for (int i = 0; i < depth; i++) {
      text.append(']');
    }
    return text.toString();
  }

  // {"a":{"a": ... {}}}, `depth` objects in all.
  private static String objects(int depth) {
    StringBuilder text = new StringBuilder();
    for (int i = 1; i < depth; i++) {
      text.append("{\"a\":");
    }
    text.append("{}");
    for (int i = 1; i < depth; i++) {
      text.append('}');
    }
    return text.toString();
  }

  // ruby writes a row nested 100 deep at most, the row itself being the first.
  @Test
  public void testConvertStringToRecord_refusesAValueNestedTooDeep() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    convert(node, arrays(99), RECORD, recordOfNoFields());
    assertEquals("{\"key\":" + arrays(99) + "}", node.toString());
    convert(node, objects(99), RECORD, recordOfNoFields());
    assertEquals("{\"key\":" + objects(99) + "}", node.toString());

    for (int depth : new int[] {100, 101, 5000}) {
      assertNotARecord(arrays(depth), recordOfNoFields());
      assertNotARecord(objects(depth), recordOfNoFields());
    }

    // A NUMERIC field makes 0 of an object, so what is written is not deep: it is refused only
    // where ruby's parser stops reading, one level further.
    BigqueryColumnOption ofANumeric =
        recordOf(embulk.newConfig().set("name", "a").set("type", "NUMERIC"));
    convert(node, objects(100), RECORD, ofANumeric);
    assertEquals("{\"key\":{\"a\":0}}", node.toString());
    assertNotARecord(objects(101), ofANumeric);
  }
}
