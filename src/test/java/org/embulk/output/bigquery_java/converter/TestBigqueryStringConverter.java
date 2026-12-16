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
}
