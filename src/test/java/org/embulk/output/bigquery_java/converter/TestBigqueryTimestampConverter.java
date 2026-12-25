package org.embulk.output.bigquery_java.converter;

import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATE;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATETIME;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.FLOAT;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.INTEGER;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.STRING;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.TIMESTAMP;
import static org.junit.Assert.assertEquals;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.embulk.config.ConfigSource;
import org.embulk.output.bigquery_java.BigqueryJavaOutputPlugin;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.spi.OutputPlugin;
import org.embulk.test.TestingEmbulk;
import org.embulk.util.config.ConfigMapper;
import org.embulk.util.config.ConfigMapperFactory;
import org.junit.Rule;
import org.junit.Test;

public class TestBigqueryTimestampConverter {
  private static final ConfigMapperFactory CONFIG_MAPPER_FACTORY =
      ConfigMapperFactory.builder().addDefaultModules().build();
  private static final ConfigMapper CONFIG_MAPPER = CONFIG_MAPPER_FACTORY.createConfigMapper();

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

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToInteger() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "INTEGER");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00.999 -> sub-second part is truncated, not rounded up
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200999L);

    convert(node, ts, INTEGER, columnOption);
    assertEquals(1588291200L, node.get("key").asLong());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToInteger_floorsBeforeEpoch() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "INTEGER");
    configSource.set("name", "key");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // 1ms before the epoch -> floor to -1, not truncate toward zero to 0 (matches ruby's to_i)
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(-1L);

    convert(node, ts, INTEGER, columnOption);
    assertEquals(-1L, node.get("key").asLong());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToFloat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "FLOAT");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, FLOAT, columnOption);
    assertEquals(1588291200.0, node.get("key").asDouble(), 0.0);
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToFloat_withFraction() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "FLOAT");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00.123
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200123L);

    convert(node, ts, FLOAT, columnOption);
    assertEquals(1588291200.123, node.get("key").asDouble(), 0.0);
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToFloat_beforeEpoch() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "FLOAT");
    configSource.set("name", "key");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // 1ms before the epoch: -1s + 999_000_000ns must round like ruby's to_f, not -1 + 0.999
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(-1L);

    convert(node, ts, FLOAT, columnOption);
    assertEquals(-0.001, node.get("key").asDouble(), 0.0);
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToTimestampColumnOption() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    // Fri May 01 2020 00:00:00
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, TIMESTAMP, null);
    assertEquals("2020-05-01 00:00:00.000000 +00:00", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToString() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, STRING, columnOption);
    assertEquals("2020-05-01 00:00:00.000000", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToString_withTimestampFormat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, STRING, columnOption);
    assertEquals("2020/05/01", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToDate() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, DATE, columnOption);
    assertEquals("2020-05-01", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToDatetime() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    // Fri May 01 2020 00:00:00
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, DATETIME, columnOption);
    assertEquals("2020-05-01 00:00:00.000000", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToString_usesDefaultTimezone() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    // Fri May 01 2020 00:00:00 UTC
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, STRING, columnOption, factoryOf(task));
    assertEquals("2020-05-01 09:00:00.000000", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToString_columnTimezoneOverridesDefaultTimezone() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    configSource.set("timezone", "UTC");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    // Fri May 01 2020 00:00:00 UTC
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, STRING, columnOption, factoryOf(task));
    assertEquals("2020-05-01 00:00:00.000000", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToDate_usesDefaultTimezone() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATE");
    configSource.set("name", "key");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    // Thu Apr 30 2020 20:00:00 UTC == Fri May 01 2020 05:00:00 JST
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588276800000L);

    convert(node, ts, DATE, columnOption, factoryOf(task));
    assertEquals("2020-05-01", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToDatetime_usesDefaultTimezone() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATETIME");
    configSource.set("name", "key");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    // Fri May 01 2020 00:00:00 UTC
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, DATETIME, columnOption, factoryOf(task));
    assertEquals("2020-05-01 09:00:00.000000", node.get("key").asText());
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  @Test
  public void testConvertTimestampToString_usesDefaultTimestampFormat() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timestamp_format", "%Y/%m/%d");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "STRING");
    configSource.set("name", "key");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    // Fri May 01 2020 00:00:00 UTC
    org.embulk.spi.time.Timestamp ts = org.embulk.spi.time.Timestamp.ofEpochMilli(1588291200000L);

    convert(node, ts, STRING, columnOption, factoryOf(task));
    assertEquals("2020/05/01", node.get("key").asText());
  }

  // The `timezone` is the offset it gives the run (ruby: localtime(zone_offset)), not the zone's
  // rules at the value's time: a January instant written in a run started in May gets New York's
  // summer offset, -04:00. And ruby's own table for the name: PDT is -07:00.
  @Test
  public void testConvertTimestampToDatetime_usesTheRunsOffsetOfTheTimezone() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DATETIME");
    configSource.set("name", "key");
    configSource.set("timezone", "America/New_York");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    org.embulk.spi.time.Timestamp january =
        org.embulk.spi.time.Timestamp.ofInstant(Instant.parse("2020-01-15T12:00:00Z"));

    convert(node, january, DATETIME, columnOption);
    assertEquals("2020-01-15 08:00:00.000000", node.get("key").asText());

    configSource.set("timezone", "PDT");
    columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    convert(node, january, DATETIME, columnOption);
    assertEquals("2020-01-15 05:00:00.000000", node.get("key").asText());
  }

  // BigqueryTimestampConverter.convertAndSet(node, "key", ...), with the parsers of a UTC run.
  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  private static void convert(
      ObjectNode node,
      org.embulk.spi.time.Timestamp ts,
      BigqueryColumnOptionType type,
      BigqueryColumnOption option) {
    convert(node, ts, type, option, TIME_PARSER_FACTORY);
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  private static void convert(
      ObjectNode node,
      org.embulk.spi.time.Timestamp ts,
      BigqueryColumnOptionType type,
      BigqueryColumnOption option,
      RubyCompatibleTimeParserFactory factory) {
    BigqueryTimestampConverter.convertAndSet(node, "key", ts, type, option, factory);
  }
}
