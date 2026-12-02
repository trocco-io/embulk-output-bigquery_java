package org.embulk.output.bigquery_java.converter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import org.embulk.config.ConfigSource;
import org.embulk.output.bigquery_java.BigqueryJavaOutputPlugin;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.PluginTask;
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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node, "key", "data", BigqueryColumnOptionType.STRING, columnOption, task);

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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node, "key", "1", BigqueryColumnOptionType.INTEGER, columnOption, task);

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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node, "key", "1.0", BigqueryColumnOptionType.FLOAT, columnOption, task);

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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node, "key", "2020/05/01", BigqueryColumnOptionType.DATE, columnOption, task);
    assertEquals("2020-05-01", node.get("key").asText());

    // As ruby, which reads a DATE with Time.parse and never looks at timestamp_format.
    BigqueryStringConverter.convertAndSet(
        node, "key", "20200501", BigqueryColumnOptionType.DATE, columnOption, task);
    assertEquals("2020-05-01", node.get("key").asText());

    assertThrows(
        BigqueryTypeCastException.class,
        () -> {
          BigqueryStringConverter.convertAndSet(
              node, "key", "May 1 2020", BigqueryColumnOptionType.DATE, columnOption, task);
        });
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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    // As ruby, a DATE is read with Time.parse even without timestamp_format, so it comes out as
    // %Y-%m-%d whatever the input's shape was.
    BigqueryStringConverter.convertAndSet(
        node, "key", "2020/05/01", BigqueryColumnOptionType.DATE, columnOption, task);
    assertEquals("2020-05-01", node.get("key").asText());

    assertThrows(
        BigqueryTypeCastException.class,
        () -> {
          BigqueryStringConverter.convertAndSet(
              node, "key", "not a date", BigqueryColumnOptionType.DATE, columnOption, task);
        });
  }

  // ruby keeps the wall clock of an input that carries its own offset and only swaps the offset
  // for `timezone`; DATETIME and DATE drop the offset, so they are the wall clock as written.
  @Test
  public void testConvertStringToTimeTypes_keepTheWallClockOfAnInputWithAnOffset() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S %z");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    String src = "2020/05/01 23:00:00 +0000";

    BigqueryStringConverter.convertAndSet(
        node, "key", src, BigqueryColumnOptionType.TIMESTAMP, columnOption, task);
    assertEquals("2020-05-01 23:00:00.000000 +09:00", node.get("key").asText());

    BigqueryStringConverter.convertAndSet(
        node, "key", src, BigqueryColumnOptionType.DATETIME, columnOption, task);
    assertEquals("2020-05-01 23:00:00.000000", node.get("key").asText());

    BigqueryStringConverter.convertAndSet(
        node, "key", src, BigqueryColumnOptionType.DATE, columnOption, task);
    assertEquals("2020-05-01", node.get("key").asText());
  }

  // A timezone embulk doesn't know is a configuration error, not a value that can't be read:
  // it goes up as it is rather than as a BigqueryTypeCastException per row.
  @Test
  public void testConvertStringToTimeTypes_failOnAnUnknownTimezoneAsAConfigurationError() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml").set("default_timezone", "Asia/Tokyoo");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                BigqueryStringConverter.convertAndSet(
                    node,
                    "key",
                    "2020/05/01 23:00:00",
                    BigqueryColumnOptionType.TIMESTAMP,
                    columnOption,
                    task));
    assertTrue(e.getMessage(), e.getMessage().contains("Asia/Tokyoo"));
  }

  // A nested time value the pattern doesn't read fails the whole RECORD, naming the record as
  // ruby's RECORD converter does, with the field's own message after it.
  @Test
  public void testConvertStringToRecord_rejectsANestedTimeValueThePatternDoesNotRead() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    ConfigSource field = embulk.newConfig();
    field.set("name", "ts");
    field.set("type", "TIMESTAMP");
    field.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("name", "key");
    configSource.set("type", "RECORD");
    configSource.set("fields", java.util.Collections.singletonList(field));
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    String src = "{\"ts\":\"not a time\"}";

    BigqueryTypeCastException e =
        assertThrows(
            BigqueryTypeCastException.class,
            () ->
                BigqueryStringConverter.convertAndSet(
                    node, "key", src, BigqueryColumnOptionType.RECORD, columnOption, task));
    assertTrue(e.getMessage(), e.getMessage().startsWith(src + " cannot be converted to RECORD"));
    assertTrue(
        e.getMessage(), e.getMessage().contains("not a time cannot be converted to TIMESTAMP"));
  }

  // ruby: with_typecast_error, for each of the three types.
  @Test
  public void testConvertStringToTimeTypes_rejectAValueThePatternDoesNotRead() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    for (BigqueryColumnOptionType type :
        new BigqueryColumnOptionType[] {
          BigqueryColumnOptionType.TIMESTAMP,
          BigqueryColumnOptionType.DATETIME,
          BigqueryColumnOptionType.DATE
        }) {
      BigqueryTypeCastException e =
          assertThrows(
              BigqueryTypeCastException.class,
              () ->
                  BigqueryStringConverter.convertAndSet(
                      node, "key", "not a time", type, columnOption, task));
      assertTrue(
          e.getMessage(), e.getMessage().startsWith("not a time cannot be converted to " + type));
    }
  }

  // ruby: `next nil if val.nil?`, with or without timestamp_format.
  @Test
  public void testConvertStringToTimeTypes_null() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    ConfigSource configSource = embulk.newConfig();
    configSource.set("name", "key");
    configSource.set("timestamp_format", "%Y/%m/%d %H:%M:%S");
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    for (BigqueryColumnOptionType type :
        new BigqueryColumnOptionType[] {
          BigqueryColumnOptionType.TIMESTAMP,
          BigqueryColumnOptionType.DATETIME,
          BigqueryColumnOptionType.DATE
        }) {
      BigqueryStringConverter.convertAndSet(node, "key", null, type, columnOption, task);
      assertTrue(type.toString(), node.get("key").isNull());
    }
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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node, "key", "2020/05/01 00:00:00", BigqueryColumnOptionType.DATETIME, columnOption, task);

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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node,
        "key",
        "2020-05-01 00:00:00.000000",
        BigqueryColumnOptionType.DATETIME,
        columnOption,
        task);
    assertEquals("2020-05-01 00:00:00.000000", node.get("key").asText());

    BigqueryStringConverter.convertAndSet(
        node,
        "key",
        "2020/05/01 00:00:00.000000",
        BigqueryColumnOptionType.DATETIME,
        columnOption,
        task);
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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node, "key", "2020/05/01 00:00:00", BigqueryColumnOptionType.TIMESTAMP, columnOption, task);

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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryStringConverter.convertAndSet(
        node,
        "key",
        "2020-05-01 00:00:00.000000 +09:00",
        BigqueryColumnOptionType.TIMESTAMP,
        columnOption,
        task);
    assertEquals("2020-05-01 00:00:00.000000 +09:00", node.get("key").asText());

    BigqueryStringConverter.convertAndSet(
        node,
        "key",
        "2020/05/01 00:00:00.000000 +09:00",
        BigqueryColumnOptionType.TIMESTAMP,
        columnOption,
        task);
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
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);
    BigqueryStringConverter.convertAndSet(
        node, "key", "123.456", BigqueryColumnOptionType.NUMERIC, columnOption, task);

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

    BigqueryStringConverter.convertAndSet(
        node, "key", "2020/05/01 00:00:00", BigqueryColumnOptionType.TIMESTAMP, columnOption, task);

    assertEquals("2020-05-01 00:00:00.000000 +09:00", node.get("key").asText());
  }
}
