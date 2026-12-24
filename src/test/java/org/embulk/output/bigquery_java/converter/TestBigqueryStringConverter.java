package org.embulk.output.bigquery_java.converter;

import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATE;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.DATETIME;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.FLOAT;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.INTEGER;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.NUMERIC;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.STRING;
import static org.embulk.output.bigquery_java.config.BigqueryColumnOptionType.TIMESTAMP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.embulk.config.ConfigSource;
import org.embulk.output.bigquery_java.BigqueryJavaOutputPlugin;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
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

  // The option of column "key" with this timestamp_format.
  private BigqueryColumnOption optionWithFormat(String format) {
    ConfigSource option = embulk.newConfig().set("name", "key").set("timestamp_format", format);
    return CONFIG_MAPPER.map(option, BigqueryColumnOption.class);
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
}
