package org.embulk.output.bigquery_java.converter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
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

public class TestBigqueryDoubleConverter {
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
  public void testConvertDoubleToString() {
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

    BigqueryDoubleConverter.convertAndSet(node, "key", 1.0, BigqueryColumnOptionType.STRING);

    assertEquals(node.get("key").asText(), "1.0");
  }

  @Test
  public void testConvertDoubleToInteger() {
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

    BigqueryDoubleConverter.convertAndSet(node, "key", 1.0, BigqueryColumnOptionType.INTEGER);

    assertEquals(node.get("key").asInt(), 1, 0);
  }

  @Test
  public void testConvertDoubleToDouble() {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    config = loadYamlResource(embulk, "base.yml");
    List<ConfigSource> configSources = new ArrayList<>();
    ConfigSource configSource = embulk.newConfig();
    configSource.set("type", "DOUBLE");
    configSource.set("name", "key");
    configSources.add(configSource);
    config.set("column_options", configSources);
    BigqueryColumnOption columnOption = CONFIG_MAPPER.map(configSource, BigqueryColumnOption.class);
    PluginTask task = CONFIG_MAPPER.map(config, PluginTask.class);

    BigqueryDoubleConverter.convertAndSet(node, "key", 1.0, BigqueryColumnOptionType.FLOAT);

    assertEquals(node.get("key").asDouble(), 1.0, 0);
  }

  @Test
  public void testConvertDoubleToTimestamp() {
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

    BigqueryDoubleConverter.convertAndSet(node, "key", 1.0, BigqueryColumnOptionType.TIMESTAMP);

    assertEquals(node.get("key").asDouble(), 1.0, 0);
  }

  private static String converted(double src, BigqueryColumnOptionType type) {
    ObjectNode node = BigqueryUtil.getObjectMapper().createObjectNode();
    BigqueryDoubleConverter.convertAndSet(node, "key", src, type);
    return node.get("key").toString();
  }

  private static final double[] NOT_FINITE = {
    Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
  };

  // ruby's val.to_i: the fraction dropped, and of any size.
  @Test
  public void testConvertDoubleToInteger_asRubyToI() {
    assertEquals("1", converted(1.9, BigqueryColumnOptionType.INTEGER));
    assertEquals("-1", converted(-1.9, BigqueryColumnOptionType.INTEGER));
    assertEquals("0", converted(-0.0, BigqueryColumnOptionType.INTEGER));
    assertEquals("3000000000", converted(3e9, BigqueryColumnOptionType.INTEGER));
    assertEquals("-9223372036854775808", converted(-0x1p63, BigqueryColumnOptionType.INTEGER));
    assertEquals("9223372036854775808", converted(0x1p63, BigqueryColumnOptionType.INTEGER));
    assertEquals("100000000000000000000", converted(1e20, BigqueryColumnOptionType.INTEGER));

    for (double src : NOT_FINITE) {
      BigqueryTypeCastException e =
          assertThrows(
              BigqueryTypeCastException.class,
              () -> converted(src, BigqueryColumnOptionType.INTEGER));
      assertEquals(src + " cannot be converted to INTEGER", e.getMessage());
    }
  }

  // ruby fails to write a NaN or an infinity (JSON::GeneratorError); it would be no JSON here.
  @Test
  public void testConvertDoubleToFloatAndTimestamp_refusesANumberThatIsNoJson() {
    for (BigqueryColumnOptionType type :
        new BigqueryColumnOptionType[] {
          BigqueryColumnOptionType.FLOAT, BigqueryColumnOptionType.TIMESTAMP
        }) {
      assertEquals("1.5", converted(1.5, type));
      assertEquals(3e9, Double.parseDouble(converted(3e9, type)), 0);
      for (double src : NOT_FINITE) {
        BigqueryTypeCastException e =
            assertThrows(BigqueryTypeCastException.class, () -> converted(src, type));
        assertEquals(src + " is not allowed in JSON", e.getMessage());
      }
    }
  }

  // ruby's val.to_s (the golden cases of TestRubyNumber hold more of them).
  @Test
  public void testConvertDoubleToString_asRubyToS() {
    assertEquals("\"1.5\"", converted(1.5, BigqueryColumnOptionType.STRING));
    assertEquals("\"-0.0\"", converted(-0.0, BigqueryColumnOptionType.STRING));
    assertEquals("\"3000000000.0\"", converted(3e9, BigqueryColumnOptionType.STRING));
    assertEquals("\"1.0e+20\"", converted(1e20, BigqueryColumnOptionType.STRING));
    assertEquals("\"1.0e-05\"", converted(0.00001, BigqueryColumnOptionType.STRING));
    assertEquals("\"NaN\"", converted(Double.NaN, BigqueryColumnOptionType.STRING));
    assertEquals(
        "\"Infinity\"", converted(Double.POSITIVE_INFINITY, BigqueryColumnOptionType.STRING));
    assertEquals(
        "\"-Infinity\"", converted(Double.NEGATIVE_INFINITY, BigqueryColumnOptionType.STRING));
  }

  // The digits of the exponent are 0-9 whatever the default locale's are: in these two,
  // String.format() writes others on Java 8.
  @Test
  public void testConvertDoubleToString_isTheSameInAnyLocale() {
    Locale before = Locale.getDefault();
    try {
      for (Locale locale : new Locale[] {new Locale("hi", "IN"), new Locale("th", "TH", "TH")}) {
        Locale.setDefault(locale);
        String tag = locale.toString();
        assertEquals(tag, "\"1.0e+20\"", converted(1e20, BigqueryColumnOptionType.STRING));
        assertEquals(tag, "\"-1.5e-10\"", converted(-1.5e-10, BigqueryColumnOptionType.STRING));
        assertEquals(tag, "\"1234.5\"", converted(1234.5, BigqueryColumnOptionType.STRING));
      }
    } finally {
      Locale.setDefault(before);
    }
  }
}
