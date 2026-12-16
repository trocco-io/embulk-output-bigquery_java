package org.embulk.output.bigquery_java;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.*;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;

public class BigqueryValueConverter {
  // TODO: refactor later
  public static void convertAndSet(
      ObjectNode node,
      String name,
      String src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    BigqueryStringConverter.convertAndSet(
        node, name, src, bigqueryColumnOptionType, columnOption, timeParserFactory);
  }

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  public static void convertAndSet(
      ObjectNode node,
      String name,
      org.embulk.spi.time.Timestamp src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    BigqueryTimestampConverter.convertAndSet(
        node, name, src, bigqueryColumnOptionType, columnOption, timeParserFactory);
  }

  public static void convertAndSet(
      ObjectNode node, String name, long src, BigqueryColumnOptionType bigqueryColumnOptionType) {
    BigqueryLongConverter.convertAndSet(node, name, src, bigqueryColumnOptionType);
  }

  public static void convertAndSet(
      ObjectNode node, String name, double src, BigqueryColumnOptionType bigqueryColumnOptionType) {
    BigqueryDoubleConverter.convertAndSet(node, name, src, bigqueryColumnOptionType);
  }

  public static void convertAndSet(
      ObjectNode node,
      String name,
      boolean src,
      BigqueryColumnOptionType bigqueryColumnOptionType) {
    BigqueryBooleanConverter.convertAndSet(node, name, src, bigqueryColumnOptionType);
  }
}
