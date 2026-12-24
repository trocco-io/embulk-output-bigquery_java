package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.format.DateTimeParseException;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryStringConverter {
  public static void convertAndSet(
      ObjectNode node,
      String name,
      String src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    switch (bigqueryColumnOptionType) {
      case BOOLEAN:
        if (src == null) {
          node.putNull(name);
        } else if (src.toLowerCase().equals("true")) {
          node.put(name, true);
        } else if (src.toLowerCase().equals("false")) {
          node.put(name, false);
        } else {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to BOOLEAN", src));
        }
        break;
      case INTEGER:
        int intVal;
        try {
          intVal = Integer.parseInt(src);
        } catch (NumberFormatException e) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to INTEGER", src));
        }
        node.put(name, intVal);
        break;
      case FLOAT:
        float floatVal;
        try {
          floatVal = Float.parseFloat(src);
        } catch (NumberFormatException e) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to FLOAT", src));
        }
        node.put(name, floatVal);
        break;
      case STRING:
        node.put(name, src);
        break;
      case TIMESTAMP:
      case DATETIME:
        // Users must care of BQ format by themselves: the value as it is. With a timestamp_format
        // ruby reads it (Time.strptime); here the transaction refuses that configuration
        // (BigqueryConfigValidator), so none gets here.
        if (src == null) {
          node.putNull(name);
        } else {
          node.put(name, src);
        }
        break;
      case DATE:
        // Read as ruby does, with Time.parse (see RubyCompatibleTimeParser).
        if (src == null) {
          node.putNull(name);
        } else {
          node.put(name, convertDate(src, timeParserFactory.dateParser()));
        }
        break;
      case RECORD:
        if (src == null) {
          node.putNull(name);
        } else {
          try {
            JsonNode parsed = BigqueryUtil.getObjectMapper().readTree(src);
            if (columnOption != null && columnOption.getFields().isPresent()) {
              parsed =
                  BigqueryRecordConverter.convertRecordValue(
                      parsed, columnOption.getFields().get());
            }
            node.set(name, parsed);
          } catch (Exception e) {
            throw new BigqueryTypeCastException(
                String.format("%s cannot be converted to RECORD: %s", src, e.getMessage()));
          }
        }
        break;
      case NUMERIC:
        // Default value: 9, BigQuery NUMERIC type has a maximum scale of 9
        int scale = columnOption != null ? columnOption.getScale() : 9;
        node.put(name, new BigDecimal(src).setScale(scale, BigDecimal.ROUND_CEILING));
        break;
      default:
        throw new BigqueryNotSupportedTypeException("Invalid data convert for String");
    }
  }

  // The reading of a string as a DATE: ruby's string_converter. A value Time.parse doesn't read
  // is a BigqueryTypeCastException (ruby: with_typecast_error).
  static String convertDate(String src, RubyCompatibleTimeParser parser) {
    try {
      return parser.convertDate(src);
    } catch (DateTimeParseException e) {
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to DATE: %s", src, e.getMessage()));
    }
  }
}
