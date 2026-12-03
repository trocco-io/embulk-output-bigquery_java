package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.format.DateTimeParseException;
import java.util.List;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.BigqueryFieldOption;
import org.embulk.output.bigquery_java.config.PluginTask;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryRecordConverter {

  public static JsonNode convertRecordValue(
      JsonNode data, List<BigqueryFieldOption> fields, PluginTask task) {
    if (data == null || data.isNull()) {
      return data;
    }
    if (data.isArray()) {
      ArrayNode arrayNode = BigqueryUtil.getObjectMapper().createArrayNode();
      for (JsonNode element : data) {
        arrayNode.add(convertRecordValue(element, fields, task));
      }
      return arrayNode;
    }
    if (!data.isObject()) {
      return data;
    }

    ObjectNode result = ((ObjectNode) data).deepCopy();
    for (BigqueryFieldOption field : fields) {
      String fieldName = field.getName();
      if (!result.has(fieldName) || result.get(fieldName).isNull()) {
        continue;
      }
      JsonNode value = result.get(fieldName);
      if (field.getMode().equalsIgnoreCase("REPEATED") && value.isArray()) {
        ArrayNode convertedArray = BigqueryUtil.getObjectMapper().createArrayNode();
        for (JsonNode element : value) {
          convertedArray.add(convertFieldValue(element, field, task));
        }
        result.set(fieldName, convertedArray);
      } else {
        result.set(fieldName, convertFieldValue(value, field, task));
      }
    }
    return result;
  }

  public static JsonNode convertFieldValue(
      JsonNode value, BigqueryFieldOption field, PluginTask task) {
    if (value == null || value.isNull()) {
      return value;
    }

    String type = field.getType().toUpperCase();
    switch (type) {
      case "STRING":
      case "JSON":
      case "NUMERIC":
        return value;
      case "BOOLEAN":
        return convertToBoolean(value);
      case "INTEGER":
        return convertToInteger(value);
      case "FLOAT":
        return convertToFloat(value);
      case "TIMESTAMP":
      case "DATETIME":
      case "DATE":
        String converted =
            convertTimestamp(value.asText(), field, task, BigqueryColumnOptionType.valueOf(type));
        if (converted == null) {
          return value;
        }
        return BigqueryUtil.getObjectMapper().getNodeFactory().textNode(converted);
      case "RECORD":
        if (field.getFields().isPresent()) {
          return convertRecordValue(value, field.getFields().get(), task);
        }
        return value;
      default:
        throw new BigqueryNotSupportedTypeException(
            String.format("Unsupported field type: %s", type));
    }
  }

  private static JsonNode convertToBoolean(JsonNode value) {
    if (value.isBoolean()) {
      return value;
    }
    String str = value.asText();
    if (str.equalsIgnoreCase("true")) {
      return BigqueryUtil.getObjectMapper().getNodeFactory().booleanNode(true);
    } else if (str.equalsIgnoreCase("false")) {
      return BigqueryUtil.getObjectMapper().getNodeFactory().booleanNode(false);
    }
    throw new BigqueryTypeCastException(String.format("%s cannot be converted to BOOLEAN", str));
  }

  private static JsonNode convertToInteger(JsonNode value) {
    if (value.isIntegralNumber()) {
      return value;
    }
    try {
      long longVal = Long.parseLong(value.asText());
      return BigqueryUtil.getObjectMapper().getNodeFactory().numberNode(longVal);
    } catch (NumberFormatException e) {
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to INTEGER", value.asText()));
    }
  }

  private static JsonNode convertToFloat(JsonNode value) {
    if (value.isFloatingPointNumber()) {
      return value;
    }
    try {
      double doubleVal = Double.parseDouble(value.asText());
      return BigqueryUtil.getObjectMapper().getNodeFactory().numberNode(doubleVal);
    } catch (NumberFormatException e) {
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to FLOAT", value.asText()));
    }
  }

  // The same reading as BigqueryStringConverter's TIMESTAMP / DATETIME / DATE: ruby converts a
  // nested field with the same string_converter. Null when the value is to be left as it is, a
  // TIMESTAMP or DATETIME with no timestamp_format to read it with. A value the pattern doesn't
  // read is a BigqueryTypeCastException, as for the other nested types (ruby: with_typecast_error
  // in the field's converter, which the RECORD's own one then reports for the whole record).
  static String convertTimestamp(
      String src, BigqueryFieldOption field, PluginTask task, BigqueryColumnOptionType type) {
    String timezone = field.getTimezone().orElse(task.getDefaultTimezone());
    String pattern = field.getTimestampFormat().orElse(null);
    try {
      return RubyCompatibleTimeParser.convert(src, type, pattern, timezone);
    } catch (DateTimeParseException e) {
      // Anything else is about the pattern or the timezone, and goes up as the configuration
      // error it is.
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to %s: %s", src, type, e.getMessage()));
    }
  }
}
