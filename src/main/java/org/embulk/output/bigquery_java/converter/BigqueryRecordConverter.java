package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Locale;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.config.BigqueryFieldOption;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryRecordConverter {

  public static JsonNode convertRecordValue(
      JsonNode data,
      List<BigqueryFieldOption> fields,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    if (data == null || data.isNull()) {
      return data;
    }
    if (data.isArray()) {
      ArrayNode arrayNode = BigqueryUtil.getObjectMapper().createArrayNode();
      for (JsonNode element : data) {
        arrayNode.add(convertRecordValue(element, fields, timeParserFactory));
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
      // The type as the visitors take it, once for the field rather than for each value.
      String type = field.getType().toUpperCase(Locale.ROOT);
      if (type.equals("RECORD")) {
        // A nested record, or each of a REPEATED one's (convertRecordValue takes an array).
        result.set(
            fieldName,
            field.getFields().isPresent()
                ? convertRecordValue(value, field.getFields().get(), timeParserFactory)
                : value);
        continue;
      }
      // The parser a time field is read with, looked up once for the field, not once for each
      // element of a REPEATED one; null for a field of any other type.
      BigqueryColumnOptionType timeType = timeTypeOf(type);
      RubyCompatibleTimeParser parser =
          timeType == null ? null : timeParserFactory.parserFor(field, timeType);
      if (field.getMode().equalsIgnoreCase("REPEATED") && value.isArray()) {
        ArrayNode convertedArray = BigqueryUtil.getObjectMapper().createArrayNode();
        for (JsonNode element : value) {
          convertedArray.add(convertFieldValue(element, type, timeType, parser));
        }
        result.set(fieldName, convertedArray);
      } else {
        result.set(fieldName, convertFieldValue(value, type, timeType, parser));
      }
    }
    return result;
  }

  // The type of a time field, or null for any other.
  private static BigqueryColumnOptionType timeTypeOf(String type) {
    switch (type) {
      case "TIMESTAMP":
      case "DATETIME":
      case "DATE":
        return BigqueryColumnOptionType.valueOf(type);
      default:
        return null;
    }
  }

  // A field's value other than a RECORD's: `type` upper-cased, and for a time field its
  // `timeType` and `parser` (null for any other).
  private static JsonNode convertFieldValue(
      JsonNode value,
      String type,
      BigqueryColumnOptionType timeType,
      RubyCompatibleTimeParser parser) {
    if (value == null || value.isNull()) {
      return value;
    }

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
        // Only where the value is read at all, see RubyCompatibleTimeParser#reads(): a TIMESTAMP
        // or DATETIME with no timestamp_format is left as it is, a number included (ruby: `val`).
        if (!parser.reads(timeType)) {
          return value;
        }
        // A string only, as ruby's Time.parse and Time.strptime take: a number, a boolean or an
        // object is a TypeError there, i.e. a type-cast error (asText() would read a number as
        // its digits, and an object as "").
        if (!value.isTextual()) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to %s", value, type));
        }
        // The same reading as a string column's: ruby converts a nested field with the same
        // string_converter. A value the pattern doesn't read is a BigqueryTypeCastException, as
        // for the other nested types (ruby: with_typecast_error in the field's converter, which
        // the RECORD's own one then reports for the whole record).
        String converted = BigqueryStringConverter.convertTime(value.asText(), timeType, parser);
        return BigqueryUtil.getObjectMapper().getNodeFactory().textNode(converted);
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
}
