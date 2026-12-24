package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Locale;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryFieldOption;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryRecordConverter {

  public static JsonNode convertRecordValue(JsonNode data, List<BigqueryFieldOption> fields) {
    if (data == null || data.isNull()) {
      return data;
    }
    if (data.isArray()) {
      ArrayNode arrayNode = BigqueryUtil.getObjectMapper().createArrayNode();
      for (JsonNode element : data) {
        arrayNode.add(convertRecordValue(element, fields));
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
                ? convertRecordValue(value, field.getFields().get())
                : value);
        continue;
      }
      if (field.getMode().equalsIgnoreCase("REPEATED") && value.isArray()) {
        ArrayNode convertedArray = BigqueryUtil.getObjectMapper().createArrayNode();
        for (JsonNode element : value) {
          convertedArray.add(convertFieldValue(element, type));
        }
        result.set(fieldName, convertedArray);
      } else {
        result.set(fieldName, convertFieldValue(value, type));
      }
    }
    return result;
  }

  // A field's value other than a RECORD's: `type` upper-cased.
  private static JsonNode convertFieldValue(JsonNode value, String type) {
    if (value == null || value.isNull()) {
      return value;
    }

    switch (type) {
      case "STRING":
      case "JSON":
      case "NUMERIC":
        return value;
      case "TIMESTAMP":
      case "DATETIME":
      case "DATE":
        // Left as it is: users must care of BQ format by themselves. Ruby reads a nested time
        // field as it reads a string column; here a nested `timestamp_format` on a TIMESTAMP or
        // a DATETIME, which asks for that, is refused by the transaction
        // (BigqueryConfigValidator).
        return value;
      case "BOOLEAN":
        return convertToBoolean(value);
      case "INTEGER":
        return convertToInteger(value);
      case "FLOAT":
        return convertToFloat(value);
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
